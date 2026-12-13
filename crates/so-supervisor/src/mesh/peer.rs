use std::sync::{Arc, Weak};
use std::time::Duration;

use iroh::EndpointId;
use iroh::endpoint::{Connection, RecvStream, SendStream};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use so_core::config::valid_machine_name;
use so_core::proto::{
    JSONRPC, METHOD_PEER_ACCOUNT_ABORT, METHOD_PEER_ACCOUNT_ACCEPT, METHOD_PEER_ACCOUNT_RELEASE,
    Request, Response, RpcError,
};
use tokio::io::BufReader;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinSet;
use tokio::time::timeout;

use crate::dispatch::{self, ConnCtx, ConnectionSubs, Notifier};
use crate::lines::{Line, read_line};
use crate::{MAX_LINE_BYTES, SupervisorState};

use super::invite::contains_secret_bytes;
use super::members::{self, Member};
use super::mesh_log::{History, MAX_LOG_BYTES, Signed};
use super::replication::notify_leave;
use super::status::{self, Status};
use super::{Address, HANDSHAKE_TIMEOUT, Mesh, invalid, member_required, unreachable};

pub(super) const PEER_ALPN: &[u8] = b"so/peer/1";
const HELLO: &str = "peer_hello";
pub(super) const HANDSHAKE_BYTES: usize = 16 * 1024;
pub(super) const HISTORY_FRAME_BYTES: usize = MAX_LOG_BYTES + 4 * 1024;
pub(super) const DIGEST: &str = "mesh_log_digest";
const PING: &str = "peer_ping";
/// How long an existing channel has to answer a ping before a new one replaces it.
const CHANNEL_PROBE: Duration = Duration::from_secs(3);

pub(super) const SYNC: &str = "mesh_log_sync";
pub(super) const MIGRATE: &str = "mesh_log_migrate";

#[derive(Deserialize, Serialize)]
struct PeerHello {
    #[serde(flatten)]
    hello: Hello,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    joining: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    history: Option<History>,
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Hello {
    pub proto: u16,
    pub so_version: String,
    pub endpoint_id: EndpointId,
    pub name: String,
}

impl Hello {
    pub fn contains_secret(&self, secret: &[u8]) -> bool {
        contains_secret_bytes([self.so_version.as_str(), self.name.as_str()], secret)
    }

    pub fn validate(&self, remote: &Self, authenticated: EndpointId) -> Result<(), RpcError> {
        if remote.endpoint_id != authenticated
            || !valid_machine_name(&remote.name)
            || remote.so_version.is_empty()
            || remote.so_version.len() > 64
            || !remote
                .so_version
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'+'))
        {
            return Err(invalid("invalid Machine identity"));
        }
        if remote.proto != self.proto {
            return Err(invalid(&format!(
                "peer_version_mismatch: so {} (proto {}) and so {} (proto {})",
                self.so_version, self.proto, remote.so_version, remote.proto
            )));
        }
        Ok(())
    }
}

pub(super) struct Wire {
    pub send: SendStream,
    pub recv: BufReader<RecvStream>,
}

impl Wire {
    pub fn new(send: SendStream, recv: RecvStream) -> Self {
        Self {
            send,
            recv: BufReader::new(recv),
        }
    }

    pub async fn open(conn: &Connection) -> Result<Self, RpcError> {
        let (send, recv) = conn.open_bi().await.map_err(|_| unreachable())?;
        Ok(Self::new(send, recv))
    }

    pub async fn accept(conn: &Connection) -> Result<Self, RpcError> {
        let (send, recv) = conn.accept_bi().await.map_err(|_| unreachable())?;
        Ok(Self::new(send, recv))
    }

    pub async fn read<T: DeserializeOwned>(&mut self, max: usize) -> Result<T, RpcError> {
        match read_line(&mut self.recv, max)
            .await
            .map_err(|_| unreachable())?
        {
            Line::Data(data) => {
                serde_json::from_slice(&data).map_err(|_| invalid("invalid Mesh message"))
            }
            Line::Eof => Err(unreachable()),
            Line::TooLong => Err(invalid("Mesh message too long")),
        }
    }

    pub async fn write(&mut self, value: &impl Serialize) -> Result<(), RpcError> {
        let mut bytes =
            serde_json::to_vec(value).map_err(|_| invalid("could not encode Mesh message"))?;
        bytes.push(b'\n');
        self.send.write_all(&bytes).await.map_err(|_| unreachable())
    }

    pub async fn reply(
        &mut self,
        id: Value,
        result: Result<Value, RpcError>,
    ) -> Result<(), RpcError> {
        let response = match result {
            Ok(value) => {
                Response::ok(id, value).map_err(|_| invalid("could not encode Mesh reply"))?
            }
            Err(err) => Response::err(id, err),
        };
        self.write(&response).await
    }

    #[cfg(test)]
    pub async fn result<T: DeserializeOwned>(&mut self, max: usize) -> Result<T, RpcError> {
        self.result_with(max, |error| error).await
    }

    pub async fn result_with<T: DeserializeOwned>(
        &mut self,
        max: usize,
        map_error: fn(RpcError) -> RpcError,
    ) -> Result<T, RpcError> {
        let response: Response = self.read(max).await?;
        if response.jsonrpc != JSONRPC || response.id != json!(1) {
            return Err(invalid("invalid Mesh reply"));
        }
        if let Some(err) = response.error {
            return Err(map_error(err));
        }
        serde_json::from_value(response.result.unwrap_or_default())
            .map_err(|_| invalid("invalid Mesh reply"))
    }

    pub async fn finish(&mut self) {
        let _ = self.send.finish();
        let _ = timeout(Duration::from_secs(1), self.send.stopped()).await;
    }
}

impl Mesh {
    pub(super) async fn accept_peer(&self, conn: &Connection) -> Result<(), RpcError> {
        let network_timeout = self.handshake_timeout();
        let (mut stream, request) = timeout(network_timeout, async {
            let mut stream = Wire::accept(conn).await?;
            let request: Request = stream.read(HISTORY_FRAME_BYTES).await?;
            Ok::<_, RpcError>((stream, request))
        })
        .await
        .map_err(|_| unreachable())??;
        let was_pending = self.members.is_pending(conn.remote_id());
        let result = match self.validate_peer_hello(conn, &request) {
            Ok(remote) => {
                if was_pending && let Err(err) = self.wait_peer_gate().await {
                    Err(err)
                } else {
                    let mut replaced = false;
                    loop {
                        let result = self
                            .members
                            .accept_hello(
                                conn.clone(),
                                remote.hello.name.clone(),
                                remote.hello.so_version.clone(),
                                self.local_member(),
                                remote.history.clone(),
                                remote.joining,
                            )
                            .await;
                        if !replaced
                            && matches!(&result, Err(err) if members::is_channel_open(err))
                            && self.close_dead_channel(conn).await
                        {
                            replaced = true;
                            continue;
                        }
                        break result;
                    }
                }
            }
            Err(err) => Err(err),
        };
        if was_pending && result.is_ok() {
            self.refresh_discovery().await;
        }
        let reply = result.clone().map(|history| {
            json!(PeerHello {
                hello: self.hello(),
                joining: false,
                history
            })
        });
        let written = timeout(network_timeout, async {
            let written = stream.reply(request.id, reply).await;
            stream.finish().await;
            written
        })
        .await
        .map_err(|_| unreachable())?;
        result.map(|_| ()).and(written)
    }

    fn validate_peer_hello(
        &self,
        conn: &Connection,
        request: &Request,
    ) -> Result<PeerHello, RpcError> {
        if request.jsonrpc != JSONRPC || request.method != HELLO {
            return Err(invalid("peer_hello required"));
        }
        let remote: PeerHello = serde_json::from_value(request.params.clone())
            .map_err(|_| invalid("invalid Peer hello"))?;
        self.hello().validate(&remote.hello, conn.remote_id())?;
        Ok(remote)
    }

    pub(super) async fn dial_peer(&self, address: &Address) -> Result<Connection, RpcError> {
        self.dial_peer_with(address, &self.hello(), &[], false)
            .await
    }

    pub(super) async fn dial_peer_as(
        &self,
        address: &Address,
        local: &Hello,
        secrets: &[&[u8]],
    ) -> Result<Connection, RpcError> {
        self.dial_peer_with(address, local, secrets, true).await
    }

    async fn dial_peer_with(
        &self,
        address: &Address,
        local: &Hello,
        secrets: &[&[u8]],
        joining: bool,
    ) -> Result<Connection, RpcError> {
        let local_request = PeerHello {
            hello: local.clone(),
            joining,
            history: if joining {
                self.members.history().await?
            } else {
                None
            },
        };
        let map_error = if joining {
            super::invite::remote_error
        } else {
            |error| error
        };
        let (conn, remote) = timeout(self.dial_timeout(), async {
            let conn = self
                .endpoint
                .connect(self.dial_address(address), PEER_ALPN)
                .await
                .map_err(|_| unreachable())?;
            let reply: Result<PeerHello, RpcError> = call_with(
                &conn,
                HELLO,
                json!(local_request),
                HISTORY_FRAME_BYTES,
                map_error,
            )
            .await;
            match reply {
                Ok(remote) => Ok((conn, remote)),
                Err(err) => {
                    conn.close(1u32.into(), b"Peer hello failed");
                    Err(err)
                }
            }
        })
        .await
        .map_err(|_| unreachable())??;
        let history_text = if secrets.is_empty() {
            None
        } else {
            remote
                .history
                .as_ref()
                .map(serde_json::to_string)
                .transpose()
                .map_err(|_| unreachable())?
        };
        if secrets.iter().any(|secret| {
            remote.hello.contains_secret(secret)
                || contains_secret_bytes(history_text.as_deref(), secret)
        }) {
            conn.close(1u32.into(), b"Peer hello invalid");
            return Err(unreachable());
        }
        if let Err(err) = local.validate(&remote.hello, conn.remote_id()) {
            conn.close(1u32.into(), b"Peer hello invalid");
            return Err(err);
        }
        if joining {
            let result = match remote.history {
                Some(history) => self.members.complete_join(conn.remote_id(), history).await,
                None => Err(unreachable()),
            };
            if let Err(err) = result {
                conn.close(1u32.into(), b"Mesh history rejected");
                return Err(err);
            }
        }
        if let Err(err) = self
            .members
            .set_connection(&conn, &remote.hello.so_version, false)
        {
            conn.close(1u32.into(), b"Peer hello rejected");
            return Err(err);
        }
        Ok(conn)
    }

    /// A restarted Machine can dial back while this side still holds its old channel, which
    /// QUIC only notices after the idle timeout. Probe that channel and close it if it does
    /// not answer, so the new one can replace it. Returns whether it was closed.
    async fn close_dead_channel(&self, new: &Connection) -> bool {
        let id = new.remote_id();
        let Some(current) = self.members.list().into_iter().find_map(|(member, conn)| {
            (member.address.endpoint_id == id).then_some(conn).flatten()
        }) else {
            return false;
        };
        if current.stable_id() == new.stable_id() {
            return false;
        }
        let dead = !matches!(
            timeout(
                CHANNEL_PROBE,
                call::<Value>(&current, PING, json!({}), HANDSHAKE_BYTES)
            )
            .await,
            Ok(Ok(_))
        );
        if dead {
            current.close(1u32.into(), b"Peer channel replaced");
        }
        dead
    }

    pub(super) async fn serve_peer(
        self: &Arc<Self>,
        conn: Connection,
        state: Weak<SupervisorState>,
    ) {
        let mut replication = JoinSet::new();
        let mesh = Arc::clone(self);
        let channel = conn.clone();
        replication.spawn(async move { mesh.replicate_history(channel).await });
        let mesh = Arc::clone(self);
        let channel = conn.clone();
        replication.spawn(async move { mesh.push_status(channel).await });
        let mut streams = JoinSet::new();
        let subs = Arc::new(ConnectionSubs::default());
        loop {
            tokio::select! {
                next = conn.accept_bi() => {
                    let Ok((send, recv)) = next else { break };
                    let Some(state) = state.upgrade() else { break };
                    if streams.len() >= state.max_inflight {
                        let mut send = send;
                        let _ = send.reset(1u32.into());
                        continue;
                    }
                    let subs = Arc::clone(&subs);
                    let conn = conn.clone();
                    let mesh = Arc::clone(self);
                    streams.spawn(serve_call(state, mesh, conn, subs, Wire::new(send, recv)));
                }
                _ = streams.join_next(), if !streams.is_empty() => {}
            }
        }
        self.members.lost_connection(&conn);
    }

    /// Pushes Status when the load changes and as a heartbeat. A change goes out at once
    /// when nothing was sent for a whole window; changes inside a window coalesce into one
    /// send when the window ends, so a change always reaches the member within the window.
    async fn push_status(&self, conn: Connection) {
        let mut samples = self.status.subscribe();
        let mut sent: Option<(tokio::time::Instant, Status)> = None;
        // A refused or lost update is retried soon, not at the next heartbeat.
        let mut retry_at: Option<tokio::time::Instant> = None;
        loop {
            let delay = self.status_interval();
            let next = samples.borrow_and_update().clone();
            let due = next.as_ref().map(|next| {
                let due = match &sent {
                    None => tokio::time::Instant::now(),
                    Some((at, previous)) if next.same_load(previous) => *at + status::HEARTBEAT,
                    Some((at, _)) => *at + delay,
                };
                retry_at.map_or(due, |retry| due.max(retry))
            });
            if let (Some(next), Some(due)) = (next, due)
                && due <= tokio::time::Instant::now()
            {
                let sent_at = tokio::time::Instant::now();
                let reply = timeout(
                    delay,
                    call::<Value>(&conn, status::METHOD, json!(next), HANDSHAKE_BYTES),
                )
                .await;
                if matches!(reply, Ok(Ok(_))) {
                    sent = Some((sent_at, next));
                    retry_at = None;
                } else if conn.close_reason().is_some() {
                    break;
                } else {
                    retry_at = Some(tokio::time::Instant::now() + status::MIN_RECEIVE_INTERVAL * 2);
                }
                continue;
            }
            tokio::select! {
                _ = conn.closed() => break,
                result = samples.changed() => if result.is_err() { break },
                _ = async {
                    match due {
                        Some(due) => tokio::time::sleep_until(due).await,
                        None => std::future::pending().await,
                    }
                } => {}
            }
        }
    }

    pub(super) async fn disconnect(&self, member: &Member) -> Result<bool, RpcError> {
        let id = member.address.endpoint_id;
        let conn = self.members.list().into_iter().find_map(|(member, conn)| {
            (member.address.endpoint_id == id).then_some(conn).flatten()
        });
        if let Some(history) = self.members.leave(id).await? {
            let Some(conn) = conn else { return Ok(false) };
            return Ok(notify_leave(&conn, &history).await);
        }
        // A pending Invite has no shared membership yet.
        if let Some(conn) = self.members.remove(id).await? {
            conn.close(1u32.into(), b"Machine disconnected");
        }
        Ok(false)
    }

    #[cfg(test)]
    pub(super) async fn call(
        &self,
        id: EndpointId,
        method: &str,
        params: Value,
    ) -> Result<Value, RpcError> {
        timeout(HANDSHAKE_TIMEOUT, async {
            let conn = self.members.wait_connection(id).await?;
            call(&conn, method, params, MAX_LINE_BYTES).await
        })
        .await
        .map_err(|_| unreachable())?
    }
}

pub(super) async fn call<T: DeserializeOwned>(
    conn: &Connection,
    method: &str,
    params: Value,
    max: usize,
) -> Result<T, RpcError> {
    call_with(conn, method, params, max, |error| error).await
}

async fn call_with<T: DeserializeOwned>(
    conn: &Connection,
    method: &str,
    params: Value,
    max: usize,
    map_error: fn(RpcError) -> RpcError,
) -> Result<T, RpcError> {
    let mut stream = Wire::open(conn).await?;
    let request = Request::new(1, method, params).map_err(|_| invalid("invalid Peer request"))?;
    stream.write(&request).await?;
    let _ = stream.send.finish();
    stream.result_with(max, map_error).await
}

async fn serve_call(
    state: Arc<SupervisorState>,
    mesh: Arc<Mesh>,
    conn: Connection,
    subs: Arc<ConnectionSubs>,
    mut wire: Wire,
) {
    #[cfg(any(test, feature = "test-support"))]
    if mesh.move_fault().as_deref() == Some("partition") {
        return;
    }
    let Ok(Ok(request)) = timeout(HANDSHAKE_TIMEOUT, wire.read::<Request>(MAX_LINE_BYTES)).await
    else {
        return;
    };
    let id = request.id.clone();
    if !mesh.members.is_member(conn.remote_id()) {
        let _ = wire.reply(id, Err(member_required())).await;
        return;
    }
    if request.jsonrpc != JSONRPC {
        let _ = wire.reply(id, Err(invalid("invalid Peer request"))).await;
        return;
    }
    if matches!(
        request.method.as_str(),
        METHOD_PEER_ACCOUNT_RELEASE | METHOD_PEER_ACCOUNT_ACCEPT | METHOD_PEER_ACCOUNT_ABORT
    ) {
        mesh.serve_account_move(state, conn, wire, request).await;
        return;
    }
    if super::remote::is_remote_method(&request.method) {
        mesh.serve_remote(state, conn, wire, request).await;
        return;
    }
    if matches!(request.method.as_str(), DIGEST | SYNC | MIGRATE) {
        let prior = mesh.members.list();
        let result = if request.method == DIGEST {
            async {
                let digest: (usize, String) = serde_json::from_value(request.params)
                    .map_err(|_| invalid("mesh_log_invalid"))?;
                let history = mesh
                    .members
                    .full_history()
                    .await?
                    .ok_or_else(member_required)?;
                if history.digest()? == digest {
                    return Ok(Value::Null);
                }
                Ok(json!(history.entry_ids()?))
            }
            .await
        } else {
            async {
                if serde_json::to_vec(&request.params)
                    .map_or(true, |bytes| bytes.len() > MAX_LOG_BYTES)
                {
                    return Err(invalid("mesh_log_invalid"));
                }
                if request.method == MIGRATE {
                    let remote: History = serde_json::from_value(request.params)
                        .map_err(|_| invalid("mesh_log_invalid"))?;
                    mesh.members.sync_legacy(conn.remote_id(), remote).await?;
                    return Ok(json!({"ok": true}));
                }
                let entries: Vec<Signed> = serde_json::from_value(request.params)
                    .map_err(|_| invalid("mesh_log_invalid"))?;
                #[cfg(test)]
                if entries.iter().any(|entry| {
                    entry.removes(mesh.endpoint.id()) || entry.removes(conn.remote_id())
                }) {
                    let gate = mesh
                        .disconnect_gate
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .take();
                    if let Some(gate) = gate {
                        gate.pause().await;
                    }
                }
                mesh.members.sync(conn.remote_id(), entries).await?;
                Ok(json!({"ok": true}))
            }
            .await
        };
        let committed = result.is_ok() && request.method == SYNC;
        let _ = timeout(HANDSHAKE_TIMEOUT, async {
            let _ = wire.reply(id, result).await;
            wire.finish().await;
        })
        .await;
        if committed {
            for (member, previous) in prior {
                if member.address.endpoint_id != conn.remote_id()
                    && !mesh.members.is_member(member.address.endpoint_id)
                    && let Some(previous) = previous
                {
                    previous.close(1u32.into(), b"Machine disconnected");
                }
            }
        }
        return;
    }
    if request.method == PING {
        #[cfg(test)]
        if mesh.silent_pings.load(std::sync::atomic::Ordering::SeqCst) {
            // Hold the stream open without answering, as a frozen process would.
            std::future::pending::<()>().await;
        }
        let _ = timeout(HANDSHAKE_TIMEOUT, async {
            let _ = wire.reply(id, Ok(json!({"ok": true}))).await;
            wire.finish().await;
        })
        .await;
        return;
    }
    if request.method == status::METHOD {
        let result = async {
            if serde_json::to_vec(&request.params).map_or(true, |bytes| bytes.len() > 512) {
                return Err(invalid("mesh_status_invalid"));
            }
            let status: Status = serde_json::from_value(request.params)
                .map_err(|_| invalid("mesh_status_invalid"))?;
            mesh.members
                .receive_status(conn.remote_id(), status)
                .await?;
            Ok(json!({"ok": true}))
        }
        .await;
        let _ = timeout(HANDSHAKE_TIMEOUT, async {
            let _ = wire.reply(id, result).await;
            wire.finish().await;
        })
        .await;
        return;
    }

    let (tx, mut rx) = mpsc::channel(64);
    let (closed, closed_rx) = watch::channel(false);
    let notifier = Notifier::new(tx);
    let ctx = ConnCtx::peer(notifier.clone(), closed_rx, subs, conn.remote_id());
    let dispatch = async move {
        let response = dispatch::handle_other(&state, ctx, request).await;
        if let Ok(line) = serde_json::to_string(&response) {
            notifier.send_line_after(line, || {}).await;
        }
    };
    let write = async {
        while let Some(line) =
            tokio::select! { item = rx.recv() => item, _ = wire.send.stopped() => None }
        {
            if !matches!(
                timeout(HANDSHAKE_TIMEOUT, wire.send.write_all(line.as_bytes())).await,
                Ok(Ok(()))
            ) {
                break;
            }
        }
        let _ = wire.send.finish();
    };
    tokio::pin!(write);
    tokio::select! {
        _ = dispatch => { write.await; }
        _ = &mut write => {}
    }
    closed.send_replace(true);
}
