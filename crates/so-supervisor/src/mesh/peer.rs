use std::sync::{Arc, Weak};
use std::time::Duration;

use iroh::EndpointId;
use iroh::endpoint::{Connection, RecvStream, SendStream};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use so_core::config::valid_machine_name;
use so_core::proto::{JSONRPC, Request, Response, RpcError};
use tokio::io::BufReader;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinSet;
use tokio::time::timeout;

use crate::dispatch::{self, ConnCtx, ConnectionSubs, Notifier};
use crate::lines::{Line, read_line};
use crate::{MAX_LINE_BYTES, SupervisorState};

use super::invite::contains_secret_bytes;
use super::members::Member;
use super::{Address, HANDSHAKE_TIMEOUT, Mesh, invalid, member_required, unreachable};

pub(super) const PEER_ALPN: &[u8] = b"so/peer/1";
const HELLO: &str = "peer_hello";
const DISCONNECT: &str = "peer_disconnect";
pub(super) const HANDSHAKE_BYTES: usize = 16 * 1024;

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
            let request: Request = stream.read(HANDSHAKE_BYTES).await?;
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
                    self.members
                        .accept_hello(
                            conn.clone(),
                            remote.name,
                            remote.so_version,
                            self.hello().name,
                        )
                        .await
                }
            }
            Err(err) => Err(err),
        };
        if was_pending && result.is_ok() {
            self.refresh_discovery().await;
        }
        let reply = result.clone().map(|()| json!(self.hello()));
        let written = timeout(network_timeout, async {
            let written = stream.reply(request.id, reply).await;
            stream.finish().await;
            written
        })
        .await
        .map_err(|_| unreachable())?;
        result.and(written)
    }

    fn validate_peer_hello(&self, conn: &Connection, request: &Request) -> Result<Hello, RpcError> {
        if request.jsonrpc != JSONRPC || request.method != HELLO {
            return Err(invalid("peer_hello required"));
        }
        let remote: Hello = serde_json::from_value(request.params.clone())
            .map_err(|_| invalid("invalid Peer hello"))?;
        self.hello().validate(&remote, conn.remote_id())?;
        Ok(remote)
    }

    pub(super) async fn dial_peer(&self, address: &Address) -> Result<Connection, RpcError> {
        self.dial_peer_with(address, &self.hello(), &[], |error| error)
            .await
    }

    pub(super) async fn dial_peer_as(
        &self,
        address: &Address,
        local: &Hello,
        secrets: &[&[u8]],
    ) -> Result<Connection, RpcError> {
        self.dial_peer_with(address, local, secrets, super::invite::remote_error)
            .await
    }

    async fn dial_peer_with(
        &self,
        address: &Address,
        local: &Hello,
        secrets: &[&[u8]],
        map_error: fn(RpcError) -> RpcError,
    ) -> Result<Connection, RpcError> {
        let (conn, remote) = timeout(self.dial_timeout(), async {
            let conn = self
                .endpoint
                .connect(self.dial_address(address), PEER_ALPN)
                .await
                .map_err(|_| unreachable())?;
            let reply: Result<Hello, RpcError> =
                call_with(&conn, HELLO, json!(local), HANDSHAKE_BYTES, map_error).await;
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
        if secrets.iter().any(|secret| remote.contains_secret(secret)) {
            conn.close(1u32.into(), b"Peer hello invalid");
            return Err(unreachable());
        }
        if let Err(err) = local.validate(&remote, conn.remote_id()) {
            conn.close(1u32.into(), b"Peer hello invalid");
            return Err(err);
        }
        if let Err(err) = self
            .members
            .set_connection(&conn, &remote.so_version, false)
        {
            conn.close(1u32.into(), b"Peer hello rejected");
            return Err(err);
        }
        Ok(conn)
    }

    pub(super) async fn serve_peer(
        self: &Arc<Self>,
        conn: Connection,
        state: Weak<SupervisorState>,
    ) {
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

    pub(super) async fn disconnect(&self, member: &Member) -> Result<bool, RpcError> {
        let id = member.address.endpoint_id;
        let mut remote_removed = if self.members.is_member(id) {
            matches!(
                timeout(Duration::from_secs(3), self.call(id, DISCONNECT, Value::Null)).await,
                Ok(Ok(reply)) if reply["ok"] == true
            )
        } else {
            false
        };
        if let Some(conn) = self.members.remove(id).await? {
            if !remote_removed {
                remote_removed = matches!(
                    timeout(
                        Duration::from_secs(3),
                        call::<Value>(&conn, DISCONNECT, Value::Null, MAX_LINE_BYTES),
                    )
                    .await,
                    Ok(Ok(reply)) if reply["ok"] == true
                );
            }
            conn.close(1u32.into(), b"Machine disconnected");
        }
        Ok(remote_removed)
    }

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

pub(super) async fn notify_disconnect(conn: &Connection) -> bool {
    let removed = matches!(
        call::<Value>(conn, DISCONNECT, Value::Null, MAX_LINE_BYTES).await,
        Ok(reply) if reply["ok"] == true
    );
    conn.close(1u32.into(), b"Machine disconnected");
    removed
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
    if request.method == DISCONNECT {
        #[cfg(test)]
        {
            let gate = mesh
                .disconnect_gate
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take();
            if let Some(gate) = gate {
                gate.pause().await;
            }
        }
        let removed = mesh.members.remove(conn.remote_id()).await;
        let close = removed.is_ok();
        let _ = wire.reply(id, removed.map(|_| json!({"ok": true}))).await;
        wire.finish().await;
        if close {
            conn.close(1u32.into(), b"Machine disconnected");
        }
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
