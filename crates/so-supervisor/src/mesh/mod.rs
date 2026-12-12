//! Machine identity, bilateral membership and the Mesh transport (SPEC 22).

mod invite;
mod members;
mod peer;
#[cfg(test)]
mod tests;

use std::fs::File;
use std::io::{self, Read};
use std::net::{Ipv4Addr, SocketAddr};
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::sync::{Arc, Mutex, RwLock, Weak};
use std::time::Duration;

use iroh::endpoint::{
    AfterHandshakeOutcome, Connection, EndpointHooks, QuicTransportConfig, presets,
};
use iroh::{Endpoint, EndpointAddr, EndpointId, RelayMode, RelayUrl, SecretKey, TransportAddr};
use iroh_mdns_address_lookup::MdnsAddressLookup;
use rustix::fs::{Mode, OFlags};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use so_core::config::valid_machine_name;
use so_core::proto::{
    INVALID_PARAMS, INVALID_REQUEST, METHOD_MESH_DISCONNECT, METHOD_MESH_INVITE, METHOD_MESH_JOIN,
    METHOD_MESH_MACHINES, MachineRow, MeshJoinParams, RpcError, UNAVAILABLE,
};
use so_core::{Config, fsutil};
use tokio::sync::{Semaphore, watch};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::{interval, timeout};

use crate::{ConnCtx, SupervisorState};

use self::invite::{INVITE_ALPN, Invites, Ticket};
use self::members::Members;
use self::peer::{Hello, PEER_ALPN};

const PROTO: u16 = 1;
const SO_VERSION: &str = env!("CARGO_PKG_VERSION");
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(15);

pub(crate) struct ActiveMesh {
    mesh: Arc<Mesh>,
    task: JoinHandle<()>,
}

impl ActiveMesh {
    pub async fn start(state: &Arc<SupervisorState>, config: &Config) -> io::Result<Self> {
        let loopback = so_core::env::get("MESH_LOOPBACK").as_deref() == Some("1");
        Self::start_with(state, config, loopback, PROTO, SO_VERSION).await
    }

    async fn start_with(
        state: &Arc<SupervisorState>,
        config: &Config,
        loopback: bool,
        proto: u16,
        version: &str,
    ) -> io::Result<Self> {
        let key = load_key(&state.paths.config_dir)?;
        let name = config.machine.name.clone().unwrap_or_else(|| {
            default_name(&std::fs::read_to_string("/proc/sys/kernel/hostname").unwrap_or_default())
        });
        let members = Arc::new(Members::load(&state.paths.config_dir)?);
        let direct_only = config.mesh.relay == "none";
        if loopback && !direct_only {
            return Err(io::Error::other(
                "SO_MESH_LOOPBACK requires mesh.relay = none",
            ));
        }
        let mut builder = if direct_only {
            Endpoint::builder(presets::Minimal).relay_mode(RelayMode::Disabled)
        } else {
            Endpoint::builder(presets::N0)
        };
        if !direct_only && config.mesh.relay != "default" {
            let url = config
                .mesh
                .relay
                .parse::<RelayUrl>()
                .map_err(io::Error::other)?;
            builder = builder.relay_mode(RelayMode::custom([url]));
        }
        if loopback {
            builder = builder
                .clear_ip_transports()
                .bind_addr((Ipv4Addr::LOCALHOST, 0))
                .map_err(io::Error::other)?;
        } else {
            builder = builder.address_lookup(MdnsAddressLookup::builder().service_name("so-mesh"));
        }
        let endpoint = builder
            .secret_key(key)
            .alpns(vec![PEER_ALPN.to_vec(), INVITE_ALPN.to_vec()])
            .hooks(MemberGate(Arc::clone(&members)))
            .transport_config(
                QuicTransportConfig::builder()
                    .keep_alive_interval(Duration::from_secs(5))
                    .build(),
            )
            .bind()
            .await
            .map_err(io::Error::other)?;
        let mesh = Arc::new(Mesh {
            hello: RwLock::new(Hello {
                proto,
                so_version: version.into(),
                endpoint_id: endpoint.id(),
                name,
            }),
            endpoint,
            loopback,
            direct_only,
            members,
            invites: Mutex::new(Invites::load(
                state.paths.config_dir.join("mesh/invites.toml"),
            )?),
        });
        let task = spawn_mesh_task(&mesh, state);
        Ok(Self { mesh, task })
    }
}

fn spawn_mesh_task(mesh: &Arc<Mesh>, state: &Arc<SupervisorState>) -> JoinHandle<()> {
    // Peer dispatch can start a Mesh through an Operator RPC. Spawn at a synchronous
    // boundary so the two async futures do not have recursive Send bounds.
    tokio::spawn(Arc::clone(mesh).run(Arc::downgrade(state), state.shutdown_signal()))
}

impl Drop for ActiveMesh {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[derive(Debug)]
struct MemberGate(Arc<Members>);

impl EndpointHooks for MemberGate {
    async fn after_handshake(&self, conn: &Connection) -> AfterHandshakeOutcome {
        if conn.alpn() == PEER_ALPN && !self.0.allows_hello(conn.remote_id()) {
            return AfterHandshakeOutcome::Reject {
                error_code: 1u32.into(),
                reason: b"membership required".to_vec(),
            };
        }
        AfterHandshakeOutcome::Accept
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Address {
    endpoint_id: EndpointId,
    relay_url: Option<RelayUrl>,
    direct_addrs: Vec<SocketAddr>,
}

struct Mesh {
    endpoint: Endpoint,
    hello: RwLock<Hello>,
    loopback: bool,
    direct_only: bool,
    members: Arc<Members>,
    invites: Mutex<Invites>,
}

impl Mesh {
    fn hello(&self) -> Hello {
        self.hello.read().unwrap_or_else(|e| e.into_inner()).clone()
    }

    async fn address(&self) -> Address {
        if !self.direct_only {
            // A ticket already carries the relay so the joiner can dial before DNS propagates.
            let _ = timeout(Duration::from_secs(4), self.endpoint.online()).await;
        }
        let addr = self.endpoint.addr();
        Address {
            endpoint_id: addr.id,
            relay_url: addr.relay_urls().next().cloned(),
            direct_addrs: if self.loopback {
                self.endpoint.bound_sockets()
            } else {
                addr.ip_addrs().copied().collect()
            },
        }
    }

    fn dial_address(&self, address: &Address) -> EndpointAddr {
        let addrs = address
            .direct_addrs
            .iter()
            .copied()
            .filter(|addr| !self.loopback || addr.ip().is_loopback())
            .map(TransportAddr::Ip);
        let mut addr = EndpointAddr::new(address.endpoint_id).with_addrs(addrs);
        if !self.direct_only
            && let Some(url) = &address.relay_url
        {
            addr = addr.with_relay_url(url.clone());
        }
        addr
    }

    async fn run(
        self: Arc<Self>,
        state: Weak<SupervisorState>,
        mut shutdown: watch::Receiver<bool>,
    ) {
        let mut tick = interval(Duration::from_millis(250));
        let mut tasks = JoinSet::new();
        let invites = Arc::new(Semaphore::new(16));
        loop {
            tokio::select! {
                _ = shutdown.wait_for(|stop| *stop) => break,
                incoming = self.endpoint.accept() => {
                    let Some(incoming) = incoming else { break };
                    let mesh = Arc::clone(&self);
                    let state = Weak::clone(&state);
                    let invites = Arc::clone(&invites);
                    tasks.spawn(async move {
                        let Ok(Ok(conn)) = timeout(HANDSHAKE_TIMEOUT, incoming).await else { return };
                        if conn.alpn() == INVITE_ALPN {
                            let Ok(permit) = invites.try_acquire_owned() else {
                                conn.close(1u32.into(), b"Invite busy");
                                return;
                            };
                            let ready = timeout(HANDSHAKE_TIMEOUT, mesh.accept_invite(&conn)).await;
                            drop(permit);
                            if let Ok(Ok(channel)) = ready {
                                mesh.serve_peer(channel, state).await;
                            }
                        } else if timeout(HANDSHAKE_TIMEOUT, mesh.accept_peer(&conn)).await.is_ok_and(|r| r.is_ok()) {
                            mesh.serve_peer(conn, state).await;
                        } else {
                            mesh.members.lost_connection(&conn);
                            conn.close(1u32.into(), b"Peer hello rejected");
                        }
                    });
                }
                _ = tick.tick() => {
                    for address in self.members.take_due_dials() {
                        let mesh = Arc::clone(&self);
                        let state = Weak::clone(&state);
                        tasks.spawn(async move {
                            let result = mesh.dial_peer(&address).await;
                            mesh.members.finish_dial(address.endpoint_id);
                            if let Ok(conn) = result {
                                mesh.serve_peer(conn, state).await;
                            }
                        });
                    }
                }
                _ = tasks.join_next(), if !tasks.is_empty() => {}
            }
        }
        tasks.abort_all();
        self.endpoint.close().await;
    }
}

fn private_dir(dir: &Path) -> io::Result<File> {
    fsutil::create_private_dirs(dir)?;
    let fd = File::from(rustix::fs::open(
        dir,
        OFlags::DIRECTORY | OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )?);
    let meta = fd.metadata()?;
    if meta.mode() & 0o7777 != 0o700 || meta.uid() != rustix::process::geteuid().as_raw() {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "Mesh directory must be owned by the current user with mode 0700",
        ));
    }
    Ok(fd)
}

fn load_key(config_dir: &Path) -> io::Result<SecretKey> {
    let dir = config_dir.join("mesh");
    let fd = private_dir(&dir)?;
    let path = dir.join("secret.key");
    match rustix::fs::openat(
        &fd,
        "secret.key",
        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK,
        Mode::empty(),
    ) {
        Ok(key) => {
            let mut file = File::from(key);
            let meta = file.metadata()?;
            if !meta.is_file()
                || meta.mode() & 0o7777 != 0o600
                || meta.uid() != rustix::process::geteuid().as_raw()
                || meta.nlink() != 1
            {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "Machine key must be a private regular file with mode 0600",
                ));
            }
            if meta.len() != 32 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "invalid Machine key length",
                ));
            }
            let mut bytes = [0; 32];
            file.read_exact(&mut bytes)?;
            Ok(SecretKey::from_bytes(&bytes))
        }
        Err(rustix::io::Errno::NOENT) => {
            let key = SecretKey::generate();
            fsutil::write_file_atomic(&path, &key.to_bytes())?;
            Ok(key)
        }
        Err(err) => Err(err.into()),
    }
}

fn default_name(hostname: &str) -> String {
    let mut name = hostname
        .trim()
        .chars()
        .take(32)
        .map(|c| match c {
            'a'..='z' | '0'..='9' | '-' => c,
            'A'..='Z' => c.to_ascii_lowercase(),
            _ => '-',
        })
        .collect::<String>();
    if name.is_empty() {
        return "machine".into();
    }
    if !name.starts_with(|c: char| c.is_ascii_lowercase()) {
        name.truncate(31);
        name.insert(0, 'm');
    }
    name
}

fn unavailable(message: &str) -> RpcError {
    RpcError::new(UNAVAILABLE, message)
}

fn invalid(message: &str) -> RpcError {
    RpcError::new(INVALID_PARAMS, message)
}

fn unreachable() -> RpcError {
    unavailable("unreachable")
}

fn member_required() -> RpcError {
    RpcError::new(INVALID_REQUEST, "membership required")
}

pub(crate) async fn handle_local(
    state: &Arc<SupervisorState>,
    ctx: &ConnCtx,
    method: &str,
    params: &Value,
) -> Option<Result<Value, RpcError>> {
    if !matches!(
        method,
        METHOD_MESH_INVITE | METHOD_MESH_JOIN | METHOD_MESH_MACHINES | METHOD_MESH_DISCONNECT
    ) {
        return None;
    }
    if !ctx.greeted || (method != METHOD_MESH_MACHINES && !ctx.is_operator()) {
        return Some(Err(RpcError::new(
            INVALID_REQUEST,
            "an Operator connection is required",
        )));
    }
    Some(local_call(state, method, params).await)
}

async fn local_call(
    state: &Arc<SupervisorState>,
    method: &str,
    params: &Value,
) -> Result<Value, RpcError> {
    let mut active = state.mesh.lock().await;
    match method {
        METHOD_MESH_INVITE => {
            if active.is_none() {
                let mesh = start_mesh(state).await?;
                enable(state, None)?;
                *active = Some(mesh);
            } else if !Config::load(&state.paths).is_ok_and(|cfg| cfg.mesh.enabled) {
                enable(state, None)?;
            }
            let mesh = &active.as_ref().ok_or_else(unreachable)?.mesh;
            serde_json::to_value(mesh.invite().await?)
                .map_err(|_| unavailable("could not encode Invite"))
        }
        METHOD_MESH_JOIN => {
            let params: MeshJoinParams = serde_json::from_value(params.clone())
                .map_err(|_| invalid("invalid Invite link"))?;
            let ticket = Ticket::parse(&params.link)?;
            if params
                .name
                .as_deref()
                .is_some_and(|name| !valid_machine_name(name))
            {
                return Err(invalid("Machine name must match ^[a-z][a-z0-9-]{0,31}$"));
            }
            let new_mesh = if active.is_none() {
                Some(start_mesh(state).await?)
            } else {
                None
            };
            let mesh = &active
                .as_ref()
                .or(new_mesh.as_ref())
                .ok_or_else(unreachable)?
                .mesh;
            let name = timeout(HANDSHAKE_TIMEOUT, mesh.join(state, ticket, params.name))
                .await
                .map_err(|_| unreachable())??;
            if let Some(mesh) = new_mesh {
                *active = Some(mesh);
            }
            Ok(json!({"name": name}))
        }
        METHOD_MESH_DISCONNECT => {
            let name = params
                .get("name")
                .and_then(Value::as_str)
                .ok_or_else(|| invalid("Machine name required"))?;
            let mesh = &active
                .as_ref()
                .ok_or_else(|| invalid("Mesh is disabled"))?
                .mesh;
            let mut remote_removed = true;
            if name == mesh.hello().name {
                for (member, _) in mesh.members.list() {
                    remote_removed &= mesh.disconnect(&member).await?;
                }
                Config::set_in_file(&state.paths, "mesh.enabled", "false")
                    .map_err(|_| unavailable("could not disable Mesh"))?;
                active.take();
            } else {
                let member = mesh
                    .members
                    .member_named(name)
                    .ok_or_else(|| invalid("Machine not found"))?;
                remote_removed = mesh.disconnect(&member).await?;
            }
            Ok(json!({"name": name, "remote_removed": remote_removed}))
        }
        METHOD_MESH_MACHINES => {
            let Some(active) = &*active else {
                return Ok(json!([]));
            };
            let local = active.mesh.hello();
            let runs = state.db(|store| store.count_active_runs()).await?;
            let mut rows = vec![MachineRow {
                name: local.name,
                endpoint_id: local.endpoint_id.to_string(),
                is_self: true,
                status: "direct".into(),
                runs: Some(u32::try_from(runs).unwrap_or(u32::MAX)),
                cap: Some(state.config.limits.global_cap),
                held_accounts: None,
                so_version: local.so_version,
                status_age_s: Some(0),
            }];
            rows.extend(
                active
                    .mesh
                    .members
                    .list()
                    .into_iter()
                    .map(|(member, conn)| MachineRow {
                        name: member.name,
                        endpoint_id: member.address.endpoint_id.to_string(),
                        is_self: false,
                        status: match conn {
                            Some(conn)
                                if conn
                                    .paths()
                                    .iter()
                                    .any(|path| path.is_selected() && path.is_relay()) =>
                            {
                                "relayed"
                            }
                            Some(_) => "direct",
                            None => "unreachable",
                        }
                        .into(),
                        runs: None,
                        cap: None,
                        held_accounts: None,
                        so_version: member.version,
                        status_age_s: None,
                    }),
            );
            rows.sort_by(|a, b| a.name.cmp(&b.name));
            serde_json::to_value(rows).map_err(|_| unavailable("could not encode Machines"))
        }
        _ => unreachable!("checked Mesh method"),
    }
}

async fn start_mesh(state: &Arc<SupervisorState>) -> Result<ActiveMesh, RpcError> {
    let config =
        Config::load(&state.paths).map_err(|_| unavailable("could not load Mesh config"))?;
    ActiveMesh::start(state, &config).await.map_err(|err| {
        tracing::warn!(error = %err, "could not start Mesh");
        unavailable("could not start Mesh")
    })
}

fn enable(state: &SupervisorState, name: Option<&str>) -> Result<(), RpcError> {
    let mut keys = vec![("mesh.enabled", "true")];
    if let Some(name) = name {
        keys.push(("machine.name", name));
    }
    Config::set_many_in_file(&state.paths, &keys)
        .map_err(|_| unavailable("could not save Mesh config"))?;
    Ok(())
}
