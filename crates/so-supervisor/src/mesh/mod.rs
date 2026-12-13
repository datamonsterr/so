//! Machine identity, bilateral membership and the Mesh transport (SPEC 22).

mod identity;
mod invite;
mod local;
mod members;
mod peer;
#[cfg(test)]
mod tests;

use std::io;
use std::net::{Ipv4Addr, SocketAddr};
#[cfg(any(test, feature = "test-support"))]
use std::path::PathBuf;
#[cfg(test)]
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock, Weak};
use std::time::Duration;

use iroh::endpoint::{
    AfterHandshakeOutcome, Connection, EndpointHooks, QuicTransportConfig, presets,
};
use iroh::{Endpoint, EndpointAddr, EndpointId, RelayMode, RelayUrl, TransportAddr};
use iroh_mdns_address_lookup::MdnsAddressLookup;
use serde::{Deserialize, Serialize};
use so_core::Config;
use so_core::proto::{INVALID_PARAMS, INVALID_REQUEST, RpcError, UNAVAILABLE};
use tokio::sync::{Semaphore, mpsc, watch};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::{interval, timeout};

use crate::SupervisorState;

use identity::private_dir;
pub(crate) use local::{Lifecycle, handle_local, start_background};

use self::invite::{INVITE_ALPN, Ticket};
use self::members::Members;
use self::peer::{Hello, PEER_ALPN};

const PROTO: u16 = 1;
const SO_VERSION: &str = env!("CARGO_PKG_VERSION");
const MAX_HANDSHAKES: usize = 32;
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(15);

pub(crate) struct ActiveMesh {
    mesh: Arc<Mesh>,
    task: JoinHandle<()>,
}

impl ActiveMesh {
    pub async fn start(state: &Arc<SupervisorState>, config: &Config) -> io::Result<Self> {
        #[cfg(any(test, feature = "test-support"))]
        let loopback = so_core::env::get("MESH_LOOPBACK").as_deref() == Some("1");
        #[cfg(not(any(test, feature = "test-support")))]
        let loopback = false;
        Self::start_with(state, config, loopback, PROTO, SO_VERSION).await
    }

    async fn start_with(
        state: &Arc<SupervisorState>,
        config: &Config,
        loopback: bool,
        proto: u16,
        version: &str,
    ) -> io::Result<Self> {
        let paths = state.paths.clone();
        let name = config.machine.name.clone();
        #[cfg(any(test, feature = "test-support"))]
        let clock_file = loopback
            .then(|| so_core::env::get("MESH_TEST_CLOCK"))
            .flatten()
            .map(PathBuf::from);
        #[cfg(not(any(test, feature = "test-support")))]
        let clock_file = None;
        let (key, name, members) = tokio::task::spawn_blocking(move || {
            let key = identity::load_key(&paths.config_dir)?;
            let name = identity::machine_name(name);
            let members = Arc::new(Members::load(&paths.config_dir, clock_file)?);
            Ok::<_, io::Error>((key, name, members))
        })
        .await
        .map_err(io::Error::other)??;
        let direct_only = config.mesh.relay == "none";
        #[cfg(any(test, feature = "test-support"))]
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
        let (established, established_rx) = mpsc::unbounded_channel();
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
            established,
            #[cfg(any(test, feature = "test-support"))]
            peer_gate: loopback
                .then(|| so_core::env::get("MESH_TEST_PEER_GATE"))
                .flatten()
                .map(PathBuf::from),
            #[cfg(test)]
            peer_hello_gate: Mutex::default(),
            #[cfg(test)]
            disconnect_gate: Mutex::default(),
            #[cfg(test)]
            handshake_timeout: RwLock::new(HANDSHAKE_TIMEOUT),
            #[cfg(test)]
            dial_timeout: RwLock::new(HANDSHAKE_TIMEOUT),
        });
        let task = spawn_mesh_task(&mesh, state, established_rx);
        Ok(Self { mesh, task })
    }
}

fn spawn_mesh_task(
    mesh: &Arc<Mesh>,
    state: &Arc<SupervisorState>,
    established: mpsc::UnboundedReceiver<Connection>,
) -> JoinHandle<()> {
    // Peer dispatch can start a Mesh through an Operator RPC. Spawn at a synchronous
    // boundary so the two async futures do not have recursive Send bounds.
    tokio::spawn(Arc::clone(mesh).run(Arc::downgrade(state), state.shutdown_signal(), established))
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
        if conn.alpn() == PEER_ALPN {
            if self.0.is_pending(conn.remote_id()) {
                let _ = self.0.expire_pending().await;
            }
            if !self.0.allows_hello(conn.remote_id()) {
                return AfterHandshakeOutcome::Reject {
                    error_code: 1u32.into(),
                    reason: b"membership required".to_vec(),
                };
            }
        }
        AfterHandshakeOutcome::Accept
    }
}

#[cfg(test)]
pub(super) struct TestGate {
    entered: watch::Sender<bool>,
    proceed: watch::Sender<bool>,
}

#[cfg(test)]
impl TestGate {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            entered: watch::channel(false).0,
            proceed: watch::channel(false).0,
        })
    }

    pub async fn pause(&self) {
        self.entered.send_replace(true);
        let mut rx = self.proceed.subscribe();
        let _ = rx.wait_for(|ready| *ready).await;
    }

    pub async fn wait_entered(&self) {
        let mut rx = self.entered.subscribe();
        timeout(so_testkit::WAIT_TIMEOUT, rx.wait_for(|entered| *entered))
            .await
            .expect("timed out waiting for TestGate entry")
            .expect("TestGate channel closed");
    }

    pub fn release(&self) {
        self.proceed.send_replace(true);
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
    established: mpsc::UnboundedSender<Connection>,
    #[cfg(any(test, feature = "test-support"))]
    peer_gate: Option<PathBuf>,
    #[cfg(test)]
    peer_hello_gate: Mutex<Option<Arc<TestGate>>>,
    #[cfg(test)]
    disconnect_gate: Mutex<Option<Arc<TestGate>>>,
    #[cfg(test)]
    handshake_timeout: RwLock<Duration>,
    #[cfg(test)]
    dial_timeout: RwLock<Duration>,
}

impl Mesh {
    fn handshake_timeout(&self) -> Duration {
        #[cfg(test)]
        {
            *self
                .handshake_timeout
                .read()
                .unwrap_or_else(|e| e.into_inner())
        }
        #[cfg(not(test))]
        {
            HANDSHAKE_TIMEOUT
        }
    }

    fn dial_timeout(&self) -> Duration {
        #[cfg(test)]
        {
            *self.dial_timeout.read().unwrap_or_else(|e| e.into_inner())
        }
        #[cfg(not(test))]
        {
            HANDSHAKE_TIMEOUT
        }
    }

    async fn wait_peer_gate(&self) -> Result<(), RpcError> {
        #[cfg(test)]
        {
            let gate = self
                .peer_hello_gate
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take();
            if let Some(gate) = gate {
                gate.pause().await;
            }
        }
        #[cfg(any(test, feature = "test-support"))]
        if let Some(path) = &self.peer_gate
            && tokio::fs::try_exists(path)
                .await
                .map_err(|_| unreachable())?
        {
            tokio::fs::write(path.with_extension("ready"), [])
                .await
                .map_err(|_| unreachable())?;
            while tokio::fs::try_exists(path)
                .await
                .map_err(|_| unreachable())?
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
        if self.members.is_pairing() {
            Ok(())
        } else {
            Err(unreachable())
        }
    }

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
        mut established: mpsc::UnboundedReceiver<Connection>,
    ) {
        let mut tick = interval(Duration::from_millis(250));
        let mut tasks = JoinSet::new();
        let handshakes = Arc::new(Semaphore::new(MAX_HANDSHAKES));
        let invites = Arc::new(Semaphore::new(16));
        let sweeping = Arc::new(AtomicBool::new(false));
        loop {
            tokio::select! {
                _ = shutdown.wait_for(|stop| *stop) => break,
                incoming = self.endpoint.accept() => {
                    let Some(incoming) = incoming else { break };
                    let Ok(handshake) = Arc::clone(&handshakes).try_acquire_owned() else {
                        incoming.refuse();
                        continue;
                    };
                    let mesh = Arc::clone(&self);
                    let state = Weak::clone(&state);
                    let invites = Arc::clone(&invites);
                    tasks.spawn(async move {
                        let Ok(Ok(conn)) = timeout(mesh.handshake_timeout(), incoming).await else { return };
                        drop(handshake);
                        if conn.alpn() == INVITE_ALPN {
                            let Ok(permit) = invites.try_acquire_owned() else {
                                conn.close(1u32.into(), b"Invite busy");
                                return;
                            };
                            let _ = mesh.accept_invite(&conn).await;
                            drop(permit);
                        } else if mesh.accept_peer(&conn).await.is_ok() {
                            mesh.serve_peer(conn, state).await;
                        } else {
                            mesh.members.lost_connection(&conn);
                            conn.close(1u32.into(), b"Peer hello rejected");
                        }
                    });
                }
                Some(conn) = established.recv() => {
                    let mesh = Arc::clone(&self);
                    let state = Weak::clone(&state);
                    tasks.spawn(async move {
                        mesh.serve_peer(conn, state).await;
                    });
                }
                _ = tick.tick() => {
                    if self.members.has_pending() && !sweeping.swap(true, Ordering::AcqRel) {
                        let members = Arc::clone(&self.members);
                        let sweeping = Arc::clone(&sweeping);
                        tasks.spawn(async move {
                            let _ = members.expire_pending().await;
                            sweeping.store(false, Ordering::Release);
                        });
                    }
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
