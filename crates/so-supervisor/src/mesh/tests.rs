use std::path::Path;

use iroh::SecretKey;
use serde_json::{Value, json};
use so_core::fsutil;
use so_core::proto::{METHOD_LIST_RUNS, METHOD_STATUS};

use super::*;
use crate::{Supervisor, SupervisorHandle, SupervisorOptions, default_handlers};
use tokio::io::AsyncReadExt;

async fn machine(
    root: &Path,
    name: &str,
    proto: u16,
    version: &str,
) -> (SupervisorHandle, ActiveMesh) {
    let dir = root.join(name);
    fsutil::create_private_dirs(&dir).unwrap();
    let paths = so_core::Paths::from_dir(dir.clone());
    let mut config = Config::default();
    config.machine.name = Some(name.into());
    config.mesh.relay = "none".into();
    config.save(&paths).unwrap();
    let supervisor = Supervisor::start(
        SupervisorOptions::new(paths, config.clone(), dir.join("so.sock"))
            .with_setup(default_handlers),
    )
    .await
    .unwrap();
    let active = ActiveMesh::start_with(supervisor.state(), &config, true, proto, version)
        .await
        .unwrap();
    (supervisor, active)
}

async fn key_must_be_refused(mesh: &Mesh, key: SecretKey) {
    let outsider = Endpoint::builder(presets::Minimal)
        .relay_mode(RelayMode::Disabled)
        .clear_ip_transports()
        .bind_addr((Ipv4Addr::LOCALHOST, 0))
        .unwrap()
        .secret_key(key)
        .bind()
        .await
        .unwrap();
    let addr = mesh.dial_address(&mesh.address().await);
    let connected = timeout(Duration::from_secs(5), outsider.connect(addr, PEER_ALPN))
        .await
        .unwrap();
    // The client may return from its side of TLS before the receiving endpoint checks its key.
    if let Ok(conn) = connected {
        let reason = timeout(Duration::from_secs(5), conn.closed())
            .await
            .unwrap();
        assert!(
            reason.to_string().contains("membership required"),
            "{reason}"
        );
    }
    outsider.close().await;
}

#[tokio::test]
async fn peer_channel_refuses_untrusted_keys_and_reconnects_after_close() {
    let log = MeshLog::default();
    let _capture = log.capture();
    let root = tempfile::Builder::new().tempdir_in("/tmp").unwrap();
    let (a_supervisor, a) = machine(root.path(), "a", 1, "1.0.0").await;
    let (b_supervisor, b) = machine(root.path(), "b", 1, "1.0.0").await;
    key_must_be_refused(&a.mesh, b.mesh.endpoint.secret_key().clone()).await;

    let offer = a.mesh.invite().await.unwrap();
    let ticket = Ticket::parse(&offer.link).unwrap();
    b.mesh
        .join(b_supervisor.state(), ticket, None)
        .await
        .unwrap();
    let id = b.mesh.endpoint.id();
    let first = a.mesh.members.connection(id).unwrap();
    assert_eq!(
        a.mesh.call(id, METHOD_LIST_RUNS, json!({})).await.unwrap()["runs"],
        json!([])
    );
    assert!(
        b.mesh
            .call(a.mesh.endpoint.id(), METHOD_STATUS, json!({}))
            .await
            .unwrap()["pid"]
            .is_number()
    );
    first.close(1u32.into(), b"test connection drop");
    assert_eq!(
        a.mesh.call(id, METHOD_LIST_RUNS, json!({})).await.unwrap()["runs"],
        json!([])
    );
    let second = a.mesh.members.connection(id).unwrap();
    assert_ne!(first.stable_id(), second.stable_id());

    let member = a.mesh.members.member_named("b").unwrap();
    a.mesh.disconnect(&member).await.unwrap();
    assert!(a.mesh.members.list().is_empty());
    assert!(b.mesh.members.list().is_empty());
    key_must_be_refused(&a.mesh, b.mesh.endpoint.secret_key().clone()).await;
    for state in [a_supervisor.state(), b_supervisor.state()] {
        so_testkit::assert_mesh_secrets_private(&state.paths, &log.0.lock().unwrap(), &offer.link);
    }
    a_supervisor.shutdown().await;
    b_supervisor.shutdown().await;
}

#[tokio::test]
async fn peer_channel_join_reports_both_versions_on_major_mismatch() {
    let root = tempfile::Builder::new().tempdir_in("/tmp").unwrap();
    let (a_supervisor, a) = machine(root.path(), "a", 1, "1.2.3").await;
    let (b_supervisor, b) = machine(root.path(), "b", 2, "2.3.4").await;
    let offer = a.mesh.invite().await.unwrap();
    let result = b
        .mesh
        .join(
            b_supervisor.state(),
            Ticket::parse(&offer.link).unwrap(),
            None,
        )
        .await;
    let error = result.unwrap_err();
    assert!(error.message.contains("peer_version_mismatch"));
    assert!(error.message.contains("so 1.2.3"));
    assert!(error.message.contains("so 2.3.4"));
    assert!(a.mesh.members.list().is_empty());
    assert!(b.mesh.members.list().is_empty());
    a_supervisor.shutdown().await;
    b_supervisor.shutdown().await;
}

#[tokio::test]
async fn peer_channel_invite_write_failure_allows_retry() {
    let root = tempfile::Builder::new().tempdir_in("/tmp").unwrap();
    let (a_state, a) = machine(root.path(), "a", 1, "1.0.0").await;
    let (b_state, b) = machine(root.path(), "b", 1, "1.0.0").await;
    let file = a_state.state().paths.config_dir.join("machines/b.toml");
    std::fs::create_dir(&file).unwrap();
    let invite = a.mesh.invite().await.unwrap();
    assert!(
        b.mesh
            .join(b_state.state(), Ticket::parse(&invite.link).unwrap(), None)
            .await
            .is_err()
    );
    assert!(!a.mesh.members.is_member(b.mesh.endpoint.id()));
    std::fs::remove_dir(file).unwrap();
    b.mesh
        .join(b_state.state(), Ticket::parse(&invite.link).unwrap(), None)
        .await
        .unwrap();
    assert!(a.mesh.members.is_member(b.mesh.endpoint.id()));
    assert!(b.mesh.members.is_member(a.mesh.endpoint.id()));
    a_state.shutdown().await;
    b_state.shutdown().await;
}

#[tokio::test]
async fn peer_channel_joiner_write_failure_never_authorizes_inviter_membership() {
    let root = tempfile::Builder::new().tempdir_in("/tmp").unwrap();
    let (a_state, a) = machine(root.path(), "a", 1, "1.0.0").await;
    let (b_state, b) = machine(root.path(), "b", 1, "1.0.0").await;
    let file = b_state.state().paths.config_dir.join("machines/a.toml");
    std::fs::create_dir(&file).unwrap();
    let invite = a.mesh.invite().await.unwrap();
    assert!(
        b.mesh
            .join(b_state.state(), Ticket::parse(&invite.link).unwrap(), None)
            .await
            .is_err()
    );
    assert!(!a.mesh.members.is_member(b.mesh.endpoint.id()));
    std::fs::remove_dir(file).unwrap();
    b.mesh
        .join(b_state.state(), Ticket::parse(&invite.link).unwrap(), None)
        .await
        .unwrap();
    assert!(a.mesh.members.is_member(b.mesh.endpoint.id()));
    a_state.shutdown().await;
    b_state.shutdown().await;
}

#[tokio::test]
async fn peer_channel_invite_remote_errors_cannot_echo_the_secret() {
    let root = tempfile::Builder::new().tempdir_in("/tmp").unwrap();
    let (_b_state, b) = machine(root.path(), "b", 1, "1.0.0").await;
    let outsider = Endpoint::builder(presets::Minimal)
        .relay_mode(RelayMode::Disabled)
        .clear_ip_transports()
        .bind_addr((Ipv4Addr::LOCALHOST, 0))
        .unwrap()
        .alpns(vec![INVITE_ALPN.to_vec()])
        .bind()
        .await
        .unwrap();
    let mut data = serde_json::to_value(&b.mesh.address().await).unwrap();
    data["endpoint_id"] = json!(outsider.id());
    data["direct_addrs"] = json!(outsider.bound_sockets());
    let secret = [42u8; 16];
    data["secret"] = json!(secret);
    data["expires"] = json!(chrono::Utc::now().timestamp() + 60);
    let encoded = data_encoding::BASE32_NOPAD.encode(&serde_json::to_vec(&data).unwrap());
    let ticket = Ticket::parse(&format!("so://join/{encoded}")).unwrap();
    let malicious = tokio::spawn(async move {
        let conn = outsider.accept().await.unwrap().await.unwrap();
        let mut wire = peer::Wire::accept(&conn).await.unwrap();
        let mut proof = [0u8; 16];
        wire.recv.read_exact(&mut proof).await.unwrap();
        let _: Value = wire.read(peer::HANDSHAKE_BYTES).await.unwrap();
        wire.reply(
            json!(1),
            Err(RpcError::new(
                UNAVAILABLE,
                data_encoding::BASE32_NOPAD.encode(&proof),
            )),
        )
        .await
        .unwrap();
        wire.finish().await;
    });
    let error = b
        .mesh
        .join(_b_state.state(), ticket, None)
        .await
        .unwrap_err();
    assert!(!format!("{error:?}").contains(&data_encoding::BASE32_NOPAD.encode(&secret)));
    assert_eq!(error.message, "unreachable");
    malicious.await.unwrap();
}

fn decode_ticket(link: &str) -> Value {
    let bytes = data_encoding::BASE32_NOPAD
        .decode(link.strip_prefix("so://join/").unwrap().as_bytes())
        .unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

/// Stops after the inviter's reverse hello and leaves confirmation under the test's control.
async fn prepare_invite(
    a: &Mesh,
    b: &Mesh,
    link: &str,
) -> (
    Connection,
    peer::Wire,
    members::Reservation,
    members::PendingJoin,
) {
    let data = decode_ticket(link);
    let proof: [u8; 16] = serde_json::from_value(data["secret"].clone()).unwrap();
    let address = a.address().await;
    let conn = b
        .endpoint
        .connect(b.dial_address(&address), INVITE_ALPN)
        .await
        .unwrap();
    let mut wire = peer::Wire::open(&conn).await.unwrap();
    wire.send.write_all(&proof).await.unwrap();
    wire.write(&json!({"hello": b.hello(), "address": b.address().await}))
        .await
        .unwrap();
    let _: Value = wire.result(peer::HANDSHAKE_BYTES).await.unwrap();
    let member = members::Member {
        name: a.hello().name,
        address,
        version: a.hello().so_version,
        dial: false,
        accepted_invite: None,
        pending_join: None,
    };
    let reserved = b.members.reserve(member, &b.hello().name, None).unwrap();
    wire.write(&true).await.unwrap();
    assert!(wire.result::<bool>(peer::HANDSHAKE_BYTES).await.unwrap());
    let pending = members::PendingJoin {
        digest: invite::digest(&proof),
        expires: data["expires"].as_i64().unwrap(),
        local_name: b.hello().name,
    };
    (conn, wire, reserved, pending)
}

#[tokio::test]
async fn peer_channel_invite_lost_reply_can_resume_from_the_bound_key() {
    let root = tempfile::Builder::new().tempdir_in("/tmp").unwrap();
    let (_a_state, a) = machine(root.path(), "a", 1, "1.0.0").await;
    let (b_state, b) = machine(root.path(), "b", 1, "1.0.0").await;
    let (c_state, c) = machine(root.path(), "c", 1, "1.0.0").await;
    let offer = a.mesh.invite().await.unwrap();
    let (conn, _wire, reserved, _) = prepare_invite(&a.mesh, &b.mesh, &offer.link).await;
    assert!(!a.mesh.members.is_member(b.mesh.endpoint.id()));
    assert!(a.mesh.members.allows_hello(b.mesh.endpoint.id()));
    conn.close(1u32.into(), b"lost reply");
    drop(reserved);
    assert_eq!(
        c.mesh
            .join(c_state.state(), Ticket::parse(&offer.link).unwrap(), None)
            .await
            .unwrap_err()
            .message,
        "invite_used"
    );
    assert!(!a.mesh.members.is_member(c.mesh.endpoint.id()));
    b.mesh
        .join(b_state.state(), Ticket::parse(&offer.link).unwrap(), None)
        .await
        .unwrap();
    assert!(a.mesh.members.is_member(b.mesh.endpoint.id()));
}

#[tokio::test]
async fn peer_channel_invite_lost_final_ack_resumes_prepared_join() {
    let root = tempfile::Builder::new().tempdir_in("/tmp").unwrap();
    let (_a_state, a) = machine(root.path(), "a", 1, "1.0.0").await;
    let (b_state, b) = machine(root.path(), "b", 1, "1.0.0").await;
    let offer = a.mesh.invite().await.unwrap();
    let (conn, mut wire, reserved, pending) = prepare_invite(&a.mesh, &b.mesh, &offer.link).await;
    let reserved = reserved.prepare(pending).await.unwrap();
    wire.write(&true).await.unwrap();
    timeout(Duration::from_secs(5), async {
        while !a.mesh.members.is_member(b.mesh.endpoint.id()) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    // The endpoint disappears before reading the last acknowledgement.
    conn.close(1u32.into(), b"lost acknowledgement");
    drop(reserved);
    assert!(!b.mesh.members.is_member(a.mesh.endpoint.id()));
    b.mesh
        .join(b_state.state(), Ticket::parse(&offer.link).unwrap(), None)
        .await
        .unwrap();
    assert!(b.mesh.members.is_member(a.mesh.endpoint.id()));
    assert_eq!(
        b.mesh
            .join(b_state.state(), Ticket::parse(&offer.link).unwrap(), None)
            .await
            .unwrap_err()
            .message,
        "invite_used"
    );
}

#[tokio::test]
async fn peer_channel_self_disconnect_fences_inflight_confirmation() {
    let root = tempfile::Builder::new().tempdir_in("/tmp").unwrap();
    let (a_state, a) = machine(root.path(), "a", 1, "1.0.0").await;
    let (_b_state, b) = machine(root.path(), "b", 1, "1.0.0").await;
    let offer = a.mesh.invite().await.unwrap();
    let (_conn, mut wire, reserved, pending) = prepare_invite(&a.mesh, &b.mesh, &offer.link).await;
    let _prepared = reserved.prepare(pending).await.unwrap();

    assert!(
        a.mesh
            .disconnect_self(&a_state.state().paths)
            .await
            .unwrap()
    );
    wire.write(&true).await.unwrap();
    assert!(wire.result::<bool>(peer::HANDSHAKE_BYTES).await.is_err());
    assert!(!a.mesh.members.is_member(b.mesh.endpoint.id()));
    drop(a);
    let paths = &a_state.state().paths;
    let config = Config::set_in_file(paths, "mesh.enabled", "true").unwrap();
    let a = ActiveMesh::start_with(a_state.state(), &config, true, 1, "1.0.0")
        .await
        .unwrap();
    key_must_be_refused(&a.mesh, b.mesh.endpoint.secret_key().clone()).await;
}

#[tokio::test]
async fn peer_channel_inviter_rejects_a_genuinely_expired_invite() {
    let root = tempfile::Builder::new().tempdir_in("/tmp").unwrap();
    let (_a_state, a) = machine(root.path(), "a", 1, "1.0.0").await;
    let (b_state, b) = machine(root.path(), "b", 1, "1.0.0").await;
    let offer = a.mesh.issue_invite(2).await.unwrap();
    let ticket = Ticket::parse(&offer.link).unwrap();
    while chrono::Utc::now().timestamp() < offer.expires {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // Parsing happened before expiry. Only the inviter can reject this attempt.
    let err = b
        .mesh
        .join(b_state.state(), ticket, None)
        .await
        .unwrap_err();
    assert_eq!(err.message, "invite_expired");
    assert!(a.mesh.members.list().is_empty());
}

#[tokio::test]
async fn peer_channel_hello_rejects_existing_member_on_major_mismatch() {
    let log = MeshLog::default();
    let _capture = log.capture();
    let root = tempfile::Builder::new().tempdir_in("/tmp").unwrap();
    let (a_state, a) = machine(root.path(), "a", 1, "1.2.3").await;
    let (b_state, b) = machine(root.path(), "b", 1, "1.3.4").await;
    let offer = a.mesh.invite().await.unwrap();
    b.mesh
        .join(b_state.state(), Ticket::parse(&offer.link).unwrap(), None)
        .await
        .unwrap();
    {
        let mut hello = a.mesh.hello.write().unwrap();
        hello.proto = 2;
        hello.so_version = "2.0.1".into();
    }
    a.mesh
        .members
        .connection(b.mesh.endpoint.id())
        .unwrap()
        .close(1u32.into(), b"test version change");
    let error = a.mesh.dial_peer(&b.mesh.address().await).await.unwrap_err();
    assert!(error.message.contains("peer_version_mismatch"));
    assert!(error.message.contains("so 2.0.1"));
    assert!(error.message.contains("so 1.3.4"));
    for state in [a_state.state(), b_state.state()] {
        so_testkit::assert_mesh_secrets_private(&state.paths, &log.0.lock().unwrap(), &offer.link);
    }
}

#[derive(Clone, Default)]
struct MeshLog(Arc<Mutex<Vec<u8>>>);

impl MeshLog {
    fn capture(&self) -> tracing::dispatcher::DefaultGuard {
        let writer = self.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::DEBUG)
            .with_writer(move || writer.clone())
            .finish();
        tracing::subscriber::set_default(subscriber)
    }
}

impl std::io::Write for MeshLog {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
