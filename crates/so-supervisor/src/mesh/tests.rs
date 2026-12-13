use std::path::Path;
use std::sync::Arc;

use iroh::SecretKey;
use serde_json::{Value, json};
use so_core::fsutil;
use so_core::proto::{
    METHOD_LIST_RUNS, METHOD_MESH_DISCONNECT, METHOD_MESH_INVITE, METHOD_MESH_JOIN,
    METHOD_MESH_MACHINES, METHOD_STATUS, RpcError, UNAVAILABLE,
};

use super::*;
use crate::{
    ConnCtx, Supervisor, SupervisorClient, SupervisorHandle, SupervisorOptions, default_handlers,
};
use tokio::io::AsyncReadExt;

pub(super) async fn machine(
    root: &Path,
    name: &str,
    proto: u16,
    version: &str,
) -> (SupervisorHandle, ActiveMesh) {
    machine_with_lan(root, name, proto, version, None).await
}

async fn machine_with_lan(
    root: &Path,
    name: &str,
    proto: u16,
    version: &str,
    lan: Option<Arc<discovery::MemoryLan>>,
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
    let active = ActiveMesh::start_with_lan(supervisor.state(), &config, true, proto, version, lan)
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
    let log = MeshLog::default();
    let _capture = log.capture();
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
    for state in [a_supervisor.state(), b_supervisor.state()] {
        so_testkit::assert_mesh_secrets_private(&state.paths, &log.0.lock().unwrap(), &offer.link);
    }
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

#[tokio::test]
async fn peer_channel_hello_itself_promotes_the_claimed_endpoint() {
    let root = tempfile::Builder::new().tempdir_in("/tmp").unwrap();
    let (a_state, a) = machine(root.path(), "a", 1, "1.0.0").await;
    let (_b_state, b) = machine(root.path(), "b", 1, "1.0.0").await;
    let offer = a.mesh.invite().await.unwrap();
    let (invite_conn, mut wire) = send_invite_claim(&a.mesh, &b.mesh, &offer.link).await;
    let _: Value = wire.result(peer::HANDSHAKE_BYTES).await.unwrap();
    let file = a_state.state().paths.config_dir.join("machines/b.toml");
    assert!(!file.exists());

    // The joiner persists its membership and then makes a separate Peer hello.
    let address = a.mesh.address().await;
    b.mesh
        .members
        .add_member(
            members::Member {
                name: "a".into(),
                address: address.clone(),
                version: "1.0.0".into(),
                dial: false,
                accepted_invite: None,
            },
            "b".into(),
        )
        .await
        .unwrap();
    let conn = b
        .mesh
        .endpoint
        .connect(b.mesh.dial_address(&address), PEER_ALPN)
        .await
        .unwrap();
    let _: Value = peer::call(
        &conn,
        "peer_hello",
        json!(b.mesh.hello()),
        peer::HANDSHAKE_BYTES,
    )
    .await
    .unwrap();
    assert!(file.is_file());
    assert!(a.mesh.members.is_member(b.mesh.endpoint.id()));
    invite_conn.close(0u32.into(), b"test completed");
}

#[tokio::test]
async fn peer_channel_expiry_is_decided_by_the_inviter() {
    let root = tempfile::Builder::new().tempdir_in("/tmp").unwrap();
    let (_a_state, a) = machine(root.path(), "a", 1, "1.0.0").await;
    let (b_state, b) = machine(root.path(), "b", 1, "1.0.0").await;
    let expired = a.mesh.issue_invite(-120).await.unwrap();
    let _new_offer = a.mesh.invite().await.unwrap();
    let ticket =
        Ticket::parse(&expired.link).expect("client must let the inviter classify the ticket");
    assert_eq!(
        b.mesh
            .join(b_state.state(), ticket, None)
            .await
            .unwrap_err()
            .message,
        "invite_expired"
    );
}

async fn send_invite_claim(a: &Mesh, b: &Mesh, link: &str) -> (Connection, peer::Wire) {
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
    (conn, wire)
}

#[tokio::test]
async fn peer_channel_pending_endpoint_cannot_call_non_hello_rpcs() {
    let root = tempfile::Builder::new().tempdir_in("/tmp").unwrap();
    let (a_state, a) = machine(root.path(), "a", 1, "1.0.0").await;
    let (_b_state, b) = machine(root.path(), "b", 1, "1.0.0").await;
    let offer = a.mesh.invite().await.unwrap();
    let (_invite_conn, mut wire) = send_invite_claim(&a.mesh, &b.mesh, &offer.link).await;
    let _: Value = wire.result(peer::HANDSHAKE_BYTES).await.unwrap();
    assert!(a.mesh.members.is_pending(b.mesh.endpoint.id()));

    let raw = Endpoint::builder(presets::Minimal)
        .relay_mode(RelayMode::Disabled)
        .clear_ip_transports()
        .bind_addr((Ipv4Addr::LOCALHOST, 0))
        .unwrap()
        .secret_key(b.mesh.endpoint.secret_key().clone())
        .bind()
        .await
        .unwrap();
    let address = a.mesh.address().await;
    let conn = raw
        .connect(b.mesh.dial_address(&address), PEER_ALPN)
        .await
        .unwrap();
    let err = peer::call::<Value>(&conn, METHOD_LIST_RUNS, json!({}), peer::HANDSHAKE_BYTES)
        .await
        .unwrap_err();
    assert!(err.message.contains("peer_hello required"), "{err:?}");
    assert!(!a.mesh.members.is_member(b.mesh.endpoint.id()));
    assert!(
        !a_state
            .state()
            .paths
            .config_dir
            .join("machines/b.toml")
            .exists()
    );
    raw.close().await;
}

#[tokio::test]
async fn peer_channel_lost_invite_reply_allows_same_endpoint_retry_and_blocks_others() {
    let root = tempfile::Builder::new().tempdir_in("/tmp").unwrap();
    let (_a_state, a) = machine(root.path(), "a", 1, "1.0.0").await;
    let (b_state, b) = machine(root.path(), "b", 1, "1.0.0").await;
    let (c_state, c) = machine(root.path(), "c", 1, "1.0.0").await;
    let offer = a.mesh.invite().await.unwrap();

    let (conn, _wire) = send_invite_claim(&a.mesh, &b.mesh, &offer.link).await;
    a.mesh.members.wait_pending(b.mesh.endpoint.id()).await;
    // Simulate a lost Invite reply before B reads or persists anything.
    conn.close(1u32.into(), b"lost reply");
    assert!(!a.mesh.members.is_member(b.mesh.endpoint.id()));
    assert!(a.mesh.members.allows_hello(b.mesh.endpoint.id()));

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
    assert!(b.mesh.members.is_member(a.mesh.endpoint.id()));
}

#[tokio::test]
async fn peer_channel_disconnect_between_claim_and_promotion_prevents_later_promotion() {
    let root = tempfile::Builder::new().tempdir_in("/tmp").unwrap();
    let (a_state, a) = machine(root.path(), "a", 1, "1.0.0").await;
    let (b_state, b) = machine(root.path(), "b", 1, "1.0.0").await;
    let offer = a.mesh.invite().await.unwrap();
    let (_invite_conn, mut wire) = send_invite_claim(&a.mesh, &b.mesh, &offer.link).await;
    let _: Value = wire.result(peer::HANDSHAKE_BYTES).await.unwrap();
    assert!(a.mesh.members.is_pending(b.mesh.endpoint.id()));

    // Disconnect the pending entry before peer_hello arrives.
    let member = a.mesh.members.member_named("b").unwrap();
    assert!(!a.mesh.disconnect(&member).await.unwrap());
    assert!(!a.mesh.members.is_pending(b.mesh.endpoint.id()));
    assert!(!a.mesh.members.allows_hello(b.mesh.endpoint.id()));
    key_must_be_refused(&a.mesh, b.mesh.endpoint.secret_key().clone()).await;
    assert_eq!(
        b.mesh
            .join(b_state.state(), Ticket::parse(&offer.link).unwrap(), None)
            .await
            .unwrap_err()
            .message,
        "invite_used"
    );
    assert!(!a.mesh.members.is_member(b.mesh.endpoint.id()));

    // Also verify self-disconnect serialized with an in-flight peer_hello fences promotion.
    let offer2 = a.mesh.invite().await.unwrap();
    let gate = TestGate::new();
    *a.mesh.peer_hello_gate.lock().unwrap() = Some(Arc::clone(&gate));
    let join_task = tokio::spawn({
        let b_mesh = Arc::clone(&b.mesh);
        let b_state = Arc::clone(b_state.state());
        let ticket = Ticket::parse(&offer2.link).unwrap();
        async move { b_mesh.join(&b_state, ticket, None).await }
    });
    gate.wait_entered().await;
    assert!(a.mesh.disconnect_self(a_state.state()).await.unwrap());
    gate.release();
    assert!(join_task.await.unwrap().is_err());
    assert!(!a.mesh.members.is_member(b.mesh.endpoint.id()));
    assert!(!b.mesh.members.is_member(a.mesh.endpoint.id()));
    assert!(
        !b_state
            .state()
            .paths
            .config_dir
            .join("machines/a.toml")
            .exists()
    );

    drop(a);
    let paths = &a_state.state().paths;
    let config = Config::set_in_file(paths, "mesh.enabled", "true").unwrap();
    let a = ActiveMesh::start_with(a_state.state(), &config, true, 1, "1.0.0")
        .await
        .unwrap();
    key_must_be_refused(&a.mesh, b.mesh.endpoint.secret_key().clone()).await;
}

#[tokio::test]
async fn peer_channel_pending_expiry_within_grace_vs_after_grace() {
    let root = tempfile::Builder::new().tempdir_in("/tmp").unwrap();
    let (_a_state, a) = machine(root.path(), "a", 1, "1.0.0").await;
    let (b_state, b) = machine(root.path(), "b", 1, "1.0.0").await;
    let (c_state, c) = machine(root.path(), "c", 1, "1.0.0").await;
    a.mesh.members.set_test_time(1_000_000);
    let offer = a.mesh.invite().await.unwrap();
    let (invite_conn, mut wire) = send_invite_claim(&a.mesh, &b.mesh, &offer.link).await;
    let _: Value = wire.result(peer::HANDSHAKE_BYTES).await.unwrap();
    invite_conn.close(0u32.into(), b"claim completed");

    // Past Invite expiry, within grace: other endpoints get invite_used; same endpoint can complete.
    a.mesh.members.set_test_time(offer.expires + 10);
    assert_eq!(
        c.mesh
            .join(c_state.state(), Ticket::parse(&offer.link).unwrap(), None)
            .await
            .unwrap_err()
            .message,
        "invite_used"
    );
    b.mesh
        .join(b_state.state(), Ticket::parse(&offer.link).unwrap(), None)
        .await
        .unwrap();
    assert!(a.mesh.members.is_member(b.mesh.endpoint.id()));

    // Past Invite expiry + grace: pending entry is deleted, Peer channel is refused, and retries get invite_expired.
    let (_a2_state, a2) = machine(root.path(), "a2", 1, "1.0.0").await;
    let (b2_state, b2) = machine(root.path(), "b2", 1, "1.0.0").await;
    let (c2_state, c2) = machine(root.path(), "c2", 1, "1.0.0").await;
    a2.mesh.members.set_test_time(2_000_000);
    let offer2 = a2.mesh.invite().await.unwrap();
    let (invite_conn2, mut wire2) = send_invite_claim(&a2.mesh, &b2.mesh, &offer2.link).await;
    let _: Value = wire2.result(peer::HANDSHAKE_BYTES).await.unwrap();
    invite_conn2.close(0u32.into(), b"claim completed");

    a2.mesh
        .members
        .set_test_time(offer2.expires + invite::GRACE_SECONDS);
    key_must_be_refused(&a2.mesh, b2.mesh.endpoint.secret_key().clone()).await;
    assert!(!a2.mesh.members.is_pending(b2.mesh.endpoint.id()));
    assert_eq!(
        b2.mesh
            .join(b2_state.state(), Ticket::parse(&offer2.link).unwrap(), None)
            .await
            .unwrap_err()
            .message,
        "invite_expired"
    );
    assert_eq!(
        c2.mesh
            .join(c2_state.state(), Ticket::parse(&offer2.link).unwrap(), None)
            .await
            .unwrap_err()
            .message,
        "invite_expired"
    );
}

#[tokio::test]
async fn peer_channel_queued_mutation_behind_disconnect_is_refused() {
    let root = tempfile::Builder::new().tempdir_in("/tmp").unwrap();
    let (a_state, a) = machine(root.path(), "a", 1, "1.0.0").await;
    let (b_state, b) = machine(root.path(), "b", 1, "1.0.0").await;
    let offer = a.mesh.invite().await.unwrap();
    b.mesh
        .join(b_state.state(), Ticket::parse(&offer.link).unwrap(), None)
        .await
        .unwrap();

    let b_id = b.mesh.endpoint.id();
    let a_id = a.mesh.endpoint.id();
    let a_mesh = Arc::clone(&a.mesh);
    let b_mesh = Arc::clone(&b.mesh);
    let invites_before =
        std::fs::read_to_string(a_state.state().paths.config_dir.join("mesh/invites.toml"))
            .unwrap();
    a_state.state().mesh.set(a);

    let gate = TestGate::new();
    *b_mesh.disconnect_gate.lock().unwrap() = Some(Arc::clone(&gate));
    let mut peer_waiters = a_state.state().mesh.peer_waiters.subscribe();

    let (tx, _rx) = tokio::sync::mpsc::channel(1);
    let (_closed_tx, closed_rx) = tokio::sync::watch::channel(false);
    let mut operator_conn = ConnCtx::new(crate::dispatch::Notifier::new(tx), closed_rx);
    operator_conn.make_test_operator();

    let disconnect_task = tokio::spawn({
        let state = Arc::clone(a_state.state());
        async move {
            local::handle_local(
                &state,
                &operator_conn,
                METHOD_MESH_DISCONNECT,
                &json!({"name": "b"}),
            )
            .await
            .unwrap()
        }
    });

    gate.wait_entered().await;
    // A committed the tombstone before notifying B. A live RPC is rejected
    // immediately and a queued Peer-context request is rechecked after the operation.
    let (ptx, _prx) = tokio::sync::mpsc::channel(1);
    let (_pclosed_tx, pclosed_rx) = tokio::sync::watch::channel(false);
    let peer_ctx = ConnCtx::peer(
        crate::dispatch::Notifier::new(ptx),
        pclosed_rx,
        Default::default(),
        b_id,
    );
    let queued_local = tokio::spawn({
        let state = Arc::clone(a_state.state());
        async move {
            local::handle_local(&state, &peer_ctx, METHOD_MESH_INVITE, &Value::Null)
                .await
                .unwrap()
        }
    });
    let peer_mutation =
        tokio::spawn(async move { b_mesh.call(a_id, METHOD_MESH_INVITE, Value::Null).await });

    timeout(
        so_testkit::WAIT_TIMEOUT,
        peer_waiters.wait_for(|count| *count >= 1),
    )
    .await
    .expect("timed out waiting for queued Peer mutations")
    .unwrap();
    gate.release();

    let disconnected = disconnect_task.await.unwrap().unwrap();
    assert_eq!(disconnected["remote_removed"], true);
    let local_err = queued_local.await.unwrap().unwrap_err();
    assert!(
        local_err.message.contains("membership required"),
        "{local_err:?}"
    );
    assert!(peer_mutation.await.unwrap().is_err());
    assert!(!a_mesh.members.is_member(b_id));
    assert_eq!(
        std::fs::read_to_string(a_state.state().paths.config_dir.join("mesh/invites.toml"))
            .unwrap(),
        invites_before
    );
}

#[tokio::test]
async fn peer_channel_join_awaits_persistence_beyond_network_timeout() {
    let root = tempfile::Builder::new().tempdir_in("/tmp").unwrap();
    let (_a_state, a) = machine(root.path(), "a", 1, "1.0.0").await;
    let (b_state, b) = machine(root.path(), "b", 1, "1.0.0").await;
    let offer = a.mesh.invite().await.unwrap();

    // Pause persistence in remove() after dial_peer_as hits its network timeout.
    // Arm remove_gate before join starts so it cannot race the short dial timeout.
    let hello_gate = TestGate::new();
    let remove_gate = members::BlockingGate::new();
    *a.mesh.peer_hello_gate.lock().unwrap() = Some(Arc::clone(&hello_gate));
    *b.mesh.dial_timeout.write().unwrap() = Duration::from_millis(150);
    *b.mesh.members.remove_gate.lock().unwrap() = Some(Arc::clone(&remove_gate));
    let b_mesh = Arc::clone(&b.mesh);
    b_state.state().mesh.set(b);

    let (tx, _rx) = tokio::sync::mpsc::channel(1);
    let (_closed_tx, closed_rx) = tokio::sync::watch::channel(false);
    let mut operator_conn = ConnCtx::new(crate::dispatch::Notifier::new(tx), closed_rx);
    operator_conn.make_test_operator();

    let mut join_task = tokio::spawn({
        let state = Arc::clone(b_state.state());
        let link = offer.link.clone();
        async move {
            local::handle_local(
                &state,
                &operator_conn,
                METHOD_MESH_JOIN,
                &json!({"link": link}),
            )
            .await
            .unwrap()
        }
    });

    // At this point exchange_invite and add_member already succeeded and dial_peer_as timed out into remove().
    remove_gate.wait_entered().await;
    let member_file = b_state.state().paths.config_dir.join("machines/a.toml");
    assert!(!member_file.exists());

    // Network timeout has fired and cleanup persistence is running: permit stays held and task stays alive.
    assert!(b_state.state().mesh.is_operation_locked());
    assert!(
        timeout(Duration::from_millis(50), &mut join_task)
            .await
            .is_err(),
        "persistence cleanup must not be cancelled by timeout"
    );
    remove_gate.release();
    let err = join_task.await.unwrap().unwrap_err();
    assert_eq!(err.message, "unreachable");
    assert!(!member_file.exists());
    assert!(!b_mesh.members.is_member(a.mesh.endpoint.id()));
    assert!(!b_state.state().mesh.is_operation_locked());
    hello_gate.release();
}

#[tokio::test]
async fn peer_channel_inviter_rejects_a_genuinely_expired_invite() {
    let log = MeshLog::default();
    let _capture = log.capture();
    let root = tempfile::Builder::new().tempdir_in("/tmp").unwrap();
    let (a_state, a) = machine(root.path(), "a", 1, "1.0.0").await;
    let (b_state, b) = machine(root.path(), "b", 1, "1.0.0").await;
    a.mesh.members.set_test_time(1_000_000);
    let offer = a.mesh.invite().await.unwrap();
    let ticket = Ticket::parse(&offer.link).unwrap();
    a.mesh.members.set_test_time(offer.expires);
    let err = b
        .mesh
        .join(b_state.state(), ticket, None)
        .await
        .unwrap_err();
    assert_eq!(err.message, "invite_expired");
    assert!(a.mesh.members.list().is_empty());
    for state in [a_state.state(), b_state.state()] {
        so_testkit::assert_mesh_secrets_private(&state.paths, &log.0.lock().unwrap(), &offer.link);
    }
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

#[tokio::test]
async fn local_disconnect_self_error_still_clears_active_mesh() {
    let root = tempfile::Builder::new().tempdir_in("/tmp").unwrap();
    let (a_state, a) = machine(root.path(), "a", 1, "1.0.0").await;
    a_state.state().mesh.set(a);
    assert!(a_state.state().mesh.is_active());

    // Cause Config::set_in_file inside disconnect_self to fail after stop_pairing().
    std::fs::write(
        a_state.state().paths.config_dir.join("config.toml"),
        "not = [valid toml",
    )
    .unwrap();

    let (tx, _rx) = tokio::sync::mpsc::channel(1);
    let (_closed_tx, closed_rx) = tokio::sync::watch::channel(false);
    let mut operator_conn = ConnCtx::new(crate::dispatch::Notifier::new(tx), closed_rx);
    operator_conn.make_test_operator();

    let err = local::handle_local(
        a_state.state(),
        &operator_conn,
        METHOD_MESH_DISCONNECT,
        &json!({"name": "a"}),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert!(!err.message.is_empty());
    assert!(!a_state.state().mesh.is_active());
}

#[tokio::test]
async fn join_with_name_is_refused_while_pending_joiner_exists() {
    let root = tempfile::Builder::new().tempdir_in("/tmp").unwrap();
    let (a_state, a) = machine(root.path(), "a", 1, "1.0.0").await;
    let (_b_state, b) = machine(root.path(), "b", 1, "1.0.0").await;
    let (_c_state, c) = machine(root.path(), "c", 1, "1.0.0").await;

    let offer = a.mesh.invite().await.unwrap();
    let (_invite_conn, mut wire) = send_invite_claim(&a.mesh, &b.mesh, &offer.link).await;
    let _: Value = wire.result(peer::HANDSHAKE_BYTES).await.unwrap();
    assert!(a.mesh.members.is_pending(b.mesh.endpoint.id()));

    let c_offer = c.mesh.invite().await.unwrap();
    let err = a
        .mesh
        .join(
            a_state.state(),
            Ticket::parse(&c_offer.link).unwrap(),
            Some("b".into()),
        )
        .await
        .unwrap_err();
    assert!(
        err.message
            .contains("cannot rename a Machine with existing members"),
        "{err:?}"
    );
}

#[tokio::test]
async fn accept_hello_resolves_a_name_clash_during_promotion() {
    let root = tempfile::Builder::new().tempdir_in("/tmp").unwrap();
    let (_a_state, a) = machine(root.path(), "a", 1, "1.0.0").await;
    let (_b_state, b) = machine(root.path(), "b", 1, "1.0.0").await;

    let offer = a.mesh.invite().await.unwrap();
    let (_invite_conn, mut wire) = send_invite_claim(&a.mesh, &b.mesh, &offer.link).await;
    let _: Value = wire.result(peer::HANDSHAKE_BYTES).await.unwrap();
    assert!(a.mesh.members.is_pending(b.mesh.endpoint.id()));

    b.mesh
        .members
        .add_member(
            members::Member {
                name: "a".into(),
                address: a.mesh.address().await,
                version: "1.0.0".into(),
                dial: false,
                accepted_invite: None,
            },
            "b".into(),
        )
        .await
        .unwrap();

    a.mesh.hello.write().unwrap().name = "b".into();
    let secret: [u8; 16] =
        serde_json::from_value(decode_ticket(&offer.link)["secret"].clone()).unwrap();
    let _conn = b
        .mesh
        .dial_peer_as(&a.mesh.address().await, &b.mesh.hello(), &[&secret])
        .await
        .unwrap();
    assert!(a.mesh.members.is_member(b.mesh.endpoint.id()));
    assert_eq!(b.mesh.hello().name, "b-2");
}

async fn gated_startup(root: &Path, fail: bool) -> (SupervisorHandle, Arc<TestGate>) {
    let dir = root.join("cfg");
    fsutil::create_private_dirs(&dir).unwrap();
    if fail {
        // A regular file in place of the Mesh directory makes startup fail.
        std::fs::write(dir.join("mesh"), b"not-a-dir").unwrap();
    }
    let paths = so_core::Paths::from_dir(dir);
    let mut config = Config::default();
    config.machine.name = Some("local-first".into());
    config.mesh.enabled = true;
    config.mesh.relay = "none".into();
    config.save(&paths).unwrap();
    let sock = root.join("run/so.sock");

    let gate = TestGate::new();
    let gate_setup = Arc::clone(&gate);
    let opts = SupervisorOptions::new(paths, config, sock).with_setup(move |state| {
        default_handlers(state);
        *state.mesh.startup_gate.lock().unwrap() = Some(gate_setup);
        state
            .mesh
            .startup_loopback
            .store(true, std::sync::atomic::Ordering::Relaxed);
    });

    let sup = timeout(Duration::from_secs(2), Supervisor::start(opts))
        .await
        .expect("Supervisor::start must not block on Mesh")
        .unwrap();
    gate.wait_entered().await;
    assert!(sup.state().mesh.is_active());
    (sup, gate)
}

async fn status_client(sup: &SupervisorHandle) -> SupervisorClient {
    timeout(Duration::from_secs(2), async {
        let client = SupervisorClient::connect(sup.socket_path()).await.unwrap();
        client.hello_inspect("test", "/tmp", None).await.unwrap();
        let status: Value = client.call(METHOD_STATUS, &()).await.unwrap();
        assert!(status["pid"].is_number());
        client
    })
    .await
    .expect("local hello and status must not block on Mesh")
}

async fn queue_mesh_rpc(
    sup: &SupervisorHandle,
    method: &'static str,
    params: Value,
) -> JoinHandle<Result<Value, RpcError>> {
    let state = Arc::clone(sup.state());
    let mut waiters = state.mesh.local_waiters.subscribe();
    let queued = *waiters.borrow() + 1;
    // Call the handler directly so a transport shutdown cannot hide its error.
    let rpc = tokio::spawn(async move {
        let (tx, _rx) = mpsc::channel(1);
        let (_closed, closed) = watch::channel(false);
        let mut ctx = ConnCtx::new(crate::dispatch::Notifier::new(tx), closed);
        ctx.make_test_operator();
        local::handle_local(&state, &ctx, method, &params)
            .await
            .unwrap()
    });
    timeout(so_testkit::WAIT_TIMEOUT, waiters.wait_for(|n| *n == queued))
        .await
        .expect("Mesh RPC must reach the lifecycle permit")
        .unwrap();
    assert!(!rpc.is_finished());
    rpc
}

async fn mesh_rpc_result(rpc: JoinHandle<Result<Value, RpcError>>) -> Result<Value, RpcError> {
    timeout(so_testkit::WAIT_TIMEOUT, rpc)
        .await
        .expect("queued Mesh RPC must complete")
        .unwrap()
}

async fn startup_invite(root: &Path) -> (SupervisorHandle, ActiveMesh, Value) {
    timeout(so_testkit::WAIT_TIMEOUT, async {
        let (remote, inviter) = machine(root, "remote", PROTO, SO_VERSION).await;
        let offer = inviter.mesh.invite().await.unwrap();
        (remote, inviter, json!({ "link": offer.link }))
    })
    .await
    .expect("remote Machine must issue an Invite")
}

#[tokio::test]
async fn local_socket_serves_promptly_when_mesh_startup_is_blocked() {
    let root = tempfile::Builder::new().tempdir_in("/tmp").unwrap();
    let (sup, gate) = gated_startup(root.path(), false).await;
    let client = status_client(&sup).await;

    let machines_fut = tokio::spawn(async move {
        client
            .call::<_, Vec<Value>>(METHOD_MESH_MACHINES, Value::Null)
            .await
            .unwrap()
    });
    tokio::task::yield_now().await;
    assert!(!machines_fut.is_finished());

    gate.release();
    let rows = timeout(so_testkit::WAIT_TIMEOUT, machines_fut)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["name"], "local-first");
    assert_eq!(rows[0]["self"], true);
    timeout(so_testkit::WAIT_TIMEOUT, sup.shutdown())
        .await
        .unwrap();
}

#[tokio::test]
async fn mesh_mutations_wait_for_startup() {
    let root = tempfile::Builder::new().tempdir_in("/tmp").unwrap();
    let (remote, _inviter, join_params) = startup_invite(root.path()).await;
    let (sup, gate) = gated_startup(root.path(), false).await;
    let invite = queue_mesh_rpc(&sup, METHOD_MESH_INVITE, Value::Null).await;
    let join = queue_mesh_rpc(&sup, METHOD_MESH_JOIN, join_params).await;
    let disconnect =
        queue_mesh_rpc(&sup, METHOD_MESH_DISCONNECT, json!({ "name": "remote" })).await;

    gate.release();
    assert!(mesh_rpc_result(invite).await.unwrap()["link"].is_string());
    assert_eq!(mesh_rpc_result(join).await.unwrap()["name"], "remote");
    assert_eq!(
        mesh_rpc_result(disconnect).await.unwrap()["remote_removed"],
        true
    );
    timeout(so_testkit::WAIT_TIMEOUT, sup.shutdown())
        .await
        .unwrap();
    timeout(so_testkit::WAIT_TIMEOUT, remote.shutdown())
        .await
        .unwrap();
}

#[tokio::test]
async fn queued_mesh_mutations_stop_when_shutdown_interrupts_startup() {
    let root = tempfile::Builder::new().tempdir_in("/tmp").unwrap();
    let (remote, _inviter, join_params) = startup_invite(root.path()).await;
    let (sup, _gate) = gated_startup(root.path(), false).await;
    let paths = sup.state().paths.clone();
    let before = std::fs::read(paths.config_toml()).unwrap();
    let invite = queue_mesh_rpc(&sup, METHOD_MESH_INVITE, Value::Null).await;
    let join = queue_mesh_rpc(&sup, METHOD_MESH_JOIN, join_params).await;
    let disconnect = queue_mesh_rpc(
        &sup,
        METHOD_MESH_DISCONNECT,
        json!({ "name": "local-first" }),
    )
    .await;

    timeout(so_testkit::WAIT_TIMEOUT, sup.shutdown())
        .await
        .unwrap();
    for rpc in [invite, join, disconnect] {
        let err = mesh_rpc_result(rpc).await.unwrap_err();
        assert_eq!(err.code, UNAVAILABLE);
        assert_eq!(err.message, "supervisor shutting down");
    }
    assert_eq!(std::fs::read(paths.config_toml()).unwrap(), before);
    assert!(!paths.config_dir.join("mesh").exists());
    assert!(!paths.config_dir.join("machines").exists());
    timeout(so_testkit::WAIT_TIMEOUT, remote.shutdown())
        .await
        .unwrap();
}

#[tokio::test]
async fn local_socket_serves_when_mesh_startup_fails() {
    let root = tempfile::Builder::new().tempdir_in("/tmp").unwrap();
    let (remote, _inviter, join_params) = startup_invite(root.path()).await;
    let (sup, gate) = gated_startup(root.path(), true).await;
    let client = status_client(&sup).await;
    let invite = queue_mesh_rpc(&sup, METHOD_MESH_INVITE, Value::Null).await;
    let join = queue_mesh_rpc(&sup, METHOD_MESH_JOIN, join_params).await;
    let disconnect =
        queue_mesh_rpc(&sup, METHOD_MESH_DISCONNECT, json!({ "name": "remote" })).await;

    gate.release();
    let rows: Vec<Value> = timeout(so_testkit::WAIT_TIMEOUT, async {
        client
            .call(METHOD_MESH_MACHINES, Value::Null)
            .await
            .unwrap()
    })
    .await
    .expect("local RPCs must succeed even when Mesh fails");
    assert!(rows.is_empty());
    for rpc in [invite, join] {
        assert_eq!(
            mesh_rpc_result(rpc).await.unwrap_err().message,
            "could not start Mesh"
        );
    }
    assert_eq!(
        mesh_rpc_result(disconnect).await.unwrap_err().message,
        "Mesh is disabled"
    );
    timeout(so_testkit::WAIT_TIMEOUT, sup.shutdown())
        .await
        .unwrap();
    timeout(so_testkit::WAIT_TIMEOUT, remote.shutdown())
        .await
        .unwrap();
}

#[tokio::test]
async fn peer_machines_waits_for_startup_before_authorizing() {
    let root = tempfile::Builder::new().tempdir_in("/tmp").unwrap();
    let (sup, gate) = gated_startup(root.path(), false).await;
    let (tx, _rx) = mpsc::channel(1);
    let (_closed, closed) = watch::channel(false);
    let ctx = ConnCtx::peer(
        crate::dispatch::Notifier::new(tx),
        closed,
        Default::default(),
        SecretKey::generate().public(),
    );
    {
        let mut machines = std::pin::pin!(local::handle_local(
            sup.state(),
            &ctx,
            METHOD_MESH_MACHINES,
            &Value::Null,
        ));
        std::future::poll_fn(|cx| {
            assert!(machines.as_mut().poll(cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        gate.release();
        let err = timeout(so_testkit::WAIT_TIMEOUT, machines)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert_eq!(err.message, member_required().message);
    }
    timeout(so_testkit::WAIT_TIMEOUT, sup.shutdown())
        .await
        .unwrap();
}

#[tokio::test]
async fn local_disconnect_self_with_unreachable_members_completes_under_3s() {
    let root = tempfile::Builder::new().tempdir_in("/tmp").unwrap();
    let (a_state, a) = machine(root.path(), "a", 1, "1.0.0").await;
    for name in ["b", "c"] {
        a.mesh
            .members
            .add_member(
                members::Member {
                    name: name.into(),
                    address: Address {
                        endpoint_id: SecretKey::generate().public(),
                        relay_url: None,
                        direct_addrs: vec![SocketAddr::from((Ipv4Addr::LOCALHOST, 1))],
                    },
                    version: "1.0.0".into(),
                    dial: true,
                    accepted_invite: None,
                },
                "a".into(),
            )
            .await
            .unwrap();
    }
    Config::set_in_file(&a_state.state().paths, "mesh.enabled", "true").unwrap();
    a_state.state().mesh.set(a);

    let (tx, _rx) = tokio::sync::mpsc::channel(1);
    let (_closed_tx, closed_rx) = tokio::sync::watch::channel(false);
    let mut operator_conn = ConnCtx::new(crate::dispatch::Notifier::new(tx), closed_rx);
    operator_conn.make_test_operator();

    let result = timeout(
        Duration::from_secs(2),
        local::handle_local(
            a_state.state(),
            &operator_conn,
            METHOD_MESH_DISCONNECT,
            &json!({"name": "a"}),
        ),
    )
    .await
    .expect("self-disconnect with unreachable members must finish well under 3s")
    .unwrap()
    .unwrap();
    assert_eq!(result, json!({"name": "a", "remote_removed": false}));
    assert!(!a_state.state().mesh.is_active());
    assert!(
        !a_state
            .state()
            .paths
            .config_dir
            .join("machines/b.toml")
            .exists()
    );
    assert!(
        !a_state
            .state()
            .paths
            .config_dir
            .join("machines/c.toml")
            .exists()
    );
    assert!(!Config::load(&a_state.state().paths).unwrap().mesh.enabled);
    timeout(so_testkit::WAIT_TIMEOUT, a_state.shutdown())
        .await
        .unwrap();
}

#[tokio::test]
async fn local_disconnect_self_yields_on_shutdown_and_persists_local_state() {
    let root = tempfile::Builder::new().tempdir_in("/tmp").unwrap();
    let (a_state, a) = machine(root.path(), "a", 1, "1.0.0").await;
    let (b_state, b) = machine(root.path(), "b", 1, "1.0.0").await;
    let (c_state, c) = machine(root.path(), "c", 1, "1.0.0").await;

    for peer in [&b, &c] {
        let offer = a.mesh.invite().await.unwrap();
        let peer_state = if peer.mesh.endpoint.id() == b.mesh.endpoint.id() {
            b_state.state()
        } else {
            c_state.state()
        };
        peer.mesh
            .join(peer_state, Ticket::parse(&offer.link).unwrap(), None)
            .await
            .unwrap();
    }

    Config::set_in_file(&a_state.state().paths, "mesh.enabled", "true").unwrap();
    let b_gate = TestGate::new();
    let c_gate = TestGate::new();
    *b.mesh.disconnect_gate.lock().unwrap() = Some(Arc::clone(&b_gate));
    *c.mesh.disconnect_gate.lock().unwrap() = Some(Arc::clone(&c_gate));
    a_state.state().mesh.set(a);

    let (tx, _rx) = tokio::sync::mpsc::channel(1);
    let (_closed_tx, closed_rx) = tokio::sync::watch::channel(false);
    let mut operator_conn = ConnCtx::new(crate::dispatch::Notifier::new(tx), closed_rx);
    operator_conn.make_test_operator();

    let paths = a_state.state().paths.clone();
    let disconnect_task = tokio::spawn({
        let state = Arc::clone(a_state.state());
        async move {
            local::handle_local(
                &state,
                &operator_conn,
                METHOD_MESH_DISCONNECT,
                &json!({"name": "a"}),
            )
            .await
            .unwrap()
        }
    });

    // Both peer disconnect RPCs must be in flight concurrently, after local durability.
    timeout(Duration::from_secs(2), async {
        b_gate.wait_entered().await;
        c_gate.wait_entered().await;
    })
    .await
    .expect("peer disconnect notifications must run concurrently");
    assert!(!paths.config_dir.join("machines/b.toml").exists());
    assert!(!paths.config_dir.join("machines/c.toml").exists());
    assert!(!Config::load(&paths).unwrap().mesh.enabled);

    timeout(Duration::from_secs(2), a_state.shutdown())
        .await
        .expect("shutdown must interrupt disconnect_self peer notifications promptly");
    let res = timeout(Duration::from_secs(2), disconnect_task)
        .await
        .expect("disconnect_self task must finish on shutdown")
        .unwrap()
        .unwrap();
    assert_eq!(res["name"], "a");
    assert_eq!(res["remote_removed"], false);

    b_gate.release();
    c_gate.release();
    b_state.shutdown().await;
    c_state.shutdown().await;
}

async fn assert_fifo_startup_fails_cleanly(root: &Path, fifo_rel: &str) {
    let dir = root.join("cfg");
    let mesh_dir = dir.join("mesh");
    let machines_dir = dir.join("machines");
    fsutil::create_private_dirs(&dir).unwrap();
    fsutil::create_private_dirs(&mesh_dir).unwrap();
    fsutil::create_private_dirs(&machines_dir).unwrap();

    let fifo_path = dir.join(fifo_rel);
    rustix::fs::mknodat(
        rustix::fs::CWD,
        &fifo_path,
        rustix::fs::FileType::Fifo,
        rustix::fs::Mode::from_raw_mode(0o600),
        0,
    )
    .unwrap();

    let paths = so_core::Paths::from_dir(dir);
    let mut config = Config::default();
    config.machine.name = Some("fifo-test".into());
    config.mesh.enabled = true;
    config.mesh.relay = "none".into();
    config.save(&paths).unwrap();
    let sock = root.join("run/so.sock");

    let sup = timeout(
        Duration::from_secs(2),
        Supervisor::start(SupervisorOptions::new(paths, config, sock).with_setup(default_handlers)),
    )
    .await
    .expect("Supervisor::start must not block on Mesh")
    .unwrap();

    let client = status_client(&sup).await;
    let rows: Vec<Value> = timeout(
        Duration::from_secs(2),
        client.call(METHOD_MESH_MACHINES, Value::Null),
    )
    .await
    .expect("FIFO in Mesh startup must fail cleanly rather than hang")
    .unwrap();
    assert!(rows.is_empty());
    assert!(!sup.state().mesh.is_active());

    timeout(Duration::from_secs(2), sup.shutdown())
        .await
        .expect("shutdown must complete cleanly after FIFO startup failure");
}

#[tokio::test]
async fn mesh_startup_rejects_fifo_invites_and_machines_without_blocking() {
    let invites_root = tempfile::Builder::new().tempdir_in("/tmp").unwrap();
    assert_fifo_startup_fails_cleanly(invites_root.path(), "mesh/invites.toml").await;

    let machines_root = tempfile::Builder::new().tempdir_in("/tmp").unwrap();
    assert_fifo_startup_fails_cleanly(machines_root.path(), "machines/peer.toml").await;
}

#[derive(Clone, Default)]
pub(super) struct MeshLog(pub(super) Arc<Mutex<Vec<u8>>>);

impl MeshLog {
    pub(super) fn capture(&self) -> tracing::dispatcher::DefaultGuard {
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

#[test]
fn hmac_sha256_matches_rfc4231_vectors() {
    // RFC 4231 Test Case 1
    let key1 = [0x0bu8; 20];
    let data1 = b"Hi There";
    assert_eq!(
        data_encoding::HEXLOWER.encode(&invite::hmac_sha256(&key1, &[data1])),
        "b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7"
    );
    // RFC 4231 Test Case 2 (Jefe / what do ya want for nothing?)
    assert_eq!(
        data_encoding::HEXLOWER.encode(&invite::hmac_sha256(
            b"Jefe",
            &[b"what do ya want ", b"for nothing?"]
        )),
        "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
    );
}

#[test]
fn discovery_txt_roundtrip_only_encodes_digits() {
    use std::collections::BTreeSet;
    assert!(discovery::parse_digits(&discovery::encode_digits(&BTreeSet::new())).is_empty());
    let digits = BTreeSet::from([0, 3, 7, 9]);
    let encoded = discovery::encode_digits(&digits);
    assert_eq!(encoded, "0,3,7,9");
    assert_eq!(discovery::parse_digits(&encoded), digits);
    assert_eq!(
        discovery::parse_digits("7,99,bad,2"),
        BTreeSet::from([2, 7])
    );
}

#[test]
fn invite_code_uses_2048_bip39_words_and_avoids_digit_collisions() {
    let seal_key = [7u8; 32];
    let dir = tempfile::Builder::new().tempdir_in("/tmp").unwrap();
    let mut invites = invite::Invites::load(dir.path().join("invites.toml"), seal_key).unwrap();
    let wordlist = bip39::Language::English.word_list();
    assert_eq!(wordlist.len(), 2048);

    let mut digits = std::collections::BTreeSet::new();
    for i in 0..10u8 {
        let mut secret = [0u8; 16];
        secret[0] = i;
        let code = invites
            .issue_with_code(invite::digest(&secret), 1600, 1000)
            .unwrap();
        let parts: Vec<&str> = code.split('-').collect();
        assert_eq!(parts.len(), 3);
        let d: u8 = parts[0].parse().unwrap();
        assert!(d <= 9);
        assert!(digits.insert(d), "expected unique digit while < 10 active");
        assert!(wordlist.contains(&parts[1]));
        assert!(wordlist.contains(&parts[2]));
    }
    assert_eq!(digits.len(), 10);
    assert!(
        invites
            .issue_with_code(invite::digest(&[10; 16]), 1600, 1000)
            .is_err(),
        "an additional Invite must not replace a still-active code"
    );
    // Sealed invites file and Debug output must never contain plaintext codes.
    let toml_text = std::fs::read_to_string(dir.path().join("invites.toml")).unwrap();
    assert!(!toml_text.contains("sealed_code = \"7-"));
    let debug = format!("{invites:?}");
    assert!(debug.contains("[REDACTED]"));
}

#[derive(Default)]
struct CapturedTranscript {
    client_to_server: Vec<Vec<u8>>,
    server_to_client: Vec<Vec<u8>>,
}

async fn capture_proxied_invite(proxy: &Endpoint, target: Address) -> CapturedTranscript {
    use tokio::io::{AsyncBufReadExt, BufReader};

    let client = proxy.accept().await.unwrap().await.unwrap();
    let (mut client_send, mut client_recv) = client.accept_bi().await.unwrap();
    let target = EndpointAddr::new(target.endpoint_id)
        .with_addrs(target.direct_addrs.into_iter().map(TransportAddr::Ip));
    let server = proxy.connect(target, INVITE_ALPN).await.unwrap();
    let (mut server_send, server_recv) = server.open_bi().await.unwrap();

    let mut magic = [0; 16];
    client_recv.read_exact(&mut magic).await.unwrap();
    assert_eq!(&magic, invite::CODE_MAGIC);
    server_send.write_all(&magic).await.unwrap();

    let mut transcript = CapturedTranscript::default();
    let mut client_recv = BufReader::new(client_recv);
    let mut server_recv = BufReader::new(server_recv);
    loop {
        let mut line = Vec::new();
        if !matches!(client_recv.read_until(b'\n', &mut line).await, Ok(n) if n > 0) {
            break;
        }
        transcript.client_to_server.push(line);
        if server_send
            .write_all(transcript.client_to_server.last().unwrap())
            .await
            .is_err()
        {
            break;
        }
        let mut line = Vec::new();
        if !matches!(server_recv.read_until(b'\n', &mut line).await, Ok(n) if n > 0) {
            break;
        }
        transcript.server_to_client.push(line);
        if client_send
            .write_all(transcript.server_to_client.last().unwrap())
            .await
            .is_err()
        {
            break;
        }
    }
    transcript
}

#[tokio::test]
async fn code_join_via_injected_lan_exchanges_no_offline_checkable_secrets_or_early_identity() {
    use sha2::{Digest, Sha256};

    let log = MeshLog::default();
    let _capture = log.capture();
    let root = tempfile::Builder::new().tempdir_in("/tmp").unwrap();
    let lan = Arc::new(discovery::MemoryLan::default());
    let (a_state, a) = machine_with_lan(root.path(), "a", 1, "1.0.0", Some(Arc::clone(&lan))).await;
    let (b_state, b) = machine_with_lan(root.path(), "b", 1, "1.0.0", Some(Arc::clone(&lan))).await;

    let offer = a.mesh.invite().await.unwrap();
    let parts: Vec<&str> = offer.code.split('-').collect();
    let digit: u8 = parts[0].parse().unwrap();

    // Check advertised discovery entry contains only the digit nameplate.
    let snap = lan.snapshot();
    assert_eq!(snap.len(), 1);
    assert_eq!(
        snap[&a.mesh.endpoint.id()].digits,
        std::collections::BTreeSet::from([digit])
    );

    drop(snap);

    // Test direct join via MemoryLan first and verify both become members.
    let inviter_name = timeout(
        Duration::from_secs(15),
        b.mesh.join_code(b_state.state(), offer.code.clone(), None),
    )
    .await
    .expect("direct code join timed out")
    .unwrap();
    assert_eq!(inviter_name, "a");
    assert!(a.mesh.members.is_member(b.mesh.endpoint.id()));
    assert!(b.mesh.members.is_member(a.mesh.endpoint.id()));

    // Verify no secret leaked into logs, db, WAL, events, or invites.toml.
    for state in [a_state.state(), b_state.state()] {
        so_testkit::assert_mesh_secrets_private_all(
            &state.paths,
            &log.0.lock().unwrap(),
            Some(&offer.link),
            Some(&offer.code),
            &[],
        );
    }

    // Isolate C's discovery so A's refresh after the rejected proof cannot expose
    // a direct path to A. The proxy's different endpoint ID makes confirmation fail.
    let proxy_lan = Arc::new(discovery::MemoryLan::default());
    let (c_state, c) =
        machine_with_lan(root.path(), "c", 1, "1.0.0", Some(Arc::clone(&proxy_lan))).await;
    let offer2 = a.mesh.invite().await.unwrap();
    let digit2: u8 = offer2.code.split('-').next().unwrap().parse().unwrap();
    let proxy = fake_code_inviter(&proxy_lan, digit2).await;
    *c.mesh.discovery_timeout.write().unwrap() = Duration::from_secs(3);
    let (joined, captured) = timeout(Duration::from_secs(5), async {
        tokio::join!(
            c.mesh.join_code(c_state.state(), offer2.code.clone(), None),
            capture_proxied_invite(&proxy, a.mesh.current_address())
        )
    })
    .await
    .expect("proxied handshake timed out");
    assert_eq!(joined.unwrap_err().message, "code_mismatch");

    {
        assert_eq!(captured.client_to_server.len(), 2);
        assert_eq!(captured.server_to_client.len(), 2);
        let start: Value = serde_json::from_slice(&captured.client_to_server[0]).unwrap();
        assert_eq!(start.as_object().unwrap().len(), 2);
        assert_eq!(start["digit"], json!(digit2));
        let spake_msg: Vec<u8> = serde_json::from_value(start["spake_msg"].clone()).unwrap();
        assert_eq!(spake_msg.len(), 33);
        let confirmation: Value = serde_json::from_slice(&captured.client_to_server[1]).unwrap();
        assert_eq!(confirmation.as_object().unwrap().len(), 1);
        assert!(serde_json::from_value::<[u8; 32]>(confirmation["mac"].clone()).is_ok());
        let mut all_bytes = Vec::new();
        for msg in &captured.client_to_server {
            all_bytes.extend_from_slice(msg);
        }
        for msg in &captured.server_to_client {
            all_bytes.extend_from_slice(msg);
        }
        let text = String::from_utf8_lossy(&all_bytes);
        // The protocol fields are public and can coincide with a generated code word.
        // Check for the full code, its hash, and any machine identity fields.
        assert!(!text.contains(&offer2.code));
        let code_hash = Sha256::digest(offer2.code.as_bytes());
        assert!(!text.contains(&data_encoding::HEXLOWER.encode(&code_hash)));
        assert!(!text.contains(&data_encoding::BASE32_NOPAD.encode(&code_hash)));
        assert!(!text.contains("\"hello\""));
        assert!(!text.contains("\"so_version\""));
        assert!(!text.contains("\"address\""));
    }

    timeout(Duration::from_secs(5), proxy.close())
        .await
        .unwrap();
}

#[tokio::test]
async fn code_join_spake2_produces_fresh_transcripts_and_confirms_before_identity() {
    use sha2::{Digest, Sha256};

    // Directly drive two SPAKE2 sessions with the same code to prove no deterministic
    // code hash/ciphertext appears and fresh ephemeral randomness is used each run.
    let code = "7-cobalt-otter";
    let (id_a, id_b) = (
        spake2::Identity::new(b"joiner"),
        spake2::Identity::new(b"inviter"),
    );
    let (s1_a, m1_a) = spake2::Spake2::<spake2::Ed25519Group>::start_a(
        &spake2::Password::new(code.as_bytes()),
        &id_a,
        &id_b,
    );
    let (s1_b, m1_b) = spake2::Spake2::<spake2::Ed25519Group>::start_b(
        &spake2::Password::new(code.as_bytes()),
        &id_a,
        &id_b,
    );
    let k1_a = s1_a.finish(&m1_b).unwrap();
    let k1_b = s1_b.finish(&m1_a).unwrap();
    assert_eq!(k1_a, k1_b);

    let (s2_a, m2_a) = spake2::Spake2::<spake2::Ed25519Group>::start_a(
        &spake2::Password::new(code.as_bytes()),
        &id_a,
        &id_b,
    );
    let (s2_b, m2_b) = spake2::Spake2::<spake2::Ed25519Group>::start_b(
        &spake2::Password::new(code.as_bytes()),
        &id_a,
        &id_b,
    );
    let k2_a = s2_a.finish(&m2_b).unwrap();
    let _ = s2_b.finish(&m2_a).unwrap();
    assert_ne!(m1_a, m2_a);
    assert_ne!(m1_b, m2_b);
    assert_ne!(k1_a, k2_a);

    let hash = Sha256::digest(code.as_bytes());
    assert_ne!(k1_a.as_slice(), hash.as_slice());
}

#[tokio::test]
async fn code_join_three_strikes_and_early_disconnect_cancel_invite() {
    let root = tempfile::Builder::new().tempdir_in("/tmp").unwrap();
    let lan = Arc::new(discovery::MemoryLan::default());
    let (_a_state, a) =
        machine_with_lan(root.path(), "a", 1, "1.0.0", Some(Arc::clone(&lan))).await;
    let (b_state, b) = machine_with_lan(root.path(), "b", 1, "1.0.0", Some(Arc::clone(&lan))).await;

    let offer = a.mesh.invite().await.unwrap();
    let digit = offer.code.split('-').next().unwrap();
    let wrong = if offer.code.ends_with("zoo") {
        format!("{digit}-abandon-zero")
    } else {
        format!("{digit}-abandon-zoo")
    };
    for _ in 0..3 {
        let err = b
            .mesh
            .join_code(b_state.state(), wrong.clone(), None)
            .await
            .unwrap_err();
        assert_eq!(err.message, "code_mismatch");
    }
    let err = b
        .mesh
        .join_code(b_state.state(), offer.code.clone(), None)
        .await
        .unwrap_err();
    assert_eq!(err.message, "invite_used");
    let link_err = b
        .mesh
        .join(b_state.state(), Ticket::parse(&offer.link).unwrap(), None)
        .await
        .unwrap_err();
    assert_eq!(link_err.message, "invite_used");

    // Also test aborting after CodeChallenge 3 times cannot bypass 3-strike cancellation.
    let offer2 = a.mesh.invite().await.unwrap();
    let digit2: u8 = offer2.code.split('-').next().unwrap().parse().unwrap();
    for _ in 0..3 {
        timeout(so_testkit::WAIT_TIMEOUT, async {
            let conn = b
                .mesh
                .endpoint
                .connect(b.mesh.dial_address(&a.mesh.address().await), INVITE_ALPN)
                .await
                .unwrap();
            let mut wire = peer::Wire::open(&conn).await.unwrap();
            wire.send.write_all(invite::CODE_MAGIC).await.unwrap();
            wire.write(&json!({"digit": digit2, "spake_msg": vec![0x41u8; 33]}))
                .await
                .unwrap();
            // Either CodeChallenge arrives or code_mismatch (invalid point), then drop early.
            let _: Result<Value, _> = wire.result(peer::HANDSHAKE_BYTES).await;
            conn.close(0u32.into(), b"abort early");
        })
        .await
        .expect("inviter did not respond to the aborted handshake");
    }
    let err2 = b
        .mesh
        .join_code(b_state.state(), offer2.code.clone(), None)
        .await
        .unwrap_err();
    assert_eq!(err2.message, "invite_used");
}

#[tokio::test]
async fn code_join_unreachable_and_version_mismatch_and_lost_reply_retry() {
    let root = tempfile::Builder::new().tempdir_in("/tmp").unwrap();
    let lan = Arc::new(discovery::MemoryLan::default());
    let (_a_state, a) =
        machine_with_lan(root.path(), "a", 1, "1.2.3", Some(Arc::clone(&lan))).await;
    let (b_state, b) = machine_with_lan(root.path(), "b", 2, "2.3.4", Some(Arc::clone(&lan))).await;
    let (c_state, c) = machine_with_lan(root.path(), "c", 1, "1.0.0", Some(Arc::clone(&lan))).await;

    *c.mesh.discovery_timeout.write().unwrap() = Duration::from_millis(120);
    let err = c
        .mesh
        .join_code(c_state.state(), "7-cobalt-otter".into(), None)
        .await
        .unwrap_err();
    assert_eq!(err.message, "unreachable");
    *c.mesh.discovery_timeout.write().unwrap() = CODE_DISCOVERY_TIMEOUT;

    // Version mismatch must report both versions and leave Invite usable for C.
    let offer = a.mesh.invite().await.unwrap();
    let err = b
        .mesh
        .join_code(b_state.state(), offer.code.clone(), None)
        .await
        .unwrap_err();
    assert!(err.message.contains("peer_version_mismatch"));
    assert!(err.message.contains("so 1.2.3"));
    assert!(err.message.contains("so 2.3.4"));
    assert!(a.mesh.members.list().is_empty());

    c.mesh
        .join_code(c_state.state(), offer.code.clone(), None)
        .await
        .unwrap();
    assert!(a.mesh.members.is_member(c.mesh.endpoint.id()));
    assert!(c.mesh.members.is_member(a.mesh.endpoint.id()));
}

#[tokio::test]
async fn code_join_successful_exchange_confirms_before_identity_and_has_no_offline_checkable_code()
{
    use sha2::{Digest, Sha256};
    use spake2::{Ed25519Group, Identity as SpakeId, Password, Spake2};
    use tokio::io::{AsyncBufReadExt, BufReader};

    let root = tempfile::Builder::new().tempdir_in("/tmp").unwrap();
    let lan = Arc::new(discovery::MemoryLan::default());
    let (b_state, b) = machine_with_lan(root.path(), "b", 1, "1.0.0", Some(Arc::clone(&lan))).await;

    let inviter = Endpoint::builder(presets::Minimal)
        .relay_mode(RelayMode::Disabled)
        .clear_ip_transports()
        .bind_addr((Ipv4Addr::LOCALHOST, 0))
        .unwrap()
        .alpns(vec![INVITE_ALPN.to_vec(), PEER_ALPN.to_vec()])
        .bind()
        .await
        .unwrap();
    let inviter_id = inviter.id();
    let inviter_addr = Address {
        endpoint_id: inviter_id,
        relay_url: None,
        direct_addrs: inviter.bound_sockets(),
    };
    {
        lan.peers.lock().unwrap().insert(
            inviter_id,
            discovery::DiscoveredPeer {
                address: inviter_addr.clone(),
                digits: std::collections::BTreeSet::from([7]),
            },
        );
    }
    lan.changed.notify_waiters();

    let code = "7-cobalt-otter";
    let b_id = b.mesh.endpoint.id();
    let b_address = b.mesh.current_address();
    let transcript = Arc::new(Mutex::new(CapturedTranscript::default()));
    let transcript_bg = Arc::clone(&transcript);
    let inviter_bg = inviter.clone();
    let (joined, join_done) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        // 1. Accept Invite connection and record all raw bytes exchanged.
        let conn = inviter_bg.accept().await.unwrap().await.unwrap();
        assert_eq!(conn.alpn(), INVITE_ALPN);
        let (mut send, mut recv) = conn.accept_bi().await.unwrap();
        let mut magic = [0u8; 16];
        recv.read_exact(&mut magic).await.unwrap();
        transcript_bg
            .lock()
            .unwrap()
            .client_to_server
            .push(magic.to_vec());
        let mut reader = BufReader::new(recv);

        let mut line1 = Vec::new();
        reader.read_until(b'\n', &mut line1).await.unwrap();
        transcript_bg
            .lock()
            .unwrap()
            .client_to_server
            .push(line1.clone());
        let start: Value = serde_json::from_slice(&line1).unwrap();
        let msg_a: Vec<u8> = serde_json::from_value(start["spake_msg"].clone()).unwrap();

        let mut id_a = b"so-mesh-joiner-v1:".to_vec();
        id_a.extend_from_slice(b_id.as_bytes());
        let mut id_b = b"so-mesh-inviter-v1:".to_vec();
        id_b.extend_from_slice(inviter_id.as_bytes());
        let (spake, msg_b) = Spake2::<Ed25519Group>::start_b(
            &Password::new(code.as_bytes()),
            &SpakeId::new(&id_a),
            &SpakeId::new(&id_b),
        );
        let key = spake.finish(&msg_a).unwrap();

        let mut chal = serde_json::to_vec(&json!({
            "jsonrpc": "2.0", "id": 1,
            "result": { "spake_msg": msg_b }
        }))
        .unwrap();
        chal.push(b'\n');
        transcript_bg
            .lock()
            .unwrap()
            .server_to_client
            .push(chal.clone());
        send.write_all(&chal).await.unwrap();

        let mut line2 = Vec::new();
        reader.read_until(b'\n', &mut line2).await.unwrap();
        transcript_bg
            .lock()
            .unwrap()
            .client_to_server
            .push(line2.clone());
        let confirm: Value = serde_json::from_slice(&line2).unwrap();
        let got_mac: [u8; 32] = serde_json::from_value(confirm["mac"].clone()).unwrap();
        // RFC 5869 extract and first expand block, checked independently of the key schedule.
        let prk = invite::hmac_sha256(&[0; 32], &[&key]);
        let joiner_key = invite::hmac_sha256(&prk, &[b"so-mesh-spake2-confirm-joiner-v2", &[1]]);
        let inviter_key = invite::hmac_sha256(&prk, &[b"so-mesh-spake2-confirm-inviter-v2", &[1]]);
        assert_ne!(joiner_key, inviter_key);
        assert_eq!(got_mac, invite::hmac_sha256(&joiner_key, &[&msg_a, &msg_b]));

        let inviter_mac = invite::hmac_sha256(&inviter_key, &[&msg_a, &msg_b]);
        let mut confirmed = serde_json::to_vec(&json!({
            "jsonrpc": "2.0", "id": 1,
            "result": { "mac": inviter_mac }
        }))
        .unwrap();
        confirmed.push(b'\n');
        transcript_bg
            .lock()
            .unwrap()
            .server_to_client
            .push(confirmed.clone());
        send.write_all(&confirmed).await.unwrap();

        let mut line3 = Vec::new();
        reader.read_until(b'\n', &mut line3).await.unwrap();
        transcript_bg
            .lock()
            .unwrap()
            .client_to_server
            .push(line3.clone());
        let mut id_reply = serde_json::to_vec(&json!({
            "jsonrpc": "2.0", "id": 1,
            "result": {
                "hello": { "proto": 1, "so_version": "1.0.0", "endpoint_id": inviter_id, "name": "inviter" },
                "address": inviter_addr,
            }
        }))
        .unwrap();
        id_reply.push(b'\n');
        transcript_bg
            .lock()
            .unwrap()
            .server_to_client
            .push(id_reply.clone());
        send.write_all(&id_reply).await.unwrap();
        send.finish().unwrap();
        let _ = timeout(Duration::from_secs(1), send.stopped()).await;

        // 2. Accept peer_hello on PEER_ALPN.
        let peer_conn = inviter_bg.accept().await.unwrap().await.unwrap();
        assert_eq!(peer_conn.alpn(), PEER_ALPN);
        let mut peer_wire = peer::Wire::accept(&peer_conn).await.unwrap();
        let req: so_core::proto::Request = peer_wire.read(peer::HANDSHAKE_BYTES).await.unwrap();
        assert_eq!(req.method, "peer_hello");
        let mut history = mesh_log::History::new(inviter_id);
        for (address, name) in [(inviter_addr, "inviter"), (b_address, "b")] {
            history
                .append(
                    inviter_bg.secret_key(),
                    mesh_log::Body::Joined {
                        address,
                        name: name.into(),
                        version: "1.0.0".into(),
                        legacy: false,
                    },
                )
                .unwrap();
        }
        peer_wire
            .reply(
                req.id,
                Ok(json!({ "proto": 1, "so_version": "1.0.0", "endpoint_id": inviter_id, "name": "inviter", "history": history })),
            )
            .await
            .unwrap();
        peer_wire.finish().await;
        // Keep the Peer channel alive while the joiner validates and commits history.
        timeout(so_testkit::WAIT_TIMEOUT, join_done)
            .await
            .unwrap()
            .unwrap();
        peer_conn.close(0u32.into(), b"join completed");
    });

    let joined_name = b
        .mesh
        .join_code(b_state.state(), code.into(), None)
        .await
        .unwrap();
    assert_eq!(joined_name, "inviter");
    joined.send(()).unwrap();
    timeout(Duration::from_secs(2), server)
        .await
        .unwrap()
        .unwrap();

    {
        let cap = transcript.lock().unwrap();
        // Client flights: [0]=CODE_MAGIC, [1]=CodeStart, [2]=CodeConfirm, [3]=Identity.
        assert_eq!(cap.client_to_server.len(), 4);
        assert_eq!(cap.server_to_client.len(), 3);

        // No identity is sent before SPAKE2 confirmation completes.
        for pre_confirm in [&cap.client_to_server[1], &cap.client_to_server[2]] {
            let s = String::from_utf8_lossy(pre_confirm);
            assert!(!s.contains("\"hello\""));
            assert!(!s.contains("\"name\""));
            assert!(!s.contains("\"so_version\""));
            assert!(!s.contains("\"address\""));
        }
        assert!(String::from_utf8_lossy(&cap.client_to_server[3]).contains("\"hello\""));

        // No code, words, or hash of the code appears anywhere in the captured exchange.
        let all: Vec<u8> = cap
            .client_to_server
            .iter()
            .chain(cap.server_to_client.iter())
            .flatten()
            .copied()
            .collect();
        let code_hash = Sha256::digest(code.as_bytes());
        let words_hash = Sha256::digest(b"cobalt-otter");
        for forbidden in [
            code.as_bytes().to_vec(),
            b"cobalt".to_vec(),
            b"otter".to_vec(),
            code_hash.to_vec(),
            data_encoding::HEXLOWER.encode(&code_hash).into_bytes(),
            data_encoding::BASE32_NOPAD.encode(&code_hash).into_bytes(),
            words_hash.to_vec(),
            data_encoding::HEXLOWER.encode(&words_hash).into_bytes(),
        ] {
            assert!(
                !all.windows(forbidden.len()).any(|w| w == forbidden),
                "captured traffic leaked offline-checkable material"
            );
        }
    }
    inviter.close().await;
}

#[tokio::test]
async fn code_join_expired_invite_returns_invite_expired() {
    let root = tempfile::Builder::new().tempdir_in("/tmp").unwrap();
    let lan = Arc::new(discovery::MemoryLan::default());
    let (_a_state, a) =
        machine_with_lan(root.path(), "a", 1, "1.0.0", Some(Arc::clone(&lan))).await;
    let (b_state, b) = machine_with_lan(root.path(), "b", 1, "1.0.0", Some(Arc::clone(&lan))).await;

    a.mesh.members.set_test_time(1_000_000);
    let offer = a.mesh.invite().await.unwrap();
    a.mesh.members.set_test_time(offer.expires);
    let err = b
        .mesh
        .join_code(b_state.state(), offer.code, None)
        .await
        .unwrap_err();
    assert_eq!(err.message, "invite_expired");
}

#[tokio::test]
async fn code_join_skips_dead_discovery_entry_and_handles_two_inviters_with_same_digit() {
    let root = tempfile::Builder::new().tempdir_in("/tmp").unwrap();
    let lan = Arc::new(discovery::MemoryLan::default());
    let (_a_state, a) =
        machine_with_lan(root.path(), "a", 1, "1.0.0", Some(Arc::clone(&lan))).await;
    let (_c_state, c) =
        machine_with_lan(root.path(), "c", 1, "1.0.0", Some(Arc::clone(&lan))).await;
    let (b1_state, b1) =
        machine_with_lan(root.path(), "b1", 1, "1.0.0", Some(Arc::clone(&lan))).await;
    let (b2_state, b2) =
        machine_with_lan(root.path(), "b2", 1, "1.0.0", Some(Arc::clone(&lan))).await;

    let a_offer = a.mesh.invite().await.unwrap();
    let digit: u8 = a_offer.code.split('-').next().unwrap().parse().unwrap();

    // `c` allocates unique unused digits first, so at most 10 invites guarantees a collision.
    let mut c_offer = None;
    for _ in 0..10 {
        let offer = c.mesh.invite().await.unwrap();
        let d: u8 = offer.code.split('-').next().unwrap().parse().unwrap();
        if d == digit {
            c_offer = Some(offer);
            break;
        }
    }
    let c_offer = c_offer.expect("c should advertise every digit within 10 invites");

    // Pick a lexicographically tiny dead EndpointId so it sorts first in BTreeMap.
    let dead_id = (0u8..=255)
        .find_map(|b| {
            let mut bytes = [0u8; 32];
            bytes[2] = b;
            iroh::EndpointId::from_bytes(&bytes).ok()
        })
        .unwrap();
    lan.peers.lock().unwrap().insert(
        dead_id,
        discovery::DiscoveredPeer {
            address: Address {
                endpoint_id: dead_id,
                relay_url: None,
                direct_addrs: vec!["127.0.0.1:9".parse().unwrap()],
            },
            digits: std::collections::BTreeSet::from([digit]),
        },
    );

    *b1.mesh.discovery_timeout.write().unwrap() = Duration::from_secs(4);
    let joined_a = b1
        .mesh
        .join_code(b1_state.state(), a_offer.code, None)
        .await
        .unwrap();
    assert_eq!(joined_a, "a");
    assert!(a.mesh.members.is_member(b1.mesh.endpoint.id()));

    lan.peers.lock().unwrap().remove(&dead_id);
    *b2.mesh.discovery_timeout.write().unwrap() = Duration::from_secs(4);
    let joined_c = b2
        .mesh
        .join_code(b2_state.state(), c_offer.code, None)
        .await
        .unwrap();
    assert_eq!(joined_c, "c");
    assert!(c.mesh.members.is_member(b2.mesh.endpoint.id()));
}

async fn fake_code_inviter(lan: &discovery::MemoryLan, digit: u8) -> Endpoint {
    let endpoint = Endpoint::builder(presets::Minimal)
        .relay_mode(RelayMode::Disabled)
        .clear_ip_transports()
        .bind_addr((Ipv4Addr::LOCALHOST, 0))
        .unwrap()
        .alpns(vec![INVITE_ALPN.to_vec()])
        .bind()
        .await
        .unwrap();
    lan.peers.lock().unwrap().insert(
        endpoint.id(),
        discovery::DiscoveredPeer {
            address: Address {
                endpoint_id: endpoint.id(),
                relay_url: None,
                direct_addrs: endpoint.bound_sockets(),
            },
            digits: [digit].into(),
        },
    );
    lan.changed.notify_waiters();
    endpoint
}

async fn read_code_start(endpoint: &Endpoint) -> (Connection, peer::Wire) {
    let conn = endpoint.accept().await.unwrap().await.unwrap();
    let mut wire = peer::Wire::accept(&conn).await.unwrap();
    let mut magic = [0u8; 16];
    wire.recv.read_exact(&mut magic).await.unwrap();
    assert_eq!(&magic, invite::CODE_MAGIC);
    let _: Value = wire.read(peer::HANDSHAKE_BYTES).await.unwrap();
    (conn, wire)
}

#[tokio::test]
async fn code_join_keeps_discovering_after_silent_or_rejecting_advertiser() {
    for reject in [false, true] {
        timeout(Duration::from_secs(15), async {
            let root = tempfile::Builder::new().tempdir_in("/tmp").unwrap();
            let lan = Arc::new(discovery::MemoryLan::default());
            let (_a_state, a) = machine_with_lan(root.path(), "a", 1, "1", Some(lan.clone())).await;
            let (b_state, b) = machine_with_lan(root.path(), "b", 1, "1", Some(lan.clone())).await;
            let offer = a.mesh.invite().await.unwrap();
            let digit = offer.code.as_bytes()[0] - b'0';
            let advert = lan
                .peers
                .lock()
                .unwrap()
                .remove(&a.mesh.endpoint.id())
                .unwrap();
            let fake = fake_code_inviter(&lan, digit).await;
            let fake_task = async {
                let (conn, mut wire) = read_code_start(&fake).await;
                // Advertise A once B has committed to the first candidate.
                lan.peers
                    .lock()
                    .unwrap()
                    .insert(advert.address.endpoint_id, advert);
                lan.changed.notify_waiters();
                if reject {
                    wire.reply(json!(1), Err(invite::used())).await.unwrap();
                    wire.finish().await;
                }
                conn.closed().await;
            };
            let (joined, ()) = tokio::join!(
                b.mesh.join_code(b_state.state(), offer.code, None),
                fake_task
            );
            assert_eq!(joined.unwrap(), "a");
        })
        .await
        .expect("code join exceeded 15 seconds");
    }
}

#[tokio::test]
async fn code_join_caps_confirmations_across_advertisers() {
    timeout(Duration::from_secs(15), async {
        use spake2::{Ed25519Group, Identity, Password, Spake2};
        use std::sync::atomic::{AtomicUsize, Ordering};

        let root = tempfile::Builder::new().tempdir_in("/tmp").unwrap();
        let lan = Arc::new(discovery::MemoryLan::default());
        let (state, joiner) = machine_with_lan(root.path(), "b", 1, "1", Some(lan.clone())).await;
        let confirms = Arc::new(AtomicUsize::new(0));
        let mut fakes = JoinSet::new();
        for _ in 0..5 {
            let fake = fake_code_inviter(&lan, 7).await;
            let confirms = confirms.clone();
            fakes.spawn(async move {
                let (_conn, mut wire) = read_code_start(&fake).await;
                let (_, challenge) = Spake2::<Ed25519Group>::start_b(
                    &Password::new(b"7-abandon-zoo"),
                    &Identity::new(b"joiner"),
                    &Identity::new(b"inviter"),
                );
                wire.reply(json!(1), Ok(json!({"spake_msg": challenge})))
                    .await
                    .unwrap();
                let confirm: Value = wire.read(peer::HANDSHAKE_BYTES).await.unwrap();
                assert!(confirm.get("mac").is_some());
                confirms.fetch_add(1, Ordering::Relaxed);
                wire.reply(json!(1), Err(invite::code_mismatch()))
                    .await
                    .unwrap();
                wire.finish().await;
            });
        }
        let err = joiner
            .mesh
            .join_code(state.state(), "7-cobalt-otter".into(), None)
            .await
            .unwrap_err();
        assert_eq!(err.message, "code_mismatch");
        assert_eq!(confirms.load(Ordering::Relaxed), 3);
    })
    .await
    .expect("code join exceeded 15 seconds");
}

#[tokio::test]
async fn code_cancellation_removes_link_claim_and_frees_name_after_restart() {
    timeout(Duration::from_secs(15), async {
        let root = tempfile::Builder::new().tempdir_in("/tmp").unwrap();
        let lan = Arc::new(discovery::MemoryLan::default());
        let (a_state, a) = machine_with_lan(root.path(), "a", 1, "1", Some(lan.clone())).await;
        let (b_state, b) = machine_with_lan(root.path(), "b", 1, "1", Some(lan)).await;
        let offer = a.mesh.invite().await.unwrap();
        let (_conn, mut wire) = send_invite_claim(&a.mesh, &b.mesh, &offer.link).await;
        let _: Value = wire.result(peer::HANDSHAKE_BYTES).await.unwrap();
        let b_id = b.mesh.endpoint.id();
        assert!(a.mesh.members.is_pending(b_id));
        let file = a_state.state().paths.config_dir.join("mesh/invites.toml");
        let secret = serde_json::from_value(decode_ticket(&offer.link)["secret"].clone()).unwrap();
        let digest = invite::digest(&secret);
        let before: toml::Table = toml::from_str(&std::fs::read_to_string(&file).unwrap()).unwrap();
        let old_pending = before[&digest]["pending"].clone();

        let digit = offer.code.split('-').next().unwrap();
        let wrong = if offer.code.ends_with("zoo") {
            format!("{digit}-abandon-zero")
        } else {
            format!("{digit}-abandon-zoo")
        };
        *b.mesh.discovery_timeout.write().unwrap() = Duration::from_secs(2);
        for strike in 1..=3 {
            let err = b
                .mesh
                .join_code(b_state.state(), wrong.clone(), None)
                .await
                .unwrap_err();
            assert_eq!(err.message, "code_mismatch");
            assert_eq!(a.mesh.members.is_pending(b_id), strike < 3);
        }
        drop(a);
        a_state.shutdown().await;

        let mut cancelled: toml::Table =
            toml::from_str(&std::fs::read_to_string(&file).unwrap()).unwrap();
        let record = cancelled.get_mut(&digest).unwrap().as_table_mut().unwrap();
        assert_eq!(record["cancelled"].as_bool(), Some(true));
        assert!(!record.contains_key("pending"));

        let (state, a) = machine(root.path(), "a", 1, "1").await;
        assert!(!a.mesh.members.has_pending());
        let (_conn, mut wire) = send_invite_claim(&a.mesh, &b.mesh, &offer.link).await;
        let err = wire
            .result::<Value>(peer::HANDSHAKE_BYTES)
            .await
            .unwrap_err();
        assert_eq!(err.message, "invite_used");
        drop(a);
        state.shutdown().await;

        // Reproduce a cancelled pending record written by the previous implementation.
        record.insert("pending".into(), old_pending);
        std::fs::write(&file, toml::to_string(&cancelled).unwrap()).unwrap();
        let (_state, a) = machine(root.path(), "a", 1, "1").await;
        assert!(!a.mesh.members.is_pending(b_id));
        let repaired: toml::Table =
            toml::from_str(&std::fs::read_to_string(&file).unwrap()).unwrap();
        assert!(repaired[&digest].get("pending").is_none());
        let (c_state, c) = machine(root.path(), "c", 1, "1").await;
        let offer = a.mesh.invite().await.unwrap();
        c.mesh
            .join(
                c_state.state(),
                Ticket::parse(&offer.link).unwrap(),
                Some("b".into()),
            )
            .await
            .unwrap();
        assert_eq!(
            a.mesh
                .members
                .member_named("b")
                .unwrap()
                .address
                .endpoint_id,
            c.mesh.endpoint.id()
        );
    })
    .await
    .expect("claim and restart timed out");
}

#[tokio::test]
async fn failed_cancellation_write_fences_pending_peer_hello() {
    timeout(Duration::from_secs(15), async {
        use spake2::{Ed25519Group, Identity, Password, Spake2};

        let root = tempfile::Builder::new().tempdir_in("/tmp").unwrap();
        let (a_state, a) = machine(root.path(), "a", 1, "1").await;
        let (_b_state, b) = machine(root.path(), "b", 1, "1").await;
        let offer = a.mesh.invite().await.unwrap();
        let (_conn, mut wire) = send_invite_claim(&a.mesh, &b.mesh, &offer.link).await;
        let _: Value = wire.result(peer::HANDSHAKE_BYTES).await.unwrap();
        let b_id = b.mesh.endpoint.id();
        assert!(a.mesh.members.is_pending(b_id));

        let file = a_state.state().paths.config_dir.join("mesh/invites.toml");
        let backup = file.with_extension("saved");
        let address = a.mesh.current_address();
        let digit = offer.code.as_bytes()[0] - b'0';
        let mut last_error = None;
        for strike in 1..=3 {
            let conn = b
                .mesh
                .endpoint
                .connect(b.mesh.dial_address(&address), INVITE_ALPN)
                .await
                .unwrap();
            let mut wire = peer::Wire::open(&conn).await.unwrap();
            let (_, start) = Spake2::<Ed25519Group>::start_a(
                &Password::new(offer.code.as_bytes()),
                &Identity::new(b"joiner"),
                &Identity::new(b"inviter"),
            );
            wire.send.write_all(invite::CODE_MAGIC).await.unwrap();
            wire.write(&json!({"digit": digit, "spake_msg": start}))
                .await
                .unwrap();
            let _: Value = wire.result(peer::HANDSHAKE_BYTES).await.unwrap();
            if strike == 3 {
                // Reservation is durable. Fail just the cancellation's atomic rename.
                std::fs::rename(&file, &backup).unwrap();
                std::fs::create_dir(&file).unwrap();
            }
            wire.write(&json!({"mac": ([0u8; 32])})).await.unwrap();
            let err = wire
                .result::<Value>(peer::HANDSHAKE_BYTES)
                .await
                .unwrap_err();
            if strike < 3 {
                assert_eq!(err.message, "code_mismatch");
            }
            last_error = Some(err);
        }

        // Restore writable storage so only the cancellation fence can stop promotion.
        std::fs::remove_dir(&file).unwrap();
        std::fs::rename(&backup, &file).unwrap();
        let peer_address = a.mesh.current_address();
        b.mesh
            .members
            .add_member(
                members::Member {
                    name: "a".into(),
                    address: peer_address.clone(),
                    version: "1".into(),
                    dial: false,
                    accepted_invite: None,
                },
                "b".into(),
            )
            .await
            .unwrap();
        // Either the connection is refused outright or `peer_hello` fails; neither may succeed.
        let promoted = match b
            .mesh
            .endpoint
            .connect(b.mesh.dial_address(&peer_address), PEER_ALPN)
            .await
        {
            Ok(conn) => peer::call::<Value>(
                &conn,
                "peer_hello",
                json!(b.mesh.hello()),
                peer::HANDSHAKE_BYTES,
            )
            .await
            .is_ok(),
            Err(_) => false,
        };
        assert!(
            !promoted,
            "peer_hello promoted despite the failed cancellation"
        );
        assert!(!a.mesh.members.is_member(b_id));
        assert!(
            !a_state
                .state()
                .paths
                .config_dir
                .join("machines/b.toml")
                .exists()
        );

        let (_conn, mut wire) = send_invite_claim(&a.mesh, &b.mesh, &offer.link).await;
        let err = wire
            .result::<Value>(peer::HANDSHAKE_BYTES)
            .await
            .unwrap_err();
        assert_eq!(err.message, "invite_used");
        // Reload recovers the cancellation from the persisted third strike.
        drop(a);
        a_state.shutdown().await;
        let (_state, a) = machine(root.path(), "a", 1, "1").await;
        assert!(!a.mesh.members.has_pending());
        assert!(!a.mesh.members.is_member(b_id));
        // A fresh claimant avoids B's connection state toward the previous incarnation.
        let (_c_state, c) = machine(root.path(), "c", 1, "1").await;
        let (_conn, mut wire) = send_invite_claim(&a.mesh, &c.mesh, &offer.link).await;
        let err2 = wire
            .result::<Value>(peer::HANDSHAKE_BYTES)
            .await
            .unwrap_err();
        assert_eq!(err2.message, "invite_used");
        let err = last_error.unwrap();
        assert_eq!(
            (err.code, err.message.as_str()),
            (-32105, "invite_storage_failure")
        );
    })
    .await
    .expect("cancellation failure test timed out");
}

/// Completes SPAKE2 as the inviter (the code is `7-cobalt-otter`) and reads the joiner's
/// confirmation MAC. Returns the connection, the wire and the inviter confirmation MAC the
/// joiner expects.
async fn code_inviter_until_confirmation(fake: &Endpoint) -> (Connection, peer::Wire, [u8; 32]) {
    use spake2::{Ed25519Group, Identity, Password, Spake2};

    let conn = fake.accept().await.unwrap().await.unwrap();
    let mut wire = peer::Wire::accept(&conn).await.unwrap();
    let mut magic = [0u8; 16];
    wire.recv.read_exact(&mut magic).await.unwrap();
    assert_eq!(&magic, invite::CODE_MAGIC);
    let start: Value = wire.read(peer::HANDSHAKE_BYTES).await.unwrap();
    let joiner = [
        b"so-mesh-joiner-v1:".as_slice(),
        conn.remote_id().as_bytes(),
    ]
    .concat();
    let inviter = [b"so-mesh-inviter-v1:".as_slice(), fake.id().as_bytes()].concat();
    let (spake, challenge) = Spake2::<Ed25519Group>::start_b(
        &Password::new(b"7-cobalt-otter"),
        &Identity::new(&joiner),
        &Identity::new(&inviter),
    );
    let start: Vec<u8> = serde_json::from_value(start["spake_msg"].clone()).unwrap();
    let key = spake.finish(&start).unwrap();
    wire.reply(json!(1), Ok(json!({"spake_msg": challenge})))
        .await
        .unwrap();
    let _: Value = wire.read(peer::HANDSHAKE_BYTES).await.unwrap();
    let prk = invite::hmac_sha256(&[0; 32], &[&key]);
    let inviter_key = invite::hmac_sha256(&prk, &[b"so-mesh-spake2-confirm-inviter-v2", &[1]]);
    let mac = invite::hmac_sha256(&inviter_key, &[&start, &challenge]);
    (conn, wire, mac)
}

#[tokio::test]
async fn code_join_sends_no_identity_to_an_inviter_with_an_invalid_mac_and_reports_failure() {
    timeout(Duration::from_secs(15), async {
        let root = tempfile::Builder::new().tempdir_in("/tmp").unwrap();
        let lan = Arc::new(discovery::MemoryLan::default());
        let (state, joiner) = machine_with_lan(root.path(), "b", 1, "1", Some(lan.clone())).await;
        let fake = fake_code_inviter(&lan, 7).await;
        let fake_task = async {
            let (conn, mut wire, mut mac) = code_inviter_until_confirmation(&fake).await;
            mac[0] ^= 1;
            wire.reply(json!(1), Ok(json!({"mac": mac}))).await.unwrap();
            // The joiner must abandon the endpoint without sending its identity.
            let next = timeout(
                Duration::from_secs(5),
                wire.read::<Value>(peer::HANDSHAKE_BYTES),
            )
            .await
            .expect("joiner kept the unauthenticated inviter open");
            assert!(next.is_err(), "joiner sent identity: {next:?}");
            conn.closed().await;
        };
        let (joined, ()) = tokio::join!(
            joiner
                .mesh
                .join_code(state.state(), "7-cobalt-otter".into(), None),
            fake_task
        );
        let err = joined.unwrap_err();
        assert_eq!(err.code, -32104, "{err:?}");
    })
    .await
    .expect("invalid inviter MAC test timed out");
}

#[tokio::test]
async fn code_candidate_deadline_covers_a_stall_between_challenge_and_confirmation() {
    timeout(Duration::from_secs(15), async {
        let root = tempfile::Builder::new().tempdir_in("/tmp").unwrap();
        let lan = Arc::new(discovery::MemoryLan::default());
        let (state, joiner) = machine_with_lan(root.path(), "b", 1, "1", Some(lan.clone())).await;
        let fake = fake_code_inviter(&lan, 7).await;
        let started = Instant::now();
        let fake_task = async {
            let (conn, _wire, _mac) = code_inviter_until_confirmation(&fake).await;
            // Send the challenge and read the joiner's MAC, then never answer.
            let closed = timeout(Duration::from_secs(5), conn.closed()).await;
            assert!(closed.is_ok(), "joiner never abandoned the stalled inviter");
            started.elapsed()
        };
        let (joined, abandoned_after) = tokio::join!(
            joiner
                .mesh
                .join_code(state.state(), "7-cobalt-otter".into(), None),
            fake_task
        );
        assert_eq!(joined.unwrap_err().message, "unreachable");
        // Two-second candidate deadline from dialing, plus scheduling slack.
        assert!(
            abandoned_after >= Duration::from_millis(1500),
            "{abandoned_after:?}"
        );
        assert!(
            abandoned_after <= Duration::from_secs(4),
            "{abandoned_after:?}"
        );
    })
    .await
    .expect("stalled confirmation test timed out");
}

#[tokio::test]
async fn mesh_account_patch_refuses_enabling_a_second_agy_on_macos() {
    use so_accounts::HostEnv;
    use so_core::{AccountFile, Harness, Paths, Platform, proto::MeshAccountMutation};

    timeout(so_testkit::WAIT_TIMEOUT, async {
        // Use a short temporary directory to stay within the Unix socket path limit.
        let root = tempfile::Builder::new().tempdir_in("/tmp").unwrap();
        let dir = root.path().join("a");
        fsutil::create_private_dirs(&dir).unwrap();
        let paths = Paths::from_dir(dir.clone());
        let host = HostEnv {
            home: dir.join("home"),
            path_var: None,
            platform: Platform::MacOs,
        };
        fsutil::create_private_dirs(&host.home).unwrap();
        let mut config = Config::default();
        config.machine.name = Some("a".into());
        config.mesh.relay = "none".into();
        config.save(&paths).unwrap();
        for (name, enabled) in [("agy-first", true), ("agy-second", false)] {
            let mut account =
                AccountFile::new(name, Harness::Agy, &format!("~/.{name}"), "agy").unwrap();
            account.enabled = enabled;
            account.save(&paths).unwrap();
        }

        let supervisor = Supervisor::start(
            SupervisorOptions::new(paths.clone(), config.clone(), dir.join("so.sock"))
                .with_host(host)
                .with_setup(default_handlers),
        )
        .await
        .unwrap();
        let state = supervisor.state();
        let active = ActiveMesh::start_with(state, &config, true, PROTO, SO_VERSION)
            .await
            .unwrap();
        state.mesh.set(active);
        let result = crate::services::accounts::edit(
            state,
            MeshAccountMutation::Patch {
                name: "agy-second".into(),
                enabled: Some(true),
                cap: None,
                priority: None,
                pools: None,
            },
        )
        .await;
        let error = result.unwrap_err();
        assert!(error.message.contains("a second agy account"), "{error:?}");
        assert!(
            !AccountFile::load(&paths.account_file("agy-second"))
                .unwrap()
                .enabled
        );
    })
    .await
    .unwrap();
}
