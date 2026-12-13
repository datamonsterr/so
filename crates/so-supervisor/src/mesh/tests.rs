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
    // A is holding the lifecycle permit while waiting on B's peer_disconnect reply.
    // Queue both a direct Peer-context lifecycle call and a live Peer RPC behind it.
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
        peer_waiters.wait_for(|count| *count >= 2),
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
    assert!(member_file.is_file());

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
async fn accept_hello_refuses_promotion_when_local_name_collides_with_pending() {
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
    let err = b
        .mesh
        .dial_peer_as(&a.mesh.address().await, &b.mesh.hello(), &secret)
        .await
        .unwrap_err();
    assert_eq!(err.message, "Machine name is already in use");
    assert!(!a.mesh.members.is_member(b.mesh.endpoint.id()));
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
