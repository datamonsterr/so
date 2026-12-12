use so_core::proto::{METHOD_LIST_RUNS, METHOD_STATUS};

use super::*;
use crate::{Supervisor, SupervisorHandle, SupervisorOptions, default_handlers};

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
