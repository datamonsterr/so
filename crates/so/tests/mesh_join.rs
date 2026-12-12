#![cfg(target_os = "linux")]
#![allow(clippy::unwrap_used)]

use std::os::unix::fs::PermissionsExt;
use std::process::Stdio;
use std::time::{Duration, Instant};

use data_encoding::BASE32_NOPAD;
use serde_json::Value;
use so_core::Config;
use so_testkit::{MeshHarness, MeshMachine, assert_mesh_secrets_private, mesh_bin};

fn cli(machine: &MeshMachine, args: &[&str]) -> Value {
    let output = machine.command().args(args).output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}

fn rows(machine: &MeshMachine) -> Vec<Value> {
    cli(machine, &["machines", "--json"])
        .as_array()
        .unwrap()
        .clone()
}

fn ticket(link: &str) -> Value {
    let encoded = link.strip_prefix("so://join/").unwrap();
    serde_json::from_slice(&BASE32_NOPAD.decode(encoded.as_bytes()).unwrap()).unwrap()
}

fn rejected(machine: &MeshMachine, link: &str, reason: &str) {
    let output = machine.command().args(["join", link]).output().unwrap();
    assert_eq!(output.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains(reason), "join should report {reason}");
    assert!(!stderr.contains(link));
}

#[test]
fn link_join_is_single_use_and_disconnect_removes_both_memberships() {
    let mut harness = MeshHarness::new(&mesh_bin(), &["a", "b-old"]).unwrap();
    for machine in &mut harness.machines {
        machine.start().unwrap();
    }
    let [a, b] = harness.machines.as_slice() else {
        unreachable!()
    };
    let invite = cli(a, &["invite", "--json"]);
    let link = invite["link"].as_str().unwrap();
    let code = invite["code"]
        .as_str()
        .unwrap()
        .split('-')
        .collect::<Vec<_>>();
    assert_eq!(code.len(), 3);
    assert!(matches!(code[0].as_bytes(), [b'0'..=b'9']));
    let original_ticket = ticket(link);
    let now = chrono::Utc::now().timestamp();
    assert!((now + 590..=now + 600).contains(&original_ticket["expires"].as_i64().unwrap()));
    assert_eq!(original_ticket["secret"].as_array().unwrap().len(), 16);
    assert!(original_ticket["relay_url"].is_null());
    assert!(
        original_ticket["direct_addrs"]
            .as_array()
            .unwrap()
            .iter()
            .all(|addr| {
                addr.as_str()
                    .unwrap()
                    .parse::<std::net::SocketAddr>()
                    .unwrap()
                    .ip()
                    .is_loopback()
            })
    );
    assert!(Config::load(&a.paths()).unwrap().mesh.enabled);

    assert!(!Config::load(&b.paths()).unwrap().mesh.enabled);

    let gate = a.peer_gate();
    std::fs::write(&gate, []).unwrap();
    let mut join = b
        .command()
        .args(["join", link, "--name", "b", "--json"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let ready = gate.with_extension("ready");
    let deadline = Instant::now() + Duration::from_secs(8);
    while !ready.exists() {
        assert!(
            join.try_wait().unwrap().is_none(),
            "join exited before reverse Peer hello"
        );
        assert!(
            Instant::now() < deadline,
            "inviter did not reach the Peer dial gate"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        join.try_wait().unwrap().is_none(),
        "join exited with reverse Peer hello paused"
    );
    assert_eq!(rows(a).len(), 1);
    assert!(rows(b).is_empty());
    std::fs::remove_file(gate).unwrap();
    assert!(join.wait_with_output().unwrap().status.success());
    assert!(Config::load(&b.paths()).unwrap().mesh.enabled);
    for (machine, self_name) in [(a, "a"), (b, "b")] {
        let members = rows(machine);
        assert_eq!(
            members
                .iter()
                .map(|row| row["name"].as_str().unwrap())
                .collect::<Vec<_>>(),
            ["a", "b"]
        );
        for member in members {
            let name = member["name"].as_str().unwrap();
            assert_eq!(member["self"], name == self_name);
            assert_eq!(member["status"], "direct");
        }
    }
    rejected(b, link, "invite_used");
    let disconnected = cli(a, &["disconnect", "b", "--yes", "--json"]);
    assert_eq!(disconnected["remote_removed"], true);
    assert_eq!(rows(a).len(), 1);
    assert_eq!(rows(b).len(), 1);
    rejected(b, link, "invite_used");

    for machine in [a, b] {
        let log = std::fs::read(machine.log_path()).unwrap();
        assert_mesh_secrets_private(&machine.paths(), &log, link);
    }
}

#[test]
fn link_mesh_identity_survives_restart_with_private_permissions() {
    let mut harness = MeshHarness::new(&mesh_bin(), &["a", "b"]).unwrap();
    let machine = &mut harness.machines[0];
    Config::set_in_file(&machine.paths(), "mesh.enabled", "true").unwrap();
    machine.start().unwrap();
    let dir = machine.paths().config_dir.join("mesh");
    let key = dir.join("secret.key");
    assert_eq!(dir.metadata().unwrap().permissions().mode() & 0o777, 0o700);
    assert_eq!(key.metadata().unwrap().permissions().mode() & 0o777, 0o600);
    let before = rows(machine);
    assert_eq!(before.len(), 1);
    assert_eq!(before[0]["self"], true);
    machine.start().unwrap();
    assert_eq!(before[0]["endpoint_id"], rows(machine)[0]["endpoint_id"]);
}

#[test]
fn link_membership_and_invite_use_survive_inviter_restart() {
    let mut harness = MeshHarness::new(&mesh_bin(), &["a", "b", "c"]).unwrap();
    let [a, b, c] = harness.machines.as_mut_slice() else {
        unreachable!()
    };
    a.start().unwrap();
    b.start().unwrap();
    let invite = cli(a, &["invite", "--json"]);
    let link = invite["link"].as_str().unwrap();
    cli(b, &["join", link, "--json"]);

    a.start().unwrap();
    c.start().unwrap();
    // Route the replay from a fresh endpoint to A's new loopback port.
    let current = cli(a, &["invite", "--json"]);
    let mut used = ticket(link);
    used["direct_addrs"] = ticket(current["link"].as_str().unwrap())["direct_addrs"].clone();
    let replay = format!(
        "so://join/{}",
        BASE32_NOPAD.encode(&serde_json::to_vec(&used).unwrap())
    );
    rejected(c, &replay, "invite_used");

    // The freshly dialed Peer channel must be usable while B's old channel may look alive.
    let disconnected = cli(a, &["disconnect", "b", "--yes", "--json"]);
    assert_eq!(disconnected["remote_removed"], true);
    assert_eq!(rows(b).len(), 1);
}

#[tokio::test]
async fn link_join_cli_never_prints_a_secret_echoed_by_an_inviter() {
    use iroh::{Endpoint, RelayMode, endpoint::presets};
    use serde_json::json;
    use tokio::io::{AsyncBufReadExt, BufReader};

    let mut harness = MeshHarness::new(&mesh_bin(), &["a", "b"]).unwrap();
    let b = &mut harness.machines[1];
    b.start().unwrap();
    let inviter = Endpoint::builder(presets::Minimal)
        .relay_mode(RelayMode::Disabled)
        .clear_ip_transports()
        .bind_addr("127.0.0.1:0")
        .unwrap()
        .alpns(vec![b"so/invite/1".to_vec()])
        .bind()
        .await
        .unwrap();
    let secret = [42u8; 16];
    let bytes = serde_json::to_vec(&json!({
        "endpoint_id": inviter.id(),
        "relay_url": null,
        "direct_addrs": inviter.bound_sockets(),
        "secret": secret,
        "expires": chrono::Utc::now().timestamp() + 60,
    }))
    .unwrap();
    let link = format!("so://join/{}", BASE32_NOPAD.encode(&bytes));

    let respond = tokio::spawn(async move {
        let incoming = inviter.accept().await.unwrap();
        let conn = incoming.await.unwrap();
        let (mut send, mut recv) = conn.accept_bi().await.unwrap();
        let mut proof = [0; 16];
        recv.read_exact(&mut proof).await.unwrap();
        assert!(proof == secret);
        let mut identity = Vec::new();
        BufReader::new(recv)
            .read_until(b'\n', &mut identity)
            .await
            .unwrap();
        let mut reply = serde_json::to_vec(&json!({
            "jsonrpc": "2.0", "id": 1,
            "error": { "code": -32101, "message": BASE32_NOPAD.encode(&proof), "data": proof },
        }))
        .unwrap();
        reply.push(b'\n');
        send.write_all(&reply).await.unwrap();
        send.finish().unwrap();
        let _ = tokio::time::timeout(Duration::from_secs(1), send.stopped()).await;
    });
    let mut command = tokio::process::Command::from(b.command());
    command.kill_on_drop(true);
    let output = tokio::time::timeout(
        Duration::from_secs(20),
        command.args(["join", &link]).output(),
    )
    .await
    .unwrap()
    .unwrap();
    tokio::time::timeout(Duration::from_secs(2), respond)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&output.stderr).contains("invite_used"));
    assert_mesh_secrets_private(&b.paths(), &output.stderr, &link);
    assert_mesh_secrets_private(&b.paths(), &output.stdout, &link);
    let log = std::fs::read(b.log_path()).unwrap();
    assert_mesh_secrets_private(&b.paths(), &log, &link);
}

#[test]
fn link_join_rejects_genuinely_expired_invite_and_keeps_secrets_private() {
    let mut harness = MeshHarness::new(&mesh_bin(), &["a", "b"]).unwrap();
    let [a, b] = harness.machines.as_mut_slice() else {
        unreachable!()
    };
    let issued_at = 1_700_000_000i64;
    std::fs::write(a.clock_file(), issued_at.to_string()).unwrap();
    a.start().unwrap();
    b.start().unwrap();

    let invite = cli(a, &["invite", "--json"]);
    let link = invite["link"].as_str().unwrap();
    assert_eq!(invite["expires"].as_i64().unwrap(), issued_at + 600);

    std::fs::write(a.clock_file(), (issued_at + 600).to_string()).unwrap();
    let output = b.command().args(["join", link]).output().unwrap();
    assert_eq!(output.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("invite_expired"),
        "join should report invite_expired, got: {stderr}"
    );
    assert_eq!(rows(a).len(), 1);
    assert!(rows(b).is_empty());

    assert_mesh_secrets_private(&b.paths(), &output.stderr, link);
    assert_mesh_secrets_private(&b.paths(), &output.stdout, link);
    for machine in [a, b] {
        let log = std::fs::read(machine.log_path()).unwrap();
        assert_mesh_secrets_private(&machine.paths(), &log, link);
    }
}

#[cfg(not(feature = "test-support"))]
#[test]
fn default_so_binary_ignores_mesh_test_env_vars() {
    let default_so = assert_cmd::cargo::cargo_bin("so");
    let binary = std::fs::read(&default_so).unwrap();
    for needle in [
        b"MESH_LOOPBACK".as_slice(),
        b"MESH_TEST_CLOCK",
        b"MESH_TEST_PEER_GATE",
    ] {
        assert!(
            !binary.windows(needle.len()).any(|window| window == needle),
            "non-test-support so binary must not embed {}",
            String::from_utf8_lossy(needle)
        );
    }

    let now_before = chrono::Utc::now().timestamp();
    let mut harness = MeshHarness::new(&default_so, &["a"]).unwrap();
    let a = &mut harness.machines[0];
    std::fs::write(a.clock_file(), "1700000000").unwrap();
    std::fs::write(a.peer_gate(), []).unwrap();
    a.start().unwrap();

    let invite = cli(a, &["invite", "--json"]);
    let expires = invite["expires"].as_i64().unwrap();
    assert!(
        expires >= now_before + 590,
        "default so binary must ignore SO_MESH_TEST_CLOCK (got expires={expires}, now_before={now_before})"
    );
    assert!(!a.peer_gate().with_extension("ready").exists());
}
