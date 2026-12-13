#![cfg(target_os = "linux")]
#![allow(clippy::unwrap_used)]

use std::os::unix::fs::PermissionsExt;
use std::process::Stdio;
use std::time::{Duration, Instant};

use data_encoding::BASE32_NOPAD;
use serde_json::{Value, json};
use so_core::{Config, RunState};
use so_testkit::{
    MeshHarness, MeshMachine, assert_mesh_secrets_private, assert_mesh_secrets_private_all,
    insert_mesh_run, mesh_bin, poll_until,
};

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

fn rejected(machine: &MeshMachine, target: &str, reason: &str) {
    let output = machine.command().args(["join", target]).output().unwrap();
    assert_eq!(output.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains(reason),
        "join should report {reason}, got: {stderr}"
    );
    assert!(!stderr.contains(target));
}

fn wrong_code_same_digit(code: &str) -> String {
    let mut parts = code.split('-');
    let digit = parts.next().unwrap();
    let first = parts.next().unwrap();
    let second = parts.next().unwrap();
    let alt_first = if first == "abandon" {
        "ability"
    } else {
        "abandon"
    };
    let alt_second = if second == "zoo" { "zero" } else { "zoo" };
    format!("{digit}-{alt_first}-{alt_second}")
}

fn other_digit(code: &str) -> u8 {
    let digit: u8 = code.split('-').next().unwrap().parse().unwrap();
    (digit + 1) % 10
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
    let before = rows(machine);
    let dir = machine.paths().config_dir.join("mesh");
    let key = dir.join("secret.key");
    assert_eq!(dir.metadata().unwrap().permissions().mode() & 0o777, 0o700);
    assert_eq!(key.metadata().unwrap().permissions().mode() & 0o777, 0o600);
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

    // A restarted inviter reconnects on its own schedule, and a disconnect notice is only
    // delivered over a live channel (`remote_removed` says whether it was), so wait for it.
    let deadline = Instant::now() + Duration::from_secs(20);
    while !rows(a)
        .iter()
        .any(|row| row["name"] == "b" && row["status"] == "direct")
    {
        assert!(Instant::now() < deadline, "A did not reconnect to B");
        std::thread::sleep(Duration::from_millis(50));
    }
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
        b"MESH_TEST_DISCOVERY",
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
    assert!(
        std::fs::read_dir(a.discovery_dir())
            .unwrap()
            .next()
            .is_none(),
        "default so binary must ignore SO_MESH_TEST_DISCOVERY"
    );
}

#[tokio::test]
async fn code_join_discovers_confirms_and_promotes_and_keeps_secrets_private() {
    let mut harness = MeshHarness::new(&mesh_bin(), &["a", "b-old"]).unwrap();
    for machine in &mut harness.machines {
        machine.start().unwrap();
    }
    let [a, b] = harness.machines.as_slice() else {
        unreachable!()
    };
    let invite = cli(a, &["invite", "--json"]);
    let link = invite["link"].as_str().unwrap();
    let code = invite["code"].as_str().unwrap();
    let parts = code.split('-').collect::<Vec<_>>();
    assert_eq!(parts.len(), 3);
    assert!(matches!(parts[0].as_bytes(), [b'0'..=b'9']));
    assert!(
        parts[1..]
            .iter()
            .all(|w| !w.is_empty() && w.bytes().all(|b| b.is_ascii_lowercase()))
    );

    // Discovery record must advertise only the digit nameplate, never the code or a hash of it.
    let mut discovery_blobs = Vec::new();
    for entry in std::fs::read_dir(a.discovery_dir()).unwrap() {
        discovery_blobs.push(std::fs::read(entry.unwrap().path()).unwrap());
    }
    assert_eq!(discovery_blobs.len(), 1);
    let advert: Value = serde_json::from_slice(&discovery_blobs[0]).unwrap();
    assert_eq!(advert.as_object().unwrap().len(), 4);
    assert_eq!(advert["endpoint_id"], ticket(link)["endpoint_id"]);
    assert_eq!(advert["relay_url"], ticket(link)["relay_url"]);
    assert_eq!(advert["direct_addrs"], ticket(link)["direct_addrs"]);
    assert_eq!(
        advert["digits"],
        serde_json::json!([parts[0].parse::<u8>().unwrap()])
    );

    let gate = a.peer_gate();
    std::fs::write(&gate, []).unwrap();
    let mut command = tokio::process::Command::from(b.command());
    let mut join = command
        .kill_on_drop(true)
        .args(["join", code, "--name", "b", "--json"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let ready = gate.with_extension("ready");
    tokio::time::timeout(
        Duration::from_secs(8),
        poll_until(
            Duration::from_millis(10),
            || {
                assert!(
                    join.try_wait().unwrap().is_none(),
                    "join exited before Peer hello"
                );
                std::future::ready(ready.exists().then_some(()))
            },
            || "inviter did not reach the Peer gate".into(),
        ),
    )
    .await
    .expect("inviter did not reach the Peer gate");
    assert!(
        join.try_wait().unwrap().is_none(),
        "join exited with reverse Peer hello paused"
    );
    assert_eq!(rows(a).len(), 1);
    assert!(rows(b).is_empty());
    std::fs::remove_file(gate).unwrap();
    let output = tokio::time::timeout(Duration::from_secs(15), join.wait_with_output())
        .await
        .expect("join did not finish after releasing the Peer gate")
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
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

    rejected(b, code, "invite_used");
    rejected(b, link, "invite_used");

    let disconnected = cli(a, &["disconnect", "b", "--yes", "--json"]);
    assert_eq!(disconnected["remote_removed"], true);
    assert_eq!(rows(a).len(), 1);
    assert_eq!(rows(b).len(), 1);
    rejected(b, code, "invite_used");

    for machine in [a, b] {
        let log = std::fs::read(machine.log_path()).unwrap();
        assert_mesh_secrets_private_all(&machine.paths(), &log, Some(link), Some(code), &[]);
    }
}

#[test]
fn code_join_three_wrong_codes_fail_with_code_mismatch_and_cancel_invite() {
    let mut harness = MeshHarness::new(&mesh_bin(), &["a", "b"]).unwrap();
    for machine in &mut harness.machines {
        machine.start().unwrap();
    }
    let [a, b] = harness.machines.as_slice() else {
        unreachable!()
    };
    let invite = cli(a, &["invite", "--json"]);
    let code = invite["code"].as_str().unwrap();
    let link = invite["link"].as_str().unwrap();
    let wrong = wrong_code_same_digit(code);
    assert_ne!(wrong, code);

    for attempt in 1..=3 {
        let output = b.command().args(["join", &wrong]).output().unwrap();
        assert_eq!(output.status.code(), Some(1), "attempt {attempt}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("code_mismatch"),
            "attempt {attempt} should report code_mismatch, got: {stderr}"
        );
        assert!(!stderr.contains(&wrong));
        assert!(!stderr.contains(code));
        assert_eq!(rows(a).len(), 1);
        assert!(rows(b).is_empty());
    }

    // After the 3rd strike, the Invite is cancelled so even the right code and link fail with invite_used.
    rejected(b, code, "invite_used");
    rejected(b, link, "invite_used");
    assert_eq!(rows(a).len(), 1);
    assert!(rows(b).is_empty());

    for machine in [a, b] {
        let log = std::fs::read(machine.log_path()).unwrap();
        assert_mesh_secrets_private_all(&machine.paths(), &log, Some(link), Some(code), &[]);
    }
}

#[tokio::test]
async fn code_join_exits_1_with_unreachable_within_15s_when_no_inviter_advertises() {
    let mut harness = MeshHarness::new(&mesh_bin(), &["a", "b"]).unwrap();
    let [a, b] = harness.machines.as_mut_slice() else {
        unreachable!()
    };
    b.start().unwrap();

    async fn check(machine: &MeshMachine, code: &str) {
        let mut command = tokio::process::Command::from(machine.command());
        let output = tokio::time::timeout(
            Duration::from_secs(15),
            command.kill_on_drop(true).args(["join", code]).output(),
        )
        .await
        .expect("code join did not return within 15 seconds")
        .unwrap();
        assert_eq!(output.status.code(), Some(1));
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("unreachable"),
            "expected unreachable, got: {stderr}"
        );
        assert!(!stderr.contains(code));
    }

    let code = "7-cobalt-otter";
    tokio::join!(check(b, code), check(b, code));
    assert!(!Config::load(&b.paths()).unwrap().mesh.enabled);

    a.start().unwrap();
    let invite = cli(a, &["invite", "--json"]);
    let other = format!(
        "{}-cobalt-otter",
        other_digit(invite["code"].as_str().unwrap())
    );
    check(b, &other).await;
}

#[test]
fn code_join_rejects_genuinely_expired_invite_and_keeps_secrets_private() {
    let mut harness = MeshHarness::new(&mesh_bin(), &["a", "b"]).unwrap();
    let [a, b] = harness.machines.as_mut_slice() else {
        unreachable!()
    };
    let issued_at = 1_700_000_000i64;
    std::fs::write(a.clock_file(), issued_at.to_string()).unwrap();
    a.start().unwrap();
    b.start().unwrap();

    let invite = cli(a, &["invite", "--json"]);
    let code = invite["code"].as_str().unwrap();
    let link = invite["link"].as_str().unwrap();
    assert_eq!(invite["expires"].as_i64().unwrap(), issued_at + 600);

    std::fs::write(a.clock_file(), (issued_at + 600).to_string()).unwrap();
    rejected(b, code, "invite_expired");
    assert_eq!(rows(a).len(), 1);
    assert!(rows(b).is_empty());

    for machine in [a, b] {
        let log = std::fs::read(machine.log_path()).unwrap();
        assert_mesh_secrets_private_all(&machine.paths(), &log, Some(link), Some(code), &[]);
    }
}

#[test]
fn code_join_survives_inviter_restart() {
    let mut harness = MeshHarness::new(&mesh_bin(), &["a", "b", "c"]).unwrap();
    let [a, b, c] = harness.machines.as_mut_slice() else {
        unreachable!()
    };
    a.start().unwrap();
    b.start().unwrap();
    c.start().unwrap();

    let invite1 = cli(a, &["invite", "--json"]);
    let code1 = invite1["code"].as_str().unwrap().to_owned();
    let wrong1 = wrong_code_same_digit(&code1);
    rejected(b, &wrong1, "code_mismatch");

    let invite2 = cli(a, &["invite", "--json"]);
    let code2 = invite2["code"].as_str().unwrap().to_owned();

    // Restart inviter; both strike count for invite1 and sealed code for invite2 persist.
    a.start().unwrap();
    rejected(b, &wrong1, "code_mismatch");
    rejected(b, &wrong1, "code_mismatch");
    rejected(b, &code1, "invite_used");

    cli(c, &["join", &code2, "--json"]);
    assert_eq!(
        rows(a)
            .iter()
            .map(|r| r["name"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["a", "c"]
    );
    assert_eq!(
        rows(c)
            .iter()
            .map(|r| r["name"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["a", "c"]
    );
}

#[tokio::test]
async fn code_join_cli_never_prints_secrets_echoed_by_malicious_inviter() {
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

    let code = "7-cobalt-otter";
    let adv = json!({
        "endpoint_id": inviter.id(),
        "relay_url": null,
        "direct_addrs": inviter.bound_sockets(),
        "digits": [7],
    });
    std::fs::write(
        b.discovery_dir().join(format!("{}.json", inviter.id())),
        serde_json::to_vec(&adv).unwrap(),
    )
    .unwrap();

    let respond = tokio::spawn(async move {
        let incoming = inviter.accept().await.unwrap();
        let conn = incoming.await.unwrap();
        let (mut send, mut recv) = conn.accept_bi().await.unwrap();
        let mut magic = [0u8; 16];
        recv.read_exact(&mut magic).await.unwrap();
        assert_eq!(&magic, b"SO-SPAKE2-CODE-2");
        let mut line = Vec::new();
        BufReader::new(recv)
            .read_until(b'\n', &mut line)
            .await
            .unwrap();
        let mut reply = serde_json::to_vec(&json!({
            "jsonrpc": "2.0", "id": 1,
            "error": { "code": -32104, "message": code, "data": code },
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
        Duration::from_secs(15),
        command.args(["join", code]).output(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(output.status.code(), Some(1));
    tokio::time::timeout(Duration::from_secs(2), respond)
        .await
        .unwrap()
        .unwrap();
    assert!(String::from_utf8_lossy(&output.stderr).contains("code_mismatch"));
    assert_mesh_secrets_private_all(&b.paths(), &output.stderr, None, Some(code), &[]);
    assert_mesh_secrets_private_all(&b.paths(), &output.stdout, None, Some(code), &[]);
    let log = std::fs::read(b.log_path()).unwrap();
    assert_mesh_secrets_private_all(&b.paths(), &log, None, Some(code), &[]);
}

fn join_machine(inviter: &MeshMachine, joiner: &MeshMachine, name: &str) {
    let offer = cli(inviter, &["invite", "--json"]);
    cli(
        joiner,
        &[
            "join",
            offer["link"].as_str().unwrap(),
            "--name",
            name,
            "--json",
        ],
    );
}

async fn wait_for_mesh(machines: &[MeshMachine], names: &[&str], limit: Duration) {
    tokio::time::timeout(
        limit,
        poll_until(
            Duration::from_millis(50),
            || async {
                machines
                    .iter()
                    .all(|machine| {
                        let listed = rows(machine);
                        listed
                            .iter()
                            .map(|row| row["name"].as_str().unwrap())
                            .eq(names.iter().copied())
                            && listed.iter().all(|row| row["status"] == "direct")
                    })
                    .then_some(())
            },
            || format!("Machines did not converge on {names:?}"),
        ),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn transitive_join_connects_three_and_resolves_duplicate_names() {
    let mut harness = MeshHarness::new(&mesh_bin(), &["a", "b", "c"]).unwrap();
    for machine in &mut harness.machines {
        machine.start().unwrap();
    }
    let [a, b, c] = harness.machines.as_slice() else {
        unreachable!()
    };
    join_machine(a, b, "box");
    join_machine(b, c, "box");
    wait_for_mesh(
        &harness.machines,
        &["a", "box", "box-2"],
        Duration::from_secs(10),
    )
    .await;
    assert!(
        rows(c)
            .iter()
            .any(|row| row["name"] == "box-2" && row["self"] == true)
    );
    // A and C learned of each other through B: neither ever ran an Invite with the other.
    let id_of = |machine: &MeshMachine| {
        rows(machine)
            .iter()
            .find(|row| row["self"] == true)
            .map(|row| row["endpoint_id"].as_str().unwrap().to_owned())
            .unwrap()
    };
    let invites = |machine: &MeshMachine| {
        // A Machine that never issued an Invite has no file.
        std::fs::read_to_string(machine.paths().config_dir.join("mesh/invites.toml"))
            .unwrap_or_default()
    };
    let (a_id, b_id, c_id) = (id_of(a), id_of(b), id_of(c));
    assert!(invites(a).contains(&b_id), "A invited B");
    assert!(invites(b).contains(&c_id), "B invited C");
    assert!(!invites(a).contains(&c_id), "A never invited C");
    assert!(!invites(c).contains(&a_id), "C never joined through A");
}

#[tokio::test]
async fn transitive_merge_catches_up_restarted_member_and_spreads_disconnect() {
    let mut harness = MeshHarness::new(&mesh_bin(), &["a", "b", "c", "d"]).unwrap();
    for machine in &mut harness.machines {
        machine.start().unwrap();
    }
    let [a, b, c, d] = harness.machines.as_mut_slice() else {
        unreachable!()
    };
    join_machine(a, b, "b");
    join_machine(c, d, "d");
    d.stop();
    join_machine(b, c, "c");
    d.start().unwrap();
    wait_for_mesh(
        &harness.machines,
        &["a", "b", "c", "d"],
        Duration::from_secs(10),
    )
    .await;
    let [a, b, c, d] = harness.machines.as_mut_slice() else {
        unreachable!()
    };
    d.stop();
    cli(a, &["disconnect", "b", "--yes", "--json"]);
    d.start().unwrap();
    tokio::time::timeout(
        Duration::from_secs(10),
        poll_until(
            Duration::from_millis(50),
            || async {
                ([&*a, &*c, &*d].iter().all(|machine| {
                    rows(machine)
                        .iter()
                        .map(|row| row["name"].as_str().unwrap())
                        .eq(["a", "c", "d"])
                }) && rows(b).len() == 1)
                    .then_some(())
            },
            || "left did not converge".into(),
        ),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn transitive_status_updates_and_becomes_stale() {
    let mut harness = MeshHarness::new(&mesh_bin(), &["a", "b", "c"]).unwrap();
    for machine in &mut harness.machines {
        machine.start().unwrap();
    }
    let [a, b, c] = harness.machines.as_mut_slice() else {
        unreachable!()
    };
    join_machine(a, b, "b");
    join_machine(b, c, "c");
    Config::set_in_file(&b.paths(), "limits.global_cap", "17").unwrap();
    tokio::time::timeout(
        Duration::from_secs(2),
        poll_until(
            Duration::from_millis(25),
            || async {
                rows(a)
                    .iter()
                    .any(|row| row["name"] == "b" && row["cap"] == 17)
                    .then_some(())
            },
            || "cap did not propagate".into(),
        ),
    )
    .await
    .unwrap();
    b.stop();
    std::fs::write(
        a.clock_file(),
        (chrono::Utc::now().timestamp() + 31).to_string(),
    )
    .unwrap();
    tokio::time::timeout(
        Duration::from_secs(2),
        poll_until(
            Duration::from_millis(25),
            || async {
                rows(a)
                    .iter()
                    .any(|row| row["name"] == "b" && row["status"] == "stale")
                    .then_some(())
            },
            || "status did not become stale".into(),
        ),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn transitive_status_shows_a_started_run_within_2s() {
    let mut harness = MeshHarness::new(&mesh_bin(), &["a", "b"]).unwrap();
    for machine in &mut harness.machines {
        machine.start().unwrap();
    }
    let [a, b] = harness.machines.as_slice() else {
        unreachable!()
    };
    join_machine(a, b, "b");
    wait_for_mesh(&harness.machines, &["a", "b"], Duration::from_secs(10)).await;
    let runs_of_b = || {
        rows(a)
            .iter()
            .find(|row| row["name"] == "b")
            .map(|row| row["runs"].clone())
    };
    // B's first Status sample reaches A a moment after the Mesh forms.
    tokio::time::timeout(
        Duration::from_secs(5),
        poll_until(
            Duration::from_millis(25),
            || async { (runs_of_b() == Some(json!(0))).then_some(()) },
            || "B's first Status did not reach A".into(),
        ),
    )
    .await
    .unwrap();
    insert_mesh_run(&b.paths(), "run-started", RunState::Running);
    tokio::time::timeout(
        Duration::from_secs(2),
        poll_until(
            Duration::from_millis(25),
            || async { (runs_of_b() == Some(json!(1))).then_some(()) },
            || "a started run did not reach A".into(),
        ),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn transitive_offline_member_lists_a_machine_that_joined_meanwhile() {
    let mut harness = MeshHarness::new(&mesh_bin(), &["a", "b", "d", "e"]).unwrap();
    for machine in &mut harness.machines {
        machine.start().unwrap();
    }
    let [a, b, d, e] = harness.machines.as_mut_slice() else {
        unreachable!()
    };
    join_machine(a, b, "b");
    join_machine(a, d, "d");
    tokio::time::timeout(
        Duration::from_secs(10),
        poll_until(
            Duration::from_millis(50),
            || async { (rows(d).len() == 3).then_some(()) },
            || "D never joined".into(),
        ),
    )
    .await
    .unwrap();
    d.stop();
    join_machine(a, e, "e");
    d.start().unwrap();
    tokio::time::timeout(
        Duration::from_secs(60),
        poll_until(
            Duration::from_millis(100),
            || async { rows(d).iter().any(|row| row["name"] == "e").then_some(()) },
            || "D never listed E".into(),
        ),
    )
    .await
    .unwrap();
}
