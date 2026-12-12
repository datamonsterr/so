#![cfg(target_os = "linux")]
#![allow(clippy::unwrap_used)]

use std::os::unix::fs::PermissionsExt;

use data_encoding::BASE32_NOPAD;
use serde_json::{Value, json};
use so_core::Config;
use so_testkit::{MeshHarness, MeshMachine};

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
    let mut harness =
        MeshHarness::new(&assert_cmd::cargo::cargo_bin("so"), &["a", "b-old"]).unwrap();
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

    let mut expired = original_ticket.clone();
    expired["expires"] = json!(now - 1);
    let expired = format!(
        "so://join/{}",
        BASE32_NOPAD.encode(&serde_json::to_vec(&expired).unwrap())
    );
    rejected(b, &expired, "invite_expired");
    assert!(!Config::load(&b.paths()).unwrap().mesh.enabled);

    cli(b, &["join", link, "--name", "b", "--json"]);
    assert!(Config::load(&b.paths()).unwrap().mesh.enabled);
    for (machine, self_name) in [(a, "a"), (b, "b")] {
        let members = rows(machine);
        assert_eq!(members.len(), 2);
        for member in members {
            let name = member["name"].as_str().unwrap();
            assert!(matches!(name, "a" | "b"));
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
        let log = std::fs::read_to_string(machine.log_path()).unwrap();
        let token = std::fs::read_to_string(machine.paths().operator_token()).unwrap();
        let db = std::fs::read(machine.paths().state_db()).unwrap();
        assert!(!log.contains(token.trim()));
        assert!(!log.contains(link));
        assert!(!log.contains(&original_ticket["secret"].to_string()));
        assert!(
            !db.windows(link.len())
                .any(|window| window == link.as_bytes())
        );
        assert!(
            !db.windows(token.trim().len())
                .any(|window| window == token.trim().as_bytes())
        );
        let key = std::fs::read(machine.paths().config_dir.join("mesh/secret.key")).unwrap();
        assert!(!log.contains(&BASE32_NOPAD.encode(&key)));
        assert!(!db.windows(key.len()).any(|window| window == key));
    }
}

#[test]
fn link_mesh_identity_survives_restart_with_private_permissions() {
    let mut harness = MeshHarness::new(&assert_cmd::cargo::cargo_bin("so"), &["a", "b"]).unwrap();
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
    let mut harness =
        MeshHarness::new(&assert_cmd::cargo::cargo_bin("so"), &["a", "b", "c"]).unwrap();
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
