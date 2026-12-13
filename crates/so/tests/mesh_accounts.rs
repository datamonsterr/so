#![cfg(target_os = "linux")]
#![allow(clippy::unwrap_used)]

use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::PathBuf;
use std::process::{Command, Output};
use std::sync::Barrier;
use std::time::{Duration, Instant};

use serde_json::Value;
use so_core::{AccountFile, Harness};
use so_testkit::{MeshHarness, MeshMachine, assert_mesh_secrets_private_all, mesh_bin};

const ACCOUNT: &str = "codex-acc3";
const AUTH: &[u8] = b"US04_SYNTHETIC_TEST_AUTH_77c541ef";

fn start() -> MeshHarness {
    let mut mesh = MeshHarness::new(&mesh_bin(), &["a", "b"]).unwrap();
    for machine in &mut mesh.machines {
        let bin = home(machine).join(".local/bin");
        std::fs::create_dir_all(&bin).unwrap();
        symlink(mesh_bin(), bin.join("so")).unwrap();
        std::fs::write(
            bin.join("codex"),
            "#!/bin/sh\nprintf 'fake codex launched\\n'\n",
        )
        .unwrap();
        std::fs::set_permissions(bin.join("codex"), std::fs::Permissions::from_mode(0o755))
            .unwrap();
        machine.start().unwrap();
    }
    mesh
}

fn home(machine: &MeshMachine) -> PathBuf {
    machine.command().get_current_dir().unwrap().to_owned()
}

fn path(machine: &MeshMachine) -> String {
    format!("{}/.local/bin:/usr/bin:/bin", home(machine).display())
}

fn cli(machine: &MeshMachine, args: &[&str]) -> Value {
    let output = machine
        .command()
        .env("PATH", path(machine))
        .args(args)
        .arg("--json")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{args:?} failed: {}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}

fn join(a: &MeshMachine, b: &MeshMachine) -> String {
    let invite = cli(a, &["invite"]);
    let link = invite["link"].as_str().unwrap();
    cli(b, &["join", link]);
    link.to_owned()
}

fn add(machine: &MeshMachine, name: &str) {
    cli(machine, &["account", "add", "codex", "--name", name]);
}

fn row(machine: &MeshMachine, name: &str) -> Option<Value> {
    cli(machine, &["account", "list"])
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["name"] == name)
        .cloned()
}

fn within_two_seconds(mut ready: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        if ready() && Instant::now() <= deadline {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "account change did not replicate within 2 s"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn wrapper(machine: &MeshMachine, name: &str) -> Output {
    let mut command = Command::new(name);
    command.env_clear();
    for (key, value) in machine.command().get_envs() {
        command.env(key, value.unwrap());
    }
    command
        .env("PATH", path(machine))
        .current_dir(home(machine))
        .output()
        .unwrap()
}

#[test]
fn account_add_replicates_holder_wrapper_and_empty_home() {
    let mesh = start();
    let [a, b] = mesh.machines.as_slice() else {
        unreachable!()
    };
    join(a, b);
    add(a, ACCOUNT);
    within_two_seconds(|| row(b, ACCOUNT).is_some_and(|r| r["holder"] == "a"));
    let wrapper = home(b).join(".local/bin").join(ACCOUNT);
    assert_ne!(wrapper.metadata().unwrap().permissions().mode() & 0o111, 0);
    assert!(
        std::fs::read_dir(home(b).join(format!(".{ACCOUNT}")))
            .unwrap()
            .next()
            .is_none()
    );
    assert_eq!(row(a, ACCOUNT).unwrap()["holder_epoch"], 1);
}

#[test]
fn account_mutations_replicate_from_either_member_without_auth() {
    let mesh = start();
    let [a, b] = mesh.machines.as_slice() else {
        unreachable!()
    };
    let link = join(a, b);
    let name = "codex-imported";
    let source = home(a).join("imported-private");
    std::fs::create_dir(&source).unwrap();
    std::fs::write(source.join("auth.json"), AUTH).unwrap();
    cli(
        a,
        &[
            "account",
            "import",
            name,
            "--harness",
            "codex",
            "--home",
            source.to_str().unwrap(),
        ],
    );
    within_two_seconds(|| row(b, name).is_some());
    let received = AccountFile::load(&b.paths().account_file(name)).unwrap();
    assert_eq!(row(b, name).unwrap()["signed_in"], "yes");
    assert!(!received.home.contains(source.to_str().unwrap()));
    assert!(
        std::fs::read_dir(home(b).join(format!(".{name}")))
            .unwrap()
            .next()
            .is_none()
    );
    for machine in [a, b] {
        let logs = std::fs::read(machine.log_path()).unwrap();
        assert_mesh_secrets_private_all(&machine.paths(), &logs, Some(&link), None, &[AUTH]);
        let account = std::fs::read(machine.paths().account_file(name)).unwrap();
        assert!(!account.windows(AUTH.len()).any(|part| part == AUTH));
    }
    cli(b, &["account", "disable", name]);
    within_two_seconds(|| row(a, name).is_some_and(|r| r["enabled"] == false));
    cli(a, &["account", "enable", name]);
    within_two_seconds(|| row(b, name).is_some_and(|r| r["enabled"] == true));
    cli(
        b,
        &["account", "flag", name, "--until", "2099-01-01T01:02:03Z"],
    );
    within_two_seconds(|| {
        row(a, name).is_some_and(|r| {
            r["headroom"]["default"]
                .as_str()
                .is_some_and(|s| s.starts_with("cooldown until 2099"))
        })
    });
    cli(a, &["account", "flag", name, "--clear"]);
    within_two_seconds(|| {
        row(b, name).is_some_and(|r| {
            r["headroom"]["default"]
                .as_str()
                .is_some_and(|s| !s.starts_with("cooldown"))
        })
    });
    cli(b, &["account", "remove", name, "--yes"]);
    within_two_seconds(|| row(a, name).is_none());
    assert!(!home(a).join(".local/bin").join(name).exists());
    assert_eq!(std::fs::read(source.join("auth.json")).unwrap(), AUTH);
}

#[test]
fn concurrent_account_flag_edits_converge() {
    let mesh = start();
    let [a, b] = mesh.machines.as_slice() else {
        unreachable!()
    };
    join(a, b);
    add(a, ACCOUNT);
    within_two_seconds(|| row(b, ACCOUNT).is_some());
    let barrier = Barrier::new(2);
    std::thread::scope(|scope| {
        for (machine, until) in [(a, "2099-01-01T00:00:00Z"), (b, "2099-02-01T00:00:00Z")] {
            let barrier = &barrier;
            scope.spawn(move || {
                barrier.wait();
                cli(machine, &["account", "flag", ACCOUNT, "--until", until]);
            });
        }
    });
    within_two_seconds(|| {
        let a = &row(a, ACCOUNT).unwrap()["headroom"]["default"];
        let b = &row(b, ACCOUNT).unwrap()["headroom"]["default"];
        a == b
            && a.as_str()
                .is_some_and(|s| s.starts_with("cooldown until 2099"))
    });
}

#[test]
fn joining_claims_existing_accounts_on_their_original_machines() {
    let mesh = start();
    let [a, b] = mesh.machines.as_slice() else {
        unreachable!()
    };
    add(a, "codex-local-a");
    add(b, "codex-local-b");
    join(a, b);
    within_two_seconds(|| {
        [a, b].into_iter().all(|machine| {
            [("codex-local-a", "a"), ("codex-local-b", "b")]
                .into_iter()
                .all(|(name, holder)| {
                    row(machine, name)
                        .is_some_and(|r| r["holder"] == holder && r["holder_epoch"] == 1)
                })
        })
    });
}

#[test]
fn holder_wrapper_launches_and_nonholder_wrapper_exits_one() {
    let mesh = start();
    let [a, b] = mesh.machines.as_slice() else {
        unreachable!()
    };
    join(a, b);
    add(a, ACCOUNT);
    within_two_seconds(|| row(b, ACCOUNT).is_some());
    let held = wrapper(a, ACCOUNT);
    assert!(
        held.status.success(),
        "{}",
        String::from_utf8_lossy(&held.stderr)
    );
    assert_eq!(held.stdout, b"fake codex launched\n");
    let refused = wrapper(b, ACCOUNT);
    assert_eq!(refused.status.code(), Some(1));
    assert!(refused.stdout.is_empty());
    assert!(
        String::from_utf8_lossy(&refused.stderr)
            .contains("account codex-acc3 is held by a; run: so account move codex-acc3 b")
    );
    let mut forged = AccountFile::load(&b.paths().account_file(ACCOUNT)).unwrap();
    forged.holder = Some("b".to_owned());
    forged.save(&b.paths()).unwrap();
    let refused = wrapper(b, ACCOUNT);
    assert_eq!(refused.status.code(), Some(1));
    assert!(refused.stdout.is_empty());
    assert!(String::from_utf8_lossy(&refused.stderr).contains("is held by a"));
}

#[test]
fn holder_unverifiable_mesh_definition_fails_closed_but_standalone_launches() {
    let mesh = start();
    let [a, b] = mesh.machines.as_slice() else {
        unreachable!()
    };
    add(b, ACCOUNT);
    assert_eq!(wrapper(b, ACCOUNT).stdout, b"fake codex launched\n");
    join(a, b);

    let name = "codex-unverified";
    AccountFile::new(name, Harness::Codex, "~/.codex-unverified", "codex")
        .unwrap()
        .save(&b.paths())
        .unwrap();
    let output = b
        .command()
        .env("PATH", path(b))
        .args(["exec", name])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("holder"),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn removing_and_readding_does_not_take_over_an_offline_holder() {
    let mut mesh = start();
    let [a, b] = mesh.machines.as_mut_slice() else {
        unreachable!()
    };
    join(a, b);
    add(a, ACCOUNT);
    within_two_seconds(|| row(b, ACCOUNT).is_some());
    a.stop();
    cli(b, &["account", "remove", ACCOUNT, "--yes"]);

    let output = b
        .command()
        .env("PATH", path(b))
        .args(["account", "add", "codex", "--name", ACCOUNT])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&output.stderr).contains("holder"));
    assert!(row(b, ACCOUNT).is_none());
}
