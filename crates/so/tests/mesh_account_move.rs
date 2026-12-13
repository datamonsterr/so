//! `so account move`: a login moves between Machines without being signed in again (SPEC 22.5).
#![cfg(target_os = "linux")]
#![allow(clippy::unwrap_used)]

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::time::Duration;

use data_encoding::BASE64;
use serde_json::Value;
use so_core::{AccountFile, RunState, SessionKind};
use so_testkit::{
    MeshHarness, MeshMachine, assert_mesh_secrets_private_all, insert_mesh_account_run, mesh_bin,
    poll_until,
};

const NAME: &str = "codex-acc3";
/// Stands in for a refresh token: it must only ever be where a login legitimately lives.
const SECRET: &[u8] = b"move-credential-fixture-5f0b6f1c-3d2e-4f43-9a55-0f6a1a9a7c11";

fn run(machine: &MeshMachine, args: &[&str]) -> Output {
    let env = machine.command();
    let home = env.get_current_dir().unwrap();
    Command::new("timeout")
        .args(["--", "30"])
        .arg(env.get_program())
        .args(args)
        .env_clear()
        .envs(env.get_envs().filter_map(|(k, v)| v.map(|v| (k, v))))
        .env(
            "PATH",
            format!("{}/.local/bin:/usr/bin:/bin", home.display()),
        )
        .current_dir(home)
        .output()
        .unwrap()
}

fn cli(machine: &MeshMachine, args: &[&str]) -> Value {
    let output = run(machine, args);
    assert!(
        output.status.success(),
        "{args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}

fn move_to(machine: &MeshMachine, target: &str, extra: &[&str]) -> Output {
    let mut args = vec!["account", "move", NAME, target];
    args.extend_from_slice(extra);
    run(machine, &args)
}

fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

fn join(a: &MeshMachine, b: &MeshMachine, name: &str) {
    let offer = cli(a, &["invite", "--json"]);
    cli(
        b,
        &[
            "join",
            offer["link"].as_str().unwrap(),
            "--name",
            name,
            "--json",
        ],
    );
}

fn root(machine: &MeshMachine) -> PathBuf {
    machine
        .command()
        .get_current_dir()
        .unwrap()
        .parent()
        .unwrap()
        .to_owned()
}

fn home_dir(machine: &MeshMachine) -> PathBuf {
    root(machine).join("home")
}

fn auth(machine: &MeshMachine) -> PathBuf {
    home_dir(machine).join(".codex-acc3/auth.json")
}

async fn wait_for<T>(label: &str, check: impl Fn() -> Option<T>) -> T {
    tokio::time::timeout(
        Duration::from_secs(30),
        poll_until(
            Duration::from_millis(20),
            || async { check() },
            || label.to_owned(),
        ),
    )
    .await
    .unwrap_or_else(|_| panic!("{label} did not happen within 30 s"))
}

fn listed(machine: &MeshMachine) -> Value {
    cli(machine, &["account", "list", "--json"])
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["name"] == NAME)
        .cloned()
        .unwrap_or(Value::Null)
}

fn holder(machine: &MeshMachine) -> (String, u64) {
    let row = listed(machine);
    (
        row["holder"].as_str().unwrap_or_default().to_owned(),
        row["holder_epoch"].as_u64().unwrap_or_default(),
    )
}

/// Every Machine shows `holder` at `epoch`.
async fn converged(machines: &[&MeshMachine], holder_name: &str, epoch: u64) {
    for machine in machines {
        wait_for("holder", || {
            (holder(machine) == (holder_name.to_owned(), epoch)).then_some(())
        })
        .await;
    }
}

fn all_files(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(dir).unwrap() {
        let entry = entry.unwrap();
        let kind = entry.file_type().unwrap();
        if kind.is_dir() {
            all_files(&entry.path(), out);
        } else if kind.is_file() {
            out.push(entry.path());
        }
    }
}

/// No file under the Machines' directories holds the login, except `allowed` copies. This
/// covers config, state.db and its WAL, logs, the peer captures, and the Mesh files.
fn scan_machines(machines: &[&MeshMachine], allowed: &[PathBuf]) {
    let forms = [SECRET.to_vec(), BASE64.encode(SECRET).into_bytes()];
    for machine in machines {
        let mut files = Vec::new();
        all_files(&root(machine), &mut files);
        for file in files {
            if allowed.contains(&file) {
                continue;
            }
            let Ok(bytes) = fs::read(&file) else { continue };
            for form in &forms {
                assert!(
                    !bytes
                        .windows(form.len())
                        .any(|part| part == form.as_slice()),
                    "login bytes in {}",
                    file.display()
                );
            }
        }
        assert_mesh_secrets_private_all(
            &machine.paths(),
            &fs::read(machine.log_path()).unwrap(),
            None,
            None,
            &[SECRET],
        );
    }
}

fn leftovers(machines: &[&MeshMachine]) -> Vec<PathBuf> {
    let mut found = Vec::new();
    for machine in machines {
        let mut files = Vec::new();
        all_files(&root(machine), &mut files);
        found.extend(files.into_iter().filter(|file| {
            file.file_name()
                .is_some_and(|name| name.to_string_lossy().starts_with(".so-move-"))
        }));
    }
    found
}

fn mode(path: &Path) -> u32 {
    fs::metadata(path).unwrap().permissions().mode() & 0o777
}

/// Three joined Machines, with `codex-acc3` signed in on `a`.
async fn mesh(names: &[&str]) -> MeshHarness {
    let mut harness = MeshHarness::new(&mesh_bin(), names).unwrap();
    for machine in &harness.machines {
        // The capture records every history frame a Machine sends.
        fs::write(root(machine).join("peer-account-history.jsonl"), "").unwrap();
    }
    for machine in &mut harness.machines {
        machine.start().unwrap();
    }
    let a = &harness.machines[0];
    for other in &harness.machines[1..] {
        join(a, other, &other_name(other));
    }
    cli(a, &["account", "add", "codex", "--name", NAME, "--json"]);
    fs::write(auth(a), SECRET).unwrap();
    fs::set_permissions(auth(a), fs::Permissions::from_mode(0o600)).unwrap();
    for machine in &harness.machines[1..] {
        wait_for("account", || {
            AccountFile::load(&machine.paths().account_file(NAME)).ok()
        })
        .await;
    }
    harness
}

fn other_name(machine: &MeshMachine) -> String {
    root(machine)
        .file_name()
        .unwrap()
        .to_string_lossy()
        .into_owned()
}

fn refs(harness: &MeshHarness) -> Vec<&MeshMachine> {
    harness.machines.iter().collect()
}

#[tokio::test]
async fn moving_an_idle_account_hands_the_login_over_from_any_machine() {
    let harness = mesh(&["a", "b", "c"]).await;
    let [a, b, c] = harness.machines.as_slice() else {
        unreachable!()
    };
    let all = refs(&harness);
    converged(&all, "a", 1).await;
    scan_machines(&all, &[auth(a)]);
    // The scan finds a login that is where it should not be.
    assert!(std::panic::catch_unwind(|| scan_machines(&[a], &[])).is_err());

    // The target asks for it.
    let out = move_to(b, "b", &[]);
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(fs::read(auth(b)).unwrap(), SECRET);
    assert_eq!(mode(&auth(b)), 0o600);
    assert!(!auth(a).exists());
    converged(&all, "b", 2).await;
    assert_eq!(listed(b)["signed_in"], "yes");
    scan_machines(&all, &[auth(b)]);

    // A third Machine asks for it to go on.
    let out = move_to(a, "c", &[]);
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(fs::read(auth(c)).unwrap(), SECRET);
    assert_eq!(mode(&auth(c)), 0o600);
    assert!(!auth(b).exists());
    converged(&all, "c", 3).await;
    scan_machines(&all, &[auth(c)]);

    // The old Holder asks to send it to the target.
    let out = move_to(c, "a", &[]);
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(fs::read(auth(a)).unwrap(), SECRET);
    assert!(!auth(c).exists());
    converged(&all, "a", 4).await;
    scan_machines(&all, &[auth(a)]);
    assert!(leftovers(&all).is_empty());

    // Moving to the Machine that holds it is refused, and so is an unknown Machine.
    assert!(stderr(&move_to(a, "a", &[])).contains("already_holder"));
    assert!(stderr(&move_to(a, "nowhere", &[])).contains("machine_not_found"));
}

#[tokio::test]
async fn moving_a_busy_account_fails_with_account_busy_and_changes_nothing() {
    let harness = mesh(&["a", "b"]).await;
    let [a, b] = harness.machines.as_slice() else {
        unreachable!()
    };
    let all = refs(&harness);
    insert_mesh_account_run(&a.paths(), "run-busy", NAME, RunState::Running);

    let out = move_to(b, "b", &[]);
    assert!(!out.status.success());
    assert!(stderr(&out).contains("account_busy"), "{}", stderr(&out));
    assert_eq!(fs::read(auth(a)).unwrap(), SECRET);
    assert!(!auth(b).exists());
    assert_eq!(holder(a), ("a".to_owned(), 1));
    assert_eq!(holder(b), ("a".to_owned(), 1));
    // The failed attempt left no lock: the account still launches on its Holder.
    assert_eq!(
        AccountFile::load(&a.paths().account_file(NAME))
            .unwrap()
            .mesh_moving,
        None
    );

    // An interactive session counts as well.
    let store = so_store::Store::open(a.paths().state_db()).unwrap();
    store
        .update_run_state("run-busy", RunState::Running, RunState::Succeeded)
        .unwrap();
    let pid = i64::from(std::process::id());
    store
        .insert_session(&so_store::SessionRow {
            id: "session-busy".into(),
            kind: SessionKind::Interactive,
            client: "wrapper".into(),
            cwd: None,
            account: Some(NAME.into()),
            pid: Some(pid),
            started_at: chrono::Utc::now(),
            ended_at: None,
            status: "active".into(),
        })
        .unwrap();
    store
        .set_session_pid_start(
            "session-busy",
            &so_core::procinfo::process_start(pid).unwrap(),
        )
        .unwrap();
    let out = move_to(b, "b", &[]);
    assert!(stderr(&out).contains("account_busy"), "{}", stderr(&out));
    assert_eq!(fs::read(auth(a)).unwrap(), SECRET);
    assert!(!auth(b).exists());
    scan_machines(&all, &[auth(a)]);

    // Once it is idle the same request goes through.
    store
        .end_session("session-busy", "ended", chrono::Utc::now())
        .unwrap();
    let out = move_to(b, "b", &[]);
    assert!(out.status.success(), "{}", stderr(&out));
    converged(&all, "b", 2).await;
    assert_eq!(fs::read(auth(b)).unwrap(), SECRET);
}

/// Waits until each Machine has a live channel to the other: a channel a fault killed is
/// redialed in the background.
async fn reconnected(a: &MeshMachine, b: &MeshMachine) {
    for (machine, peer) in [(a, other_name(b)), (b, other_name(a))] {
        wait_for("channel", || {
            cli(machine, &["machines", "--json"])
                .as_array()?
                .iter()
                .any(|row| row["name"] == peer.as_str() && row["status"] == "direct")
                .then_some(())
        })
        .await;
    }
}

#[tokio::test]
async fn a_channel_killed_mid_transfer_leaves_the_holder_intact_and_no_partial_files() {
    let harness = mesh(&["a", "b"]).await;
    let [a, b] = harness.machines.as_slice() else {
        unreachable!()
    };
    let all = refs(&harness);
    for fault in ["mid_transfer", "after_install"] {
        fs::write(a.move_fault(), fault).unwrap();
        fs::write(b.move_fault(), fault).unwrap();
        let out = move_to(b, "b", &[]);
        assert!(!out.status.success(), "{fault}");
        assert!(
            stderr(&out).contains("transfer_failed"),
            "{fault}: {}",
            stderr(&out)
        );
        fs::remove_file(a.move_fault()).unwrap();
        fs::remove_file(b.move_fault()).unwrap();
        assert_eq!(fs::read(auth(a)).unwrap(), SECRET, "{fault}");
        assert!(!auth(b).exists(), "{fault}");
        assert!(
            !home_dir(b).join(".codex-acc3").exists()
                || fs::read_dir(home_dir(b).join(".codex-acc3"))
                    .unwrap()
                    .count()
                    == 0,
            "{fault}"
        );
        assert!(leftovers(&all).is_empty(), "{fault}");
        assert_eq!(holder(a), ("a".to_owned(), 1), "{fault}");
        assert_eq!(holder(b), ("a".to_owned(), 1), "{fault}");
        assert_eq!(
            AccountFile::load(&a.paths().account_file(NAME))
                .unwrap()
                .mesh_moving,
            None
        );
        scan_machines(&all, &[auth(a)]);
        reconnected(a, b).await;
    }
    // With the channel back, the same move works.
    let out = move_to(b, "b", &[]);
    assert!(out.status.success(), "{}", stderr(&out));
    converged(&all, "b", 2).await;
    assert_eq!(fs::read(auth(b)).unwrap(), SECRET);
    assert!(!auth(a).exists());
    scan_machines(&all, &[auth(b)]);
}

#[tokio::test]
async fn two_concurrent_moves_of_one_account_leave_exactly_one_holder() {
    let harness = mesh(&["a", "b", "c"]).await;
    let [a, b, c] = harness.machines.as_slice() else {
        unreachable!()
    };
    let all = refs(&harness);
    // The first transfer is held, with the account locked, until the second was refused.
    fs::write(a.move_fault(), "hold").unwrap();
    let (to_b, to_c) = std::thread::scope(|scope| {
        let first = scope.spawn(|| move_to(b, "b", &[]));
        let locked = || {
            AccountFile::load(&a.paths().account_file(NAME))
                .ok()
                .filter(|account| account.mesh_moving == Some(true))
        };
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        while locked().is_none() {
            assert!(
                std::time::Instant::now() < deadline,
                "first move never locked"
            );
            std::thread::yield_now();
        }
        let second = move_to(c, "c", &[]);
        fs::write(a.move_fault(), "go").unwrap();
        (first.join().unwrap(), second)
    });
    assert!(to_b.status.success(), "{}", stderr(&to_b));
    assert!(!to_c.status.success());
    assert!(
        stderr(&to_c).contains("move_in_progress"),
        "{}",
        stderr(&to_c)
    );
    converged(&all, "b", 2).await;
    let copies: Vec<_> = all.iter().filter(|m| auth(m).exists()).collect();
    assert_eq!(copies.len(), 1);
    assert_eq!(other_name(copies[0]), "b");
    assert_eq!(fs::read(auth(b)).unwrap(), SECRET);
    assert!(!auth(a).exists() && !auth(c).exists());
    assert!(leftovers(&all).is_empty());
    scan_machines(&all, &[auth(b)]);
}

#[tokio::test]
async fn refused_force_keeps_a_copy_whose_acknowledgement_was_lost_inaccessible() {
    let mut harness = mesh(&["a", "b", "c"]).await;
    let [a, b, _] = harness.machines.as_slice() else {
        unreachable!()
    };
    fs::write(b.move_fault(), "ack_lost").unwrap();
    assert!(!move_to(b, "b", &[]).status.success());
    fs::remove_file(b.move_fault()).unwrap();
    assert_eq!(fs::read(auth(b)).unwrap(), SECRET);
    assert_eq!(holder(a), ("a".to_owned(), 1));
    fs::write(auth(a), b"rotated-token-fixture").unwrap();
    harness.machines[0].stop();
    let [a, b, c] = harness.machines.as_slice() else {
        unreachable!()
    };
    let marker = root(b).join("config/so/mesh/moves/codex-acc3.incoming");
    let before_marker = fs::read(&marker).unwrap();
    for machine in [b, c] {
        assert_refused(&move_to(machine, "b", &["--force"]), "fencing_required");
        assert_eq!(holder(machine), ("a".to_owned(), 1));
    }
    assert_access(b, false);
    assert_eq!(fs::read(auth(a)).unwrap(), b"rotated-token-fixture");
    assert_eq!(fs::read(auth(b)).unwrap(), SECRET);
    assert_eq!(fs::read(marker).unwrap(), before_marker);
    scan_machines(&[a, b, c], &[auth(b)]);
}

#[tokio::test]
async fn a_failed_fence_stays_closed_across_restarts_and_completes_later() {
    let mut harness = mesh(&["a", "b"]).await;
    let [a, b] = harness.machines.as_slice() else {
        unreachable!()
    };
    fs::write(a.move_fault(), "hold_after_accept").unwrap();
    let move_result = std::thread::scope(|scope| {
        let moving = scope.spawn(|| move_to(b, "b", &[]));
        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        while !auth(b).exists() {
            assert!(
                std::time::Instant::now() < deadline,
                "transfer never reached B"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
        // A has delivered its login. Keep its local copy from being deleted.
        fs::remove_file(auth(a)).unwrap();
        fs::create_dir(auth(a)).unwrap();
        fs::write(auth(a).join("inner"), "obstacle").unwrap();
        fs::remove_file(a.move_fault()).unwrap();
        moving.join().unwrap()
    });
    assert!(move_result.status.success(), "{}", stderr(&move_result));
    for _ in 0..2 {
        harness.machines[0].stop();
        harness.machines[0].start().unwrap();
        let a = &harness.machines[0];
        assert_eq!(holder(a), ("b".to_owned(), 2));
        assert_refused(&run(a, &["exec", NAME, "--", "--version"]), "is held by b");
        assert!(auth(a).is_dir());
    }
    let a = &harness.machines[0];
    fs::remove_dir_all(auth(a)).unwrap();
    fs::write(auth(a), SECRET).unwrap();
    wait_for("fence completes", || (!auth(a).exists()).then_some(())).await;
    assert_refused(&run(a, &["exec", NAME, "--", "--version"]), "is held by b");
}

#[tokio::test]
async fn an_account_without_a_login_does_not_move() {
    let harness = mesh(&["a", "b"]).await;
    let [a, b] = harness.machines.as_slice() else {
        unreachable!()
    };
    fs::remove_file(auth(a)).unwrap();
    let out = move_to(b, "b", &[]);
    assert!(stderr(&out).contains("not_signed_in"), "{}", stderr(&out));
    assert_eq!(holder(b), ("a".to_owned(), 1));
    assert_eq!(
        AccountFile::load(&a.paths().account_file(NAME))
            .unwrap()
            .mesh_moving,
        None
    );
}

fn assert_refused(out: &Output, message: &str) {
    assert_eq!(out.status.code(), Some(1), "{}", stderr(out));
    assert!(stderr(out).contains(message), "{}", stderr(out));
}

fn assert_access(machine: &MeshMachine, allowed: bool) {
    let bin = home_dir(machine).join(".local/bin");
    fs::create_dir_all(&bin).unwrap();
    let fixture = bin.join("codex");
    fs::write(&fixture, "#!/bin/sh\nprintf 'fixture codex\\n'\n").unwrap();
    fs::set_permissions(&fixture, fs::Permissions::from_mode(0o700)).unwrap();
    let launch = run(machine, &["exec", NAME, "--", "--version"]);
    if allowed {
        assert!(launch.status.success(), "{}", stderr(&launch));
        assert_eq!(launch.stdout, b"fixture codex\n");
    } else {
        assert_refused(&launch, "is held by a");
        assert_refused(&run(machine, &["account", "login", NAME]), "is held by a");
    }
}

#[tokio::test]
async fn forced_move_without_a_running_holder_fails_closed() {
    let mut harness = mesh(&["a", "b", "c"]).await;
    let [a, b, c] = harness.machines.as_slice() else {
        unreachable!()
    };
    converged(&[a, b, c], "a", 1).await;
    // Stabilize the asynchronously sampled sign-in field before comparing account files.
    for machine in [a, b, c] {
        wait_for("signed in", || {
            (listed(machine)["signed_in"] == "yes").then_some(())
        })
        .await;
    }
    let before = [a, b, c].map(|machine| fs::read(machine.paths().account_file(NAME)).unwrap());

    harness.machines[0].stop();
    let [a, b, c] = harness.machines.as_slice() else {
        unreachable!()
    };
    let normal = move_to(b, "b", &[]);
    assert_refused(&normal, "holder_unreachable");
    assert_refused(&move_to(b, "b", &["--force"]), "fencing_required");
    assert!(!stderr(&normal).contains("run again with --force"));
    assert_eq!(holder(b), ("a".to_owned(), 1));
    assert_eq!(holder(c), ("a".to_owned(), 1));
    assert_access(b, false);
    assert_eq!(
        [a, b, c].map(|machine| fs::read(machine.paths().account_file(NAME)).unwrap()),
        before
    );
    assert_eq!(fs::read(auth(a)).unwrap(), SECRET);
    assert!(!auth(b).exists() && !auth(c).exists());

    harness.machines[0].start().unwrap();
    let [a, b, c] = harness.machines.as_slice() else {
        unreachable!()
    };
    assert_eq!(holder(a), ("a".to_owned(), 1));
    assert_access(a, true);
    scan_machines(&[a, b, c], &[auth(a)]);
}

#[tokio::test]
async fn a_partitioned_live_holder_keeps_its_login_and_exclusive_access() {
    let harness = mesh(&["a", "b"]).await;
    let [a, b] = harness.machines.as_slice() else {
        unreachable!()
    };
    converged(&[a, b], "a", 1).await;
    assert_refused(&move_to(b, "b", &["--force"]), "holder_reachable");
    for machine in [a, b] {
        wait_for("signed in", || {
            (listed(machine)["signed_in"] == "yes").then_some(())
        })
        .await;
    }
    let before = [a, b].map(|machine| fs::read(machine.paths().account_file(NAME)).unwrap());
    for machine in [a, b] {
        fs::write(machine.move_fault(), "partition").unwrap();
    }
    assert_refused(&move_to(b, "b", &[]), "holder_unreachable");
    assert_access(a, true);
    assert_refused(&move_to(b, "b", &["--force"]), "fencing_required");
    for machine in [a, b] {
        assert_eq!(holder(machine), ("a".to_owned(), 1));
    }
    assert_access(a, true);
    assert_access(b, false);
    assert_eq!(
        [a, b].map(|machine| fs::read(machine.paths().account_file(NAME)).unwrap()),
        before
    );
    assert_eq!(fs::read(auth(a)).unwrap(), SECRET);
    assert!(!auth(b).exists());
    scan_machines(&[a, b], &[auth(a)]);

    for machine in [a, b] {
        fs::remove_file(machine.move_fault()).unwrap();
    }
    assert!(move_to(b, "b", &[]).status.success());
    converged(&[a, b], "b", 2).await;
    assert_eq!(fs::read(auth(b)).unwrap(), SECRET);
    assert!(!auth(a).exists());
}

#[tokio::test]
async fn each_harness_moves_exactly_its_listed_files() {
    let harness = mesh(&["a", "b"]).await;
    let [a, b] = harness.machines.as_slice() else {
        unreachable!()
    };
    let all = refs(&harness);
    // `codex-acc3` also carries files no table lists; they stay behind.
    fs::write(home_dir(a).join(".codex-acc3/config.toml"), "keep").unwrap();
    fs::write(home_dir(a).join(".codex-acc3/history.jsonl"), "keep").unwrap();
    let out = move_to(b, "b", &[]);
    assert!(out.status.success(), "{}", stderr(&out));
    converged(&all, "b", 2).await;
    let mut moved = Vec::new();
    all_files(&home_dir(b).join(".codex-acc3"), &mut moved);
    assert_eq!(moved, [auth(b)]);
    assert_eq!(
        fs::read_to_string(home_dir(a).join(".codex-acc3/config.toml")).unwrap(),
        "keep"
    );
    assert!(home_dir(a).join(".codex-acc3/history.jsonl").exists());
}

/// Files of each harness (SPEC 22.5), plus neighbours no table lists.
const HARNESS_FILES: [(&str, &str, &[&str]); 4] = [
    ("claude", "claude-acc1", &[".credentials.json"]),
    ("codex", "codex-acc1", &["auth.json"]),
    (
        "opencode",
        "opencode-acc1",
        &["auth.json", "data/opencode/auth.json"],
    ),
    (
        "agy",
        "agy-acc1",
        &[".gemini/oauth_creds.json", ".gemini/google_accounts.json"],
    ),
];

#[tokio::test]
async fn every_harness_moves_exactly_the_files_of_its_table() {
    let harness = mesh(&["a", "b"]).await;
    let [a, b] = harness.machines.as_slice() else {
        unreachable!()
    };
    let all = refs(&harness);
    for (kind, name, listed) in HARNESS_FILES {
        cli(a, &["account", "add", kind, "--name", name, "--json"]);
        let home = |machine: &MeshMachine| home_dir(machine).join(format!(".{name}"));
        for (index, rel) in listed.iter().enumerate() {
            let path = home(a).join(rel);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(
                &path,
                format!("{name}-{index}-{}", String::from_utf8_lossy(SECRET)),
            )
            .unwrap();
        }
        for decoy in ["config.toml", "history.jsonl", "notes/keep.txt"] {
            let path = home(a).join(decoy);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, "keep").unwrap();
        }
        wait_for("account", || {
            AccountFile::load(&b.paths().account_file(name)).ok()
        })
        .await;
        let out = run(b, &["account", "move", name, "b"]);
        assert!(out.status.success(), "{kind}: {}", stderr(&out));
        let mut moved = Vec::new();
        if home(b).exists() {
            all_files(&home(b), &mut moved);
        }
        moved.sort();
        let mut want: Vec<_> = listed.iter().map(|rel| home(b).join(rel)).collect();
        want.sort();
        assert_eq!(moved, want, "{kind}");
        for (index, rel) in listed.iter().enumerate() {
            let path = home(b).join(rel);
            assert_eq!(
                fs::read_to_string(&path).unwrap(),
                format!("{name}-{index}-{}", String::from_utf8_lossy(SECRET)),
                "{kind} {rel}"
            );
            assert_eq!(mode(&path), 0o600, "{kind} {rel}");
            assert!(!home(a).join(rel).exists(), "{kind} {rel}");
        }
        // Nothing else left the source.
        for decoy in ["config.toml", "history.jsonl", "notes/keep.txt"] {
            assert!(home(a).join(decoy).exists(), "{kind} {decoy}");
        }
    }
    assert!(leftovers(&all).is_empty());
}

#[tokio::test]
async fn mesh_002_machine_settings_replicate_and_survive_restart() {
    let mut harness = mesh(&["a", "b"]).await;
    let [a, b] = harness.machines.as_mut_slice() else {
        unreachable!()
    };
    for (key, value) in [
        ("cap", "2"),
        ("priority", "5"),
        ("enabled", "false"),
        ("description", "builder"),
    ] {
        cli(a, &["machine", "set", "b", key, value, "--json"]);
    }
    let matches = |node: &MeshMachine| {
        let rows = cli(node, &["machines", "--json"]);
        rows.as_array().unwrap().iter().any(|r| {
            r["name"] == "b"
                && r["cap"] == 2
                && r["priority"] == 5
                && r["enabled"] == false
                && r["description"] == "builder"
        })
    };
    wait_for("settings on B", || matches(b).then_some(())).await;
    b.stop();
    b.start().unwrap();
    assert!(matches(b));
    assert!(
        !run(a, &["machine", "set", "b", "cap", "-1"])
            .status
            .success()
    );
    assert!(matches(a));
}
