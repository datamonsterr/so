//! Remote runs: `spawn_agent(machine)` runs on another Machine and the origin reviews the
//! result locally (SPEC 22.6). Every wait is bounded and nothing syncs on a sleep.
#![cfg(target_os = "linux")]
#![allow(clippy::unwrap_used)]

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

use serde_json::{Value, json};
use so_core::proto::METHOD_REPORT_PROGRESS;
use so_core::proto::{
    METHOD_ACCEPT_RUN, METHOD_CANCEL_AGENT, METHOD_GET_RUN, METHOD_SEND_MESSAGE,
    METHOD_SPAWN_AGENT, METHOD_WAIT_AGENT,
};
use so_supervisor::SupervisorClient;
use so_testkit::{
    MeshHarness, MeshMachine, expect_stdin, first_turn, mesh_bin, ok_script, open_store,
    poll_until, script, stdout_steps, write_fake_account_in,
};

/// Room for a cold machine: every wait is bounded by this.
const T: Duration = Duration::from_secs(120);

fn root(machine: &MeshMachine) -> PathBuf {
    machine
        .command()
        .get_current_dir()
        .unwrap()
        .parent()
        .unwrap()
        .to_owned()
}

fn home(machine: &MeshMachine) -> PathBuf {
    root(machine).join("home")
}

fn cli(machine: &MeshMachine, args: &[&str]) -> Value {
    let output = Command::new("timeout")
        .args(["--", "120"])
        .arg(machine.command().get_program())
        .args(args)
        .env_clear()
        .envs(
            machine
                .command()
                .get_envs()
                .filter_map(|(k, v)| v.map(|v| (k, v))),
        )
        .current_dir(home(machine))
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{} failed: {}",
        args.first().copied().unwrap_or("so"),
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap_or(Value::Null)
}

fn git(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .arg("-C")
        .arg(dir)
        .args([
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@e",
            "-c",
            "commit.gpgsign=false",
        ])
        .args(args)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_owned()
}

/// A Mesh of `a` (origin, with a repo) and `b` (with a fake account that commits `file`).
struct Rig {
    harness: MeshHarness,
    repo: PathBuf,
}

impl Rig {
    fn a(&self) -> &MeshMachine {
        &self.harness.machines[0]
    }
    fn b(&self) -> &MeshMachine {
        &self.harness.machines[1]
    }

    fn gate(&self) -> PathBuf {
        root(self.b()).join("gate")
    }

    fn release(&self) {
        fs::write(self.gate(), "go").unwrap();
    }

    async fn new(make: impl FnOnce(&Path) -> String) -> Self {
        Self::with_members(make, false).await
    }
    async fn with_members(make: impl FnOnce(&Path) -> String, failover: bool) -> Self {
        let names: &[&str] = if failover {
            &["a", "b", "c"]
        } else {
            &["a", "b"]
        };
        let mut harness = MeshHarness::new(&mesh_bin(), names).unwrap();
        if failover {
            so_core::Config::set_in_file(
                &harness.machines[0].paths(),
                "mesh.failover.unreachable_after",
                "2s",
            )
            .unwrap();
            let c = &harness.machines[2];
            let mut steps =
                vec![json!({"shell":"test -f work.txt && touch recovered.txt || exit 1"})];
            steps.extend(stdout_steps(&first_turn()));
            write_fake_account_in(
                &root(c),
                &c.paths(),
                &home(c),
                "fake-c",
                "claude",
                Some(2),
                &script(&steps),
                None,
                None,
            );
        }
        let (a_home, b_home) = (home(&harness.machines[0]), home(&harness.machines[1]));
        let repo = a_home.join("repo");
        fs::create_dir_all(&repo).unwrap();
        git(&repo, &["init", "-q", "-b", "main"]);
        git(&repo, &["config", "user.name", "t"]);
        git(&repo, &["config", "user.email", "t@e"]);
        fs::write(repo.join("base.txt"), "base\n").unwrap();
        git(&repo, &["add", "."]);
        git(&repo, &["commit", "-q", "-m", "base"]);
        let b = &harness.machines[1];
        write_fake_account_in(
            &root(b),
            &b.paths(),
            &b_home,
            "fake-b",
            "claude",
            Some(2),
            &make(&root(b)),
            None,
            None,
        );
        for machine in &mut harness.machines {
            machine.start().unwrap();
        }
        let offer = cli(&harness.machines[0], &["invite", "--json"]);
        cli(
            &harness.machines[1],
            &[
                "join",
                offer["link"].as_str().unwrap(),
                "--name",
                "b",
                "--json",
            ],
        );
        if failover {
            let invite = cli(&harness.machines[0], &["invite", "--json"]);
            cli(
                &harness.machines[2],
                &[
                    "join",
                    invite["link"].as_str().unwrap(),
                    "--name",
                    "c",
                    "--json",
                ],
            );
        }
        Self { harness, repo }
    }

    async fn client(&self, machine: &MeshMachine, cwd: &Path) -> SupervisorClient {
        let c = SupervisorClient::connect(&machine.socket()).await.unwrap();
        c.hello("test", cwd.to_str().unwrap(), None, None)
            .await
            .unwrap();
        c
    }
}

fn spawn_params(machine: &str, review: bool) -> Value {
    json!({
        "prompt": "do the task",
        "harness": "claude",
        "account": "fake-b",
        "machine": machine,
        "review": review,
    })
}

async fn call(c: &SupervisorClient, method: &str, params: Value) -> Value {
    tokio::time::timeout(T, c.call::<_, Value>(method, params))
        .await
        .unwrap_or_else(|_| panic!("{method} timed out"))
        .unwrap_or_else(|e| panic!("{method}: {e:?}"))
}

async fn wait_run(c: &SupervisorClient, run: &str) {
    let r = call(
        c,
        METHOD_WAIT_AGENT,
        json!({"runs": [run], "timeout_ms": 100_000}),
    )
    .await;
    assert!(!r["timed_out"].as_bool().unwrap_or(false), "{r}");
}

async fn view(c: &SupervisorClient, run: &str, diff: bool) -> Value {
    call(c, METHOD_GET_RUN, json!({"run": run, "diff": diff})).await
}

async fn wait_state(c: &SupervisorClient, run: &str, state: &str) -> Value {
    tokio::time::timeout(
        T,
        poll_until(
            Duration::from_millis(25),
            || async {
                let v = view(c, run, false).await;
                (v["state"] == state).then_some(v)
            },
            || format!("run {run} never reached {state}"),
        ),
    )
    .await
    .unwrap_or_else(|_| panic!("run {run} never reached {state}"))
}

fn tail(machine: &MeshMachine) -> String {
    let log = fs::read_to_string(machine.log_path()).unwrap_or_default();
    let lines: Vec<_> = log
        .lines()
        .filter(|l| l.contains("remote") || l.contains("WARN") || l.contains("ERROR"))
        .collect();
    lines[lines.len().saturating_sub(40)..].join("\n")
}

const COMMIT: &str = "printf 'work\\n' > work.txt && git add work.txt && git -c user.name=t -c user.email=t@e commit -q -m work";

fn committing_script() -> String {
    ok_script("do the task", &[json!({"shell": COMMIT})])
}

#[tokio::test]
async fn a_remote_run_executes_on_b_and_is_reviewed_and_merged_on_a() {
    let rig = Rig::new(|_| committing_script()).await;
    let c = rig.client(rig.a(), &rig.repo).await;
    let r = call(&c, METHOD_SPAWN_AGENT, spawn_params("b", true)).await;
    let run = r["run_id"].as_str().unwrap().to_owned();
    wait_run(&c, &run).await;
    let v = wait_state(&c, &run, "pending_review").await;
    assert_eq!(v["machine"], "b");
    assert!(
        v["join_command"].as_str().unwrap().starts_with("on b: "),
        "{v}"
    );

    // The run's commit is in a ref of the origin the moment the run shows at the gate: no
    // wait besides the state.
    let refs = git(&rig.repo, &["for-each-ref", "refs/so/remote/b/"]);
    assert!(
        !refs.is_empty(),
        "no ref when pending_review showed\n{}",
        tail(rig.a())
    );
    let diff = view(&c, &run, true).await;
    let patch = diff["diff"].to_string();
    assert!(
        patch.contains("work.txt") && !diff["diff"].is_null(),
        "{patch}\n--- a\n{}\n--- b\n{}",
        tail(rig.a()),
        tail(rig.b())
    );
    let refs = git(&rig.repo, &["for-each-ref", "refs/so/remote/b/"]);
    assert!(!refs.is_empty());

    // Accepting lands the branch in A's checkout.
    call(&c, METHOD_ACCEPT_RUN, json!({"run": run, "merge": true})).await;
    assert_eq!(
        fs::read_to_string(rig.repo.join("work.txt")).unwrap(),
        "work\n"
    );
    wait_state(&c, &run, "succeeded").await;

    let list = cli(rig.a(), &["runs", "list", "--all", "--json"]);
    let row = list
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["id"] == run.as_str())
        .unwrap();
    assert_eq!(row["machine"], "b");
}

/// A run that waits for the gate file before it ends. `before` run after the prompt.
fn gated_script(gate: &Path, before: &[Value]) -> String {
    let wait = format!("while [ ! -f {} ]; do sleep 0.05; done", gate.display());
    let mut steps = vec![expect_stdin("do the task")];
    steps.extend_from_slice(before);
    steps.push(json!({"shell": wait}));
    steps.extend(stdout_steps(&first_turn()));
    script(&steps)
}

/// A Mesh whose run commits, then waits for the gate. `extra` run after the commit.
async fn gated_rig(extra: Vec<Value>) -> Rig {
    Rig::new(move |b_root| {
        let mut steps = vec![json!({"shell": COMMIT})];
        steps.extend(extra);
        gated_script(&b_root.join("gate"), &steps)
    })
    .await
}

/// B's run for the origin's run, found in B's store.
fn host_run(rig: &Rig) -> String {
    let store = open_store(&rig.b().paths());
    store
        .list_recent_runs(100)
        .unwrap()
        .into_iter()
        .find(|r| store.get_remote_origin(&r.id).unwrap().is_some() && r.parent_run_id.is_none())
        .map(|r| r.id)
        .expect("a Remote run on b")
}

fn events_of(v: &Value, kind: &str) -> Vec<Value> {
    v["recent_events"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["type"] == kind)
        .cloned()
        .collect()
}

#[tokio::test]
async fn a_repeat_run_sends_only_what_b_lacks() {
    let rig = Rig::new(|_| committing_script()).await;
    let c = rig.client(rig.a(), &rig.repo).await;
    let kind = |v: &Value| events_of(v, "worktree_created")[0]["data"]["transfer"]["kind"].clone();
    let run_one = async |c: &SupervisorClient| {
        let r = call(c, METHOD_SPAWN_AGENT, spawn_params("b", false)).await;
        let run = r["run_id"].as_str().unwrap().to_owned();
        wait_run(c, &run).await;
        wait_state(c, &run, "succeeded").await
    };
    assert_eq!(kind(&run_one(&c).await), "full");
    fs::write(rig.repo.join("more.txt"), "more\n").unwrap();
    git(&rig.repo, &["add", "."]);
    git(&rig.repo, &["commit", "-q", "-m", "more"]);
    assert_eq!(kind(&run_one(&c).await), "incremental");
    assert_eq!(kind(&run_one(&c).await), "none");
}

#[tokio::test]
async fn cancel_and_messages_are_carried_out_by_b() {
    let rig = gated_rig(vec![expect_stdin("ping")]).await;
    let c = rig.client(rig.a(), &rig.repo).await;
    let r = call(&c, METHOD_SPAWN_AGENT, spawn_params("b", false)).await;
    let run = r["run_id"].as_str().unwrap().to_owned();
    wait_state(&c, &run, "running").await;
    call(&c, METHOD_SEND_MESSAGE, json!({"run": run, "text": "ping"})).await;
    // B's run read the message on its stdin, so it can end once the gate opens.
    rig.release();
    wait_state(&c, &run, "succeeded").await;

    // A second run is cancelled from A and ends on B.
    let _ = fs::remove_file(rig.gate());
    let r = call(&c, METHOD_SPAWN_AGENT, spawn_params("b", false)).await;
    let run2 = r["run_id"].as_str().unwrap().to_owned();
    wait_state(&c, &run2, "running").await;
    call(&c, METHOD_CANCEL_AGENT, json!({"run": run2})).await;
    wait_state(&c, &run2, "cancelled").await;
    // B's own run for run2 is the one that ended.
    let store = open_store(&rig.b().paths());
    tokio::time::timeout(
        T,
        poll_until(
            Duration::from_millis(25),
            || async {
                let origin = store
                    .list_unacked_remote_origins()
                    .unwrap()
                    .into_iter()
                    .chain(
                        store
                            .list_recent_runs(100)
                            .unwrap()
                            .iter()
                            .filter_map(|r| store.get_remote_origin(&r.id).unwrap()),
                    )
                    .find(|o| o.origin_run_id == run2)?;
                let host = store.get_run(&origin.run_id).unwrap()?;
                (host.state.to_string() == "cancelled").then_some(())
            },
            || "b never cancelled the run for run2".to_owned(),
        ),
    )
    .await
    .unwrap();
}

/// Reports progress from inside B's run, as the harness would.
async fn progress(rig: &Rig, step: &str) {
    let store = open_store(&rig.b().paths());
    let run = host_run(rig);
    let token = fs::read_to_string(rig.b().paths().run_dir(&run).join("rpc-token")).unwrap();
    let child = SupervisorClient::connect(&rig.b().socket()).await.unwrap();
    child
        .call::<_, Value>(
            "hello",
            json!({"client": "t", "cwd": "/", "run_id": run, "run_token": token}),
        )
        .await
        .unwrap();
    call(
        &child,
        METHOD_REPORT_PROGRESS,
        json!({"step": step, "status": "done"}),
    )
    .await;
    drop(store);
}

async fn every_progress_once(rig: &Rig, fault: &str) {
    let c = rig.client(rig.a(), &rig.repo).await;
    let r = call(&c, METHOD_SPAWN_AGENT, spawn_params("b", false)).await;
    let run = r["run_id"].as_str().unwrap().to_owned();
    wait_state(&c, &run, "running").await;
    progress(rig, "one").await;
    fs::write(rig.b().remote_fault(), fault).unwrap();
    progress(rig, "two").await;
    progress(rig, "three").await;
    rig.release();
    wait_state(&c, &run, "succeeded").await;
    let v = view(&c, &run, false).await;
    let steps: Vec<_> = events_of(&v, "progress")
        .iter()
        .map(|e| e["data"]["step"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(steps, ["one", "two", "three"], "{}", tail(rig.a()));
    assert!(!rig.b().remote_fault().exists(), "the fault was never hit");
}

#[tokio::test]
async fn a_killed_channel_loses_and_repeats_no_event() {
    every_progress_once(&gated_rig(vec![]).await, "kill").await;
}

#[tokio::test]
async fn a_forced_lagged_reply_resumes_from_the_cursor_without_loss_or_repeat() {
    every_progress_once(&gated_rig(vec![]).await, "lagged_reply").await;
}

#[tokio::test]
async fn a_result_waits_for_a_returning_origin_and_is_delivered_once() {
    let rig = gated_rig(vec![]).await;
    let c = rig.client(rig.a(), &rig.repo).await;
    let r = call(&c, METHOD_SPAWN_AGENT, spawn_params("b", false)).await;
    let run = r["run_id"].as_str().unwrap().to_owned();
    wait_state(&c, &run, "running").await;
    fs::write(rig.a().remote_fault(), "offline").unwrap();
    rig.release();
    // B finishes while A cannot hear it, and keeps the result.
    let store = open_store(&rig.b().paths());
    let host = host_run(&rig);
    tokio::time::timeout(
        T,
        poll_until(
            Duration::from_millis(25),
            || async {
                store
                    .get_run(&host)
                    .unwrap()
                    .is_some_and(|r| r.state.is_terminal())
                    .then_some(())
            },
            || "b never finished".to_owned(),
        ),
    )
    .await
    .unwrap();
    assert!(
        !store
            .get_remote_origin(&host)
            .unwrap()
            .unwrap()
            .result_acked
    );
    assert_eq!(view(&c, &run, false).await["state"], "running");
    fs::remove_file(rig.a().remote_fault()).unwrap();
    wait_state(&c, &run, "succeeded").await;
    tokio::time::timeout(
        T,
        poll_until(
            Duration::from_millis(25),
            || async {
                store
                    .get_remote_origin(&host)
                    .unwrap()
                    .unwrap()
                    .result_acked
                    .then_some(())
            },
            || "b never saw the acknowledgement".to_owned(),
        ),
    )
    .await
    .unwrap();
    // Once everything is settled the result was delivered exactly once.
    let v = view(&c, &run, false).await;
    assert_eq!(events_of(&v, "run_finished").len(), 1);
}

#[tokio::test]
async fn a_child_of_a_remote_run_appears_under_it_on_a() {
    let rig = gated_rig(vec![]).await;
    let c = rig.client(rig.a(), &rig.repo).await;
    let r = call(&c, METHOD_SPAWN_AGENT, spawn_params("b", false)).await;
    let run = r["run_id"].as_str().unwrap().to_owned();
    wait_state(&c, &run, "running").await;
    let host = host_run(&rig);
    let token = fs::read_to_string(rig.b().paths().run_dir(&host).join("rpc-token")).unwrap();
    let child = SupervisorClient::connect(&rig.b().socket()).await.unwrap();
    child
        .call::<_, Value>(
            "hello",
            json!({"client": "t", "cwd": "/", "run_id": host, "run_token": token}),
        )
        .await
        .unwrap();
    let mut params = spawn_params("b", false);
    params.as_object_mut().unwrap().remove("machine");
    let spawned = call(&child, METHOD_SPAWN_AGENT, params).await;
    assert!(spawned["run_id"].is_string());
    let found = tokio::time::timeout(
        T,
        poll_until(
            Duration::from_millis(50),
            || async {
                cli(rig.a(), &["runs", "list", "--all", "--json"])
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|row| row["parent_run"] == run.as_str())
                    .cloned()
            },
            || "no child under the Remote run".to_owned(),
        ),
    )
    .await
    .unwrap();
    assert_eq!(found["machine"], "b");
    rig.release();
    wait_state(&c, &run, "succeeded").await;
}

#[tokio::test]
async fn ask_parent_on_b_reaches_the_parent_on_a() {
    let rig = gated_rig(vec![]).await;
    let c = rig.client(rig.a(), &rig.repo).await;
    let r = call(&c, METHOD_SPAWN_AGENT, spawn_params("b", false)).await;
    let run = r["run_id"].as_str().unwrap().to_owned();
    wait_state(&c, &run, "running").await;
    let host = host_run(&rig);
    let token = fs::read_to_string(rig.b().paths().run_dir(&host).join("rpc-token")).unwrap();
    let child = SupervisorClient::connect(&rig.b().socket()).await.unwrap();
    child
        .call::<_, Value>(
            "hello",
            json!({"client": "t", "cwd": "/", "run_id": host, "run_token": token}),
        )
        .await
        .unwrap();
    let asker = tokio::spawn(async move {
        child
            .call::<_, Value>("ask_parent", json!({"question": "which database?"}))
            .await
            .unwrap()
    });
    let w = call(
        &c,
        METHOD_WAIT_AGENT,
        json!({"runs": [run], "timeout_ms": 100_000}),
    )
    .await;
    assert_eq!(w["updates"][0]["type"], "question_asked", "{w}");
    assert_eq!(w["updates"][0]["data"]["question"], "which database?");
    call(
        &c,
        METHOD_SEND_MESSAGE,
        json!({"run": run, "text": "sqlite", "kind": "answer"}),
    )
    .await;
    let answer = tokio::time::timeout(T, asker).await.unwrap().unwrap();
    assert_eq!(answer["answer"], "sqlite");
    rig.release();
    wait_state(&c, &run, "succeeded").await;
}

#[tokio::test]
async fn report_progress_on_b_reaches_the_waiting_parent_on_a() {
    let rig = gated_rig(vec![]).await;
    let c = rig.client(rig.a(), &rig.repo).await;
    let r = call(&c, METHOD_SPAWN_AGENT, spawn_params("b", false)).await;
    let run = r["run_id"].as_str().unwrap().to_owned();
    wait_state(&c, &run, "running").await;
    progress(&rig, "step-one").await;
    let w = call(
        &c,
        METHOD_WAIT_AGENT,
        json!({"runs": [run], "timeout_ms": 100_000, "include_progress": true}),
    )
    .await;
    assert_eq!(w["updates"][0]["type"], "progress", "{w}");
    assert_eq!(w["updates"][0]["data"]["step"], "step-one");
    rig.release();
    wait_state(&c, &run, "succeeded").await;
}

/// B's cache of A's repo: the bare repo under B's directory.
fn cache_of(machine: &MeshMachine) -> PathBuf {
    fn walk(dir: &Path, depth: u32) -> Option<PathBuf> {
        for entry in fs::read_dir(dir).ok()?.flatten() {
            let path = entry.path();
            let name = entry.file_name().to_string_lossy().into_owned();
            if path.is_dir() && name.len() == 68 && name.ends_with(".git") {
                return Some(path);
            }
            if depth > 0
                && path.is_dir()
                && !name.ends_with(".git")
                && !path.is_symlink()
                && let Some(found) = walk(&path, depth - 1)
            {
                return Some(found);
            }
        }
        None
    }
    walk(&root(machine), 6).expect("a Repo cache on b")
}

async fn wait_for_commit(machine: &MeshMachine, sha: &str) {
    let cache = cache_of(machine);
    tokio::time::timeout(
        T,
        poll_until(
            Duration::from_millis(25),
            || async {
                Command::new("git")
                    .arg("-C")
                    .arg(&cache)
                    .args(["cat-file", "-e", &format!("{sha}^{{commit}}")])
                    .status()
                    .unwrap()
                    .success()
                    .then_some(())
            },
            || format!("b never got {sha}"),
        ),
    )
    .await
    .unwrap_or_else(|_| panic!("b never got {sha}"));
}

#[tokio::test]
async fn a_merge_pre_warms_b_so_the_next_run_sends_nothing() {
    let rig = Rig::new(|_| committing_script()).await;
    let c = rig.client(rig.a(), &rig.repo).await;
    let r = call(&c, METHOD_SPAWN_AGENT, spawn_params("b", true)).await;
    let run = r["run_id"].as_str().unwrap().to_owned();
    wait_state(&c, &run, "pending_review").await;
    // A moves on, so merging makes a commit B has never seen.
    fs::write(rig.repo.join("a.txt"), "a\n").unwrap();
    git(&rig.repo, &["add", "."]);
    git(&rig.repo, &["commit", "-q", "-m", "a"]);
    call(&c, METHOD_ACCEPT_RUN, json!({"run": run, "merge": true})).await;
    let head = git(&rig.repo, &["rev-parse", "HEAD"]);
    // No run is started: the commit gets to B on its own.
    wait_for_commit(rig.b(), &head).await;
    let r = call(&c, METHOD_SPAWN_AGENT, spawn_params("b", false)).await;
    let run = r["run_id"].as_str().unwrap().to_owned();
    let v = wait_state(&c, &run, "succeeded").await;
    assert_eq!(
        events_of(&v, "worktree_created")[0]["data"]["transfer"]["kind"],
        "none"
    );
}

#[tokio::test]
async fn a_moved_head_is_pre_warmed_while_a_remote_run_is_open() {
    let rig = gated_rig(vec![]).await;
    let c = rig.client(rig.a(), &rig.repo).await;
    let r = call(&c, METHOD_SPAWN_AGENT, spawn_params("b", false)).await;
    let run = r["run_id"].as_str().unwrap().to_owned();
    wait_state(&c, &run, "running").await;
    fs::write(rig.repo.join("later.txt"), "later\n").unwrap();
    git(&rig.repo, &["add", "."]);
    git(&rig.repo, &["commit", "-q", "-m", "later"]);
    wait_for_commit(rig.b(), &git(&rig.repo, &["rev-parse", "HEAD"])).await;
    rig.release();
    wait_state(&c, &run, "succeeded").await;
}

async fn b_acked(rig: &Rig) -> bool {
    open_store(&rig.b().paths())
        .list_recent_runs(100)
        .unwrap()
        .iter()
        .filter_map(|r| {
            open_store(&rig.b().paths())
                .get_remote_origin(&r.id)
                .unwrap()
        })
        .all(|o| o.result_acked)
}

async fn wait_acked(rig: &Rig) {
    tokio::time::timeout(
        T,
        poll_until(
            Duration::from_millis(25),
            || async { b_acked(rig).await.then_some(()) },
            || "b never saw the acknowledgement".to_owned(),
        ),
    )
    .await
    .unwrap_or_else(|_| panic!("b never saw the acknowledgement\n{}", tail(rig.a())));
}

#[tokio::test]
async fn a_failed_final_ack_is_sent_again() {
    let rig = gated_rig(vec![]).await;
    fs::write(rig.b().remote_fault(), "ackfail").unwrap();
    let c = rig.client(rig.a(), &rig.repo).await;
    let r = call(&c, METHOD_SPAWN_AGENT, spawn_params("b", false)).await;
    let run = r["run_id"].as_str().unwrap().to_owned();
    wait_state(&c, &run, "running").await;
    rig.release();
    wait_state(&c, &run, "succeeded").await;
    // Every final ack fails while the fault stands, and the result stays on B.
    assert!(!b_acked(&rig).await);
    fs::remove_file(rig.b().remote_fault()).unwrap();
    wait_acked(&rig).await;
}

#[tokio::test]
async fn an_a_restart_between_finishing_and_the_ack_still_acknowledges() {
    let mut rig = gated_rig(vec![]).await;
    fs::write(rig.b().remote_fault(), "ackfail").unwrap();
    let c = rig.client(rig.a(), &rig.repo).await;
    let r = call(&c, METHOD_SPAWN_AGENT, spawn_params("b", false)).await;
    let run = r["run_id"].as_str().unwrap().to_owned();
    wait_state(&c, &run, "running").await;
    rig.release();
    wait_state(&c, &run, "succeeded").await;
    assert!(!b_acked(&rig).await);
    drop(c);
    rig.harness.machines[0].stop();
    fs::remove_file(rig.b().remote_fault()).unwrap();
    rig.harness.machines[0].start().unwrap();
    wait_acked(&rig).await;
}

#[tokio::test]
async fn b_drops_a_result_nobody_collects() {
    let rig = gated_rig(vec![]).await;
    let c = rig.client(rig.a(), &rig.repo).await;
    let r = call(&c, METHOD_SPAWN_AGENT, spawn_params("b", false)).await;
    let run = r["run_id"].as_str().unwrap().to_owned();
    wait_state(&c, &run, "running").await;
    fs::write(rig.a().remote_fault(), "offline").unwrap();
    rig.release();
    let store = open_store(&rig.b().paths());
    let host = host_run(&rig);
    tokio::time::timeout(
        T,
        poll_until(
            Duration::from_millis(25),
            || async {
                store
                    .get_run(&host)
                    .unwrap()
                    .is_some_and(|r| r.state.is_terminal())
                    .then_some(())
            },
            || "b never finished".to_owned(),
        ),
    )
    .await
    .unwrap();
    fs::write(rig.b().remote_fault(), "retain_now").unwrap();
    wait_acked(&rig).await;
    let row = store.get_run(&host).unwrap().unwrap();
    assert!(row.worktree_path.is_none_or(|p| !Path::new(&p).exists()));
    assert!(
        store
            .get_remote_origin(&host)
            .unwrap()
            .unwrap()
            .result_acked
    );
}

fn host_runs(rig: &Rig) -> Vec<(String, String)> {
    let store = open_store(&rig.b().paths());
    store
        .list_recent_runs(100)
        .unwrap()
        .into_iter()
        .filter(|r| store.get_remote_origin(&r.id).unwrap().is_some())
        .map(|r| (r.id, r.state.to_string()))
        .collect()
}

#[tokio::test]
async fn a_lost_spawn_answer_is_asked_again_and_starts_one_run() {
    let rig = Rig::new(|_| committing_script()).await;
    fs::write(rig.b().remote_fault(), "spawn_lost").unwrap();
    let c = rig.client(rig.a(), &rig.repo).await;
    let r = call(&c, METHOD_SPAWN_AGENT, spawn_params("b", false)).await;
    let run = r["run_id"].as_str().unwrap().to_owned();
    wait_state(&c, &run, "succeeded").await;
    assert_eq!(host_runs(&rig).len(), 1);
}

#[tokio::test]
async fn a_spawn_that_never_answers_leaves_no_orphan_on_b() {
    let rig = gated_rig(vec![]).await;
    fs::write(rig.b().remote_fault(), "spawn_lost_all").unwrap();
    let c = rig.client(rig.a(), &rig.repo).await;
    let error = tokio::time::timeout(
        T,
        c.call::<_, Value>(METHOD_SPAWN_AGENT, spawn_params("b", false)),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert!(
        format!("{error:?}").contains("machine_unavailable"),
        "{error:?}"
    );
    fs::remove_file(rig.b().remote_fault()).unwrap();
    // B was told to drop the run it had started.
    tokio::time::timeout(
        T,
        poll_until(
            Duration::from_millis(25),
            || async {
                let runs = host_runs(&rig);
                (runs.len() == 1 && runs[0].1 == "cancelled").then_some(())
            },
            || "b kept the orphan".to_owned(),
        ),
    )
    .await
    .unwrap_or_else(|_| panic!("b kept the orphan: {:?}", host_runs(&rig)));
}

#[tokio::test]
async fn b_refuses_shell_checks_from_another_machine() {
    let rig = Rig::new(|_| committing_script()).await;
    let c = rig.client(rig.a(), &rig.repo).await;
    let marker = root(rig.b()).join("pwned");
    let mut params = spawn_params("b", false);
    params["checks"] = json!([format!("cmd:touch {}", marker.display())]);
    let error = tokio::time::timeout(T, c.call::<_, Value>(METHOD_SPAWN_AGENT, params))
        .await
        .expect("spawn_agent timed out")
        .expect_err("a shell check must be refused");
    assert!(
        format!("{error:?}").contains("remote_checks_refused"),
        "{error:?}"
    );
    assert!(host_runs(&rig).is_empty());
    assert!(!marker.exists());
}

#[tokio::test]
async fn a_branch_that_cannot_come_over_does_not_hold_the_run_back() {
    let rig = gated_rig(vec![]).await;
    fs::write(rig.b().remote_fault(), "bundle_fail").unwrap();
    let c = rig.client(rig.a(), &rig.repo).await;
    let r = call(&c, METHOD_SPAWN_AGENT, spawn_params("b", false)).await;
    let run = r["run_id"].as_str().unwrap().to_owned();
    wait_state(&c, &run, "running").await;
    rig.release();
    // The run ends here, with a visible reason why there is no branch, and B is told.
    let v = wait_state(&c, &run, "succeeded").await;
    let warned = events_of(&v, "progress")
        .into_iter()
        .any(|e| e["data"]["step"] == "branch" && e["data"]["status"] == "warning");
    assert!(warned, "no warning about the branch: {v}");
    wait_acked(&rig).await;
}

#[tokio::test]
async fn a_slow_first_spawn_is_asked_again_and_leaves_one_run() {
    let rig = Rig::new(|_| committing_script()).await;
    fs::write(rig.b().remote_fault(), "spawn_slow").unwrap();
    let c = rig.client(rig.a(), &rig.repo).await;
    let r = call(&c, METHOD_SPAWN_AGENT, spawn_params("b", false)).await;
    let run = r["run_id"].as_str().unwrap().to_owned();
    wait_state(&c, &run, "succeeded").await;
    assert_eq!(host_runs(&rig).len(), 1);
}

#[tokio::test]
async fn a_spawn_slower_than_every_try_leaves_no_run_running_on_b() {
    let rig = gated_rig(vec![]).await;
    fs::write(rig.b().remote_fault(), "spawn_slow_all").unwrap();
    let c = rig.client(rig.a(), &rig.repo).await;
    let error = tokio::time::timeout(
        T,
        c.call::<_, Value>(METHOD_SPAWN_AGENT, spawn_params("b", false)),
    )
    .await
    .expect("spawn_agent timed out")
    .expect_err("the host never answered in time");
    assert!(
        format!("{error:?}").contains("machine_unavailable"),
        "{error:?}"
    );
    fs::remove_file(rig.b().remote_fault()).unwrap();
    tokio::time::timeout(
        T,
        poll_until(
            Duration::from_millis(25),
            || async {
                let runs = host_runs(&rig);
                // The host always starts the run (its handler is only slow), so there is
                // exactly one, and it is cancelled.
                (runs.len() == 1 && runs[0].1 == "cancelled").then_some(())
            },
            || "b kept a running orphan".to_owned(),
        ),
    )
    .await
    .unwrap_or_else(|_| panic!("b kept an orphan: {:?}", host_runs(&rig)));
}

#[tokio::test]
async fn a_cancel_that_arrives_before_the_spawn_refuses_the_spawn() {
    let rig = Rig::new(|_| committing_script()).await;
    fs::write(rig.b().remote_fault(), "cancel_first").unwrap();
    let c = rig.client(rig.a(), &rig.repo).await;
    let error = tokio::time::timeout(
        T,
        c.call::<_, Value>(METHOD_SPAWN_AGENT, spawn_params("b", false)),
    )
    .await
    .expect("spawn_agent timed out")
    .expect_err("the spawn was cancelled first");
    assert!(
        format!("{error:?}").contains("remote_cancelled"),
        "{error:?}"
    );
    assert!(host_runs(&rig).is_empty());
}

#[tokio::test]
async fn a_restart_sweeps_what_a_stopped_mesh_left_in_the_transfer_directories() {
    let mut rig = Rig::new(|_| committing_script()).await;
    let c = rig.client(rig.a(), &rig.repo).await;
    let r = call(&c, METHOD_SPAWN_AGENT, spawn_params("b", false)).await;
    let run = r["run_id"].as_str().unwrap().to_owned();
    wait_state(&c, &run, "succeeded").await;
    let cache = cache_of(rig.b());
    let root = cache.parent().unwrap().to_owned();
    drop(c);
    rig.harness.machines[1].stop();
    let leftovers = [
        root.join("so-transfer/x.bundle"),
        root.join("so-outgoing/y.bundle"),
        cache.join("so-incoming/z.bundle"),
    ];
    for file in &leftovers {
        fs::create_dir_all(file.parent().unwrap()).unwrap();
        fs::write(file, "left over").unwrap();
    }
    // The Mesh is already enabled, so this is an ordinary restart.
    rig.harness.machines[1].start().unwrap();
    tokio::time::timeout(
        T,
        poll_until(
            Duration::from_millis(25),
            || async { leftovers.iter().all(|f| !f.exists()).then_some(()) },
            || "the leftovers were not swept".to_owned(),
        ),
    )
    .await
    .expect("the leftovers were not swept");
}

#[tokio::test]
async fn mesh_004_auto_uses_priority_and_remote_review() {
    let rig = Rig::new(|_| committing_script()).await;
    cli(rig.a(), &["machine", "set", "b", "priority", "3", "--json"]);
    tokio::time::timeout(
        T,
        poll_until(
            Duration::from_millis(50),
            || async {
                let rows = cli(rig.a(), &["machines", "--json"]);
                rows.as_array()?
                    .iter()
                    .any(|r| r["name"] == "b" && r["cap"].as_u64().is_some_and(|n| n > 0))
                    .then_some(())
            },
            || "B status".to_owned(),
        ),
    )
    .await
    .expect("B status");
    let client = rig.client(rig.a(), &rig.repo).await;
    let r = call(
        &client,
        METHOD_SPAWN_AGENT,
        json!({"prompt":"do the task","harness":"claude","review":true}),
    )
    .await;
    let id = r["run_id"].as_str().unwrap();
    wait_run(&client, id).await;
    let v = wait_state(&client, id, "pending_review").await;
    assert_eq!(v["machine"], "b");
    assert!(
        view(&client, id, true).await["diff"]
            .to_string()
            .contains("work.txt")
    );
}

#[tokio::test]
async fn mesh_004_redispatch_continues_from_commit_and_delivers_once() {
    let mut rig = Rig::with_members(
        |dir| gated_script(&dir.join("gate"), &[json!({"shell":COMMIT})]),
        true,
    )
    .await;
    let client = rig.client(rig.a(), &rig.repo).await;
    let start = call(
        &client,
        METHOD_SPAWN_AGENT,
        json!({"prompt":"do the task","machine":"b","harness":"claude"}),
    )
    .await;
    let id = start["run_id"].as_str().unwrap();
    tokio::time::timeout(
        T,
        poll_until(
            Duration::from_millis(80),
            || async {
                view(&client, id, true).await["diff"]
                    .to_string()
                    .contains("work.txt")
                    .then_some(())
            },
            || "checkpoint missing".to_owned(),
        ),
    )
    .await
    .unwrap();
    rig.harness.machines[1].stop();
    wait_run(&client, id).await;
    let result = view(&client, id, false).await;
    assert_eq!(result["machine"], "c", "{result}");
    assert_eq!(
        result["machine_attempts"],
        json!([{"machine":"b","outcome":"superseded"},{"machine":"c","outcome":"succeeded"}])
    );
    assert_eq!(result["state"], "succeeded");
    let events = open_store(&rig.a().paths())
        .list_events_by_run(id, 1000)
        .unwrap();
    assert_eq!(
        events
            .iter()
            .filter(|e| e.data["reason"] == "machine_unreachable")
            .count(),
        1
    );
    assert_eq!(
        events
            .iter()
            .filter(|e| e.event_type == so_core::EventType::RunFinished)
            .count(),
        1
    );
}
