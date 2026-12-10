#![allow(dead_code, unused_imports, clippy::unwrap_used)]
//! Shared setup for the supervisor integration tests: the scripted fake harness behind
//! claude accounts, an in-process supervisor and a real git repository.

use std::ops::{Deref, DerefMut};
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde_json::{Value, json};
use so_accounts::HostEnv;
use so_core::proto::{
    METHOD_GET_RUN, METHOD_SPAWN_AGENT, METHOD_WAIT_AGENT, RunRef, RunView, SpawnParams,
    SpawnResult, WaitParams, WaitResult,
};
use so_core::{Config, Harness, Paths, Platform, RunState, SessionKind, new_id};
use so_store::{RunRow, SessionRow, Store};
use so_supervisor::{
    ClientError, Supervisor, SupervisorClient, SupervisorHandle, SupervisorOptions,
    default_handlers,
};
pub use so_testkit::CLAUDE_TRANSCRIPT as TRANSCRIPT;
pub use so_testkit::{
    TestEnv, WAIT_TIMEOUT, WAIT_TIMEOUT_MS, fake_codex, fake_harness, first_turn, init_msg, level,
    levels, poll_until, result_msg, script, stdout_steps,
};

pub const PROMPT: &str = "do the task";

/// A successful turn after the prompt was read.
pub fn ok_script(extra_before: &[Value]) -> String {
    so_testkit::ok_script(PROMPT, extra_before)
}

/// A run that reads the prompt and then waits to be cancelled.
pub fn idle_script() -> String {
    script(&[
        so_testkit::expect_stdin(PROMPT),
        json!({"stdout": first_turn()[0]}),
    ])
}

pub struct Env {
    inner: TestEnv,
    pub repo: PathBuf,
    pub config: Config,
}

impl Deref for Env {
    type Target = TestEnv;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl DerefMut for Env {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.inner
    }
}

pub fn git(dir: &Path, args: &[&str]) -> String {
    let out = so_supervisor::runs::worktree::git_command(dir)
        .args(args)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

impl Env {
    pub fn new() -> Env {
        let inner = TestEnv::new();
        let repo = inner.dir.path().join("repo");
        std::fs::create_dir_all(&repo).unwrap();
        git(&repo, &["init", "-q", "-b", "main"]);
        git(&repo, &["config", "user.email", "t@example.com"]);
        git(&repo, &["config", "user.name", "t"]);
        std::fs::write(repo.join("a.txt"), "a").unwrap();
        git(&repo, &["add", "."]);
        git(&repo, &["commit", "-q", "-m", "init"]);
        let mut config = Config::default();
        config.router.clef.key_file = inner
            .dir
            .path()
            .join("no-cloudflare.env")
            .to_string_lossy()
            .into_owned();
        // The supervisor strips its children's environment. Under `cargo llvm-cov` the
        // instrumented fake harness would then write `default_*.profraw` into its cwd
        // (the run worktree) and dirty it, so pass the profile path through.
        config.accounts.pass_env = vec!["LLVM_PROFILE_FILE".into()];
        config.report.key_file = inner
            .dir
            .path()
            .join("no-cloudflare.env")
            .display()
            .to_string();
        Env {
            inner,
            repo,
            config,
        }
    }

    /// A claude account whose binary replays `script`.
    pub fn account(&self, name: &str, cap: u32, script_text: &str) {
        self.account_of(name, "claude", cap, script_text);
    }

    /// An agy account (with its `.gemini` dir) whose binary replays `script`. Linux only:
    /// macOS allows one agy account (ADR-0005, SPEC 6.4).
    #[cfg(target_os = "linux")]
    pub fn agy_account(&self, name: &str, cap: u32, script_text: &str) {
        std::fs::create_dir_all(self.home.join(format!(".{name}")).join(".gemini")).unwrap();
        self.account_of(name, "agy", cap, script_text);
    }

    pub fn account_of(&self, name: &str, harness: &str, cap: u32, script_text: &str) {
        self.inner
            .write_fake_account(name, harness, Some(cap), script_text, None, None);
    }

    /// A claude account with optional separate scripts for `--resume` and `--fork-session`.
    pub fn account_resumable(
        &self,
        name: &str,
        cap: u32,
        first: &str,
        resume: Option<&str>,
        fork: Option<&str>,
    ) {
        self.inner
            .write_fake_account(name, "claude", Some(cap), first, resume, fork);
    }

    /// An account of `harness` whose binary is the executable `binary`.
    pub fn account_with_binary(&self, name: &str, harness: &str, cap: u32, binary: &Path) {
        self.inner
            .write_account_toml(name, harness, binary, Some(cap));
    }

    pub async fn start(&self) -> SupervisorHandle {
        self.start_reaping(Duration::from_secs(30)).await
    }

    /// Like [`Env::start`], ending dead interactive sessions every `reap`.
    pub async fn start_reaping(&self, reap: Duration) -> SupervisorHandle {
        let host = HostEnv {
            home: self.home.clone(),
            path_var: Some("/usr/bin:/bin".into()),
            platform: Platform::current(),
        };
        let opts =
            SupervisorOptions::new(self.paths.clone(), self.config.clone(), self.sock.clone())
                .with_idle_exit(Duration::from_secs(600))
                .with_reap_interval(reap)
                .with_lock_wait(Duration::ZERO)
                .with_host(host)
                .with_setup(default_handlers);
        Supervisor::start(opts).await.unwrap()
    }

    pub async fn client(&self, h: &SupervisorHandle) -> SupervisorClient {
        let c = SupervisorClient::connect(h.socket_path()).await.unwrap();
        c.hello("test", self.repo.to_str().unwrap(), None, None)
            .await
            .unwrap();
        c
    }

    pub async fn inspect_client(&self, h: &SupervisorHandle) -> SupervisorClient {
        let c = SupervisorClient::connect(h.socket_path()).await.unwrap();
        c.hello_inspect("test-operator", self.repo.to_str().unwrap(), None)
            .await
            .unwrap();
        c
    }

    pub fn spawn_params(&self, account: &str) -> SpawnParams {
        SpawnParams {
            prompt: Some(PROMPT.into()),
            harness: Some("claude".into()),
            account: Some(account.into()),
            cwd: Some(self.repo.to_str().unwrap().into()),
            ..SpawnParams::default()
        }
    }
}

pub async fn spawn(c: &SupervisorClient, p: SpawnParams) -> SpawnResult {
    c.call(METHOD_SPAWN_AGENT, p).await.unwrap()
}

pub async fn wait_for(c: &SupervisorClient, run: &str) -> WaitResult {
    c.call(
        METHOD_WAIT_AGENT,
        WaitParams {
            runs: vec![run.into()],
            timeout_ms: Some(WAIT_TIMEOUT_MS),
            include_progress: true,
            verbose: false,
        },
    )
    .await
    .unwrap()
}

pub async fn view(c: &SupervisorClient, run: &str) -> RunView {
    c.call(METHOD_GET_RUN, RunRef { run: run.into() })
        .await
        .unwrap()
}

pub async fn wait_state(c: &SupervisorClient, run: &str, want: RunState) -> RunView {
    poll_until(
        Duration::from_millis(25),
        || async {
            let v = view(c, run).await;
            (v.state == want).then_some(v)
        },
        || format!("run {run} never reached {want} within {WAIT_TIMEOUT:?}"),
    )
    .await
}

pub fn types(v: &RunView) -> Vec<&'static str> {
    v.recent_events
        .iter()
        .map(|e| e.event_type.as_str())
        .collect()
}

pub fn rpc_code(e: ClientError) -> i64 {
    match e {
        ClientError::Rpc(r) => r.code,
        other => panic!("expected rpc error, got {other:?}"),
    }
}

/// A session with one run of the given depth and state, written straight to the store.
pub fn insert_session_and_run(store: &Store, depth: i64, state: RunState) -> RunRow {
    insert_session_and_run_in(store, depth, state, &std::env::current_dir().unwrap())
}

pub fn insert_session_and_run_in(store: &Store, depth: i64, state: RunState, cwd: &Path) -> RunRow {
    let session = SessionRow {
        id: new_id(),
        kind: SessionKind::Orchestrator,
        client: "t".into(),
        cwd: None,
        account: None,
        pid: None,
        started_at: chrono::Utc::now(),
        ended_at: None,
        status: "active".into(),
    };
    store.insert_session(&session).unwrap();
    let row = RunRow {
        id: new_id(),
        session_id: session.id,
        parent_run_id: None,
        depth,
        name: None,
        agent: None,
        choice_id: None,
        harness: Harness::Claude,
        account: None,
        model: None,
        effort: None,
        cwd: Some(cwd.to_string_lossy().into_owned()),
        worktree_path: None,
        branch: None,
        native_session_id: None,
        state,
        review: false,
        output_schema: None,
        result_json: None,
        checkpoints_json: None,
        report_json: None,
        error_kind: None,
        prompt: None,
        isolation: so_core::Isolation::None,
        max_turns: None,
        worktree_base: None,
        worktree_repo: None,
        timeout_ms: None,
        created_at: chrono::Utc::now(),
        started_at: None,
        finished_at: None,
    };
    store.insert_run(&row).unwrap();
    row
}

/// Gives a manually inserted fixture the identity a real enqueue would create.
pub fn seed_run_identity(store: &Store, paths: &Paths, run: &str) {
    // Hash independently of production code to check the persisted SHA-256 contract.
    use sha2::{Digest, Sha256};
    let dir = paths.run_dir(run);
    std::fs::create_dir_all(&dir).unwrap();
    let token = "test-only-run-token";
    std::fs::write(dir.join("rpc-token"), token).unwrap();
    store
        .set_run_token_hash(run, &Sha256::digest(token.as_bytes()))
        .unwrap();
}

/// Authenticates a test run, using its real spawn token where available.
pub async fn hello_run(
    c: &SupervisorClient,
    store: &Store,
    paths: &Paths,
    run: &str,
) -> so_core::proto::HelloResult {
    // Hash independently of production code to check the persisted SHA-256 contract.
    use sha2::{Digest, Sha256};
    let token =
        std::fs::read_to_string(paths.run_dir(run).join("rpc-token")).unwrap_or_else(|_| {
            assert!(
                store.get_run_token_hash(run).unwrap().is_none(),
                "spawn token file must exist"
            );
            let token = "test-only-run-token".to_string();
            store
                .set_run_token_hash(run, &Sha256::digest(token.as_bytes()))
                .unwrap();
            token
        });
    c.call(
        "hello",
        json!({"client": "subagent-test", "cwd": "/", "run_id": run, "run_token": token}),
    )
    .await
    .unwrap()
}
