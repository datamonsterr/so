//! Shared integration-test fixtures, fake-harness builders and helpers.

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::OnceLock;
use std::time::Duration;

use serde_json::{Value, json};
use so_core::Paths;
use so_core::config::Level;
use so_store::Store;
use tempfile::TempDir;

#[cfg(target_os = "linux")]
mod mesh;
#[cfg(target_os = "linux")]
pub use mesh::{
    MeshHarness, MeshMachine, assert_mesh_secrets_private, assert_mesh_secrets_private_all,
    insert_mesh_account_run, insert_mesh_run,
};

pub const CLAUDE_TRANSCRIPT: &str =
    include_str!("../../so-harness/tests/fixtures/claude/transcript.jsonl");

/// Generous safety-net timeout for integration test waits under heavy machine load.
pub const WAIT_TIMEOUT: Duration = Duration::from_secs(60);
pub const WAIT_TIMEOUT_MS: u64 = 60_000;

/// Polls `cond` at `interval` until it returns `Some(T)` or [`WAIT_TIMEOUT`] elapses,
/// panicking with `msg()` if the deadline is reached.
pub async fn poll_until<T, F, Fut>(
    interval: Duration,
    mut cond: F,
    msg: impl FnOnce() -> String,
) -> T
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Option<T>>,
{
    let deadline = tokio::time::Instant::now() + WAIT_TIMEOUT;
    loop {
        if let Some(v) = cond().await {
            return v;
        }
        assert!(tokio::time::Instant::now() < deadline, "{}", msg());
        tokio::time::sleep(interval).await;
    }
}

/// Builds a `test-support` binary of `so-harness` and returns the executable path Cargo
/// reports for it. Reading Cargo's JSON output is target-aware: integration tests can run
/// from a build directory (`target/debug/build/...`) or with a target directory unrelated
/// to `current_exe()`, so guessing the path from the running test is not reliable.
pub fn harness_bin(bin: &str) -> PathBuf {
    build_test_bin("so-harness", bin, &["--features", "test-support"])
}

/// Builds `so-test` with `test-support` enabled for Mesh integration tests and returns its path.
#[must_use]
pub fn mesh_bin() -> PathBuf {
    static BIN: std::sync::OnceLock<PathBuf> = std::sync::OnceLock::new();
    BIN.get_or_init(|| build_test_bin("so", "so-test", &["--features", "test-support"]))
        .clone()
}

fn build_test_bin(package: &str, bin: &str, args: &[&str]) -> PathBuf {
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".into());
    let out = Command::new(cargo)
        .args([
            "build",
            "-p",
            package,
            "--bin",
            bin,
            "--message-format=json",
        ])
        .args(args)
        .output()
        .expect("run cargo build for test-support binary");
    assert!(
        out.status.success(),
        "cargo build --bin {bin} failed:\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    for line in stdout.lines() {
        let Ok(msg) = serde_json::from_str::<Value>(line) else {
            continue;
        };
        if msg["reason"].as_str() != Some("compiler-artifact")
            || msg["target"]["name"].as_str() != Some(bin)
        {
            continue;
        }
        if let Some(exe) = msg["executable"].as_str() {
            let path = PathBuf::from(exe);
            assert!(
                path.exists(),
                "cargo reported {bin} at {} but it is missing",
                path.display()
            );
            return path;
        }
    }
    panic!("cargo build --bin {bin} reported no executable:\n{stdout}");
}

/// The scripted fake harness behind claude/agy accounts. Each test binary builds it once.
pub fn fake_harness() -> PathBuf {
    static PATH: OnceLock<PathBuf> = OnceLock::new();
    PATH.get_or_init(|| harness_bin("fake-harness")).clone()
}

/// The scripted fake Codex app-server, used by codex accounts on Linux.
pub fn fake_codex() -> PathBuf {
    static PATH: OnceLock<PathBuf> = OnceLock::new();
    PATH.get_or_init(|| harness_bin("fake-codex")).clone()
}

/// Lines of the first recorded claude turn (up to and including its `result`).
pub fn first_turn() -> Vec<Value> {
    let mut out = Vec::new();
    for line in CLAUDE_TRANSCRIPT.lines() {
        let v: Value = serde_json::from_str(line).expect("parse transcript line");
        if v["dir"] != "in" {
            continue;
        }
        let msg = v["msg"].clone();
        let last = msg["type"] == "result";
        out.push(msg);
        if last {
            break;
        }
    }
    out
}

pub fn script(steps: &[Value]) -> String {
    steps.iter().map(|s| format!("{s}\n")).collect()
}

pub fn stdout_steps(msgs: &[Value]) -> Vec<Value> {
    msgs.iter().map(|m| json!({"stdout": m})).collect()
}

pub fn expect_stdin(text: &str) -> Value {
    json!({"expect_stdin_contains": text})
}

/// A successful turn after `prompt` was read on stdin.
pub fn ok_script(prompt: &str, extra_before: &[Value]) -> String {
    let mut steps = vec![expect_stdin(prompt)];
    steps.extend_from_slice(extra_before);
    steps.extend(stdout_steps(&first_turn()));
    script(&steps)
}

pub fn result_msg(extra: Value) -> Value {
    let mut base = json!({
        "type": "result",
        "subtype": "success",
        "is_error": false,
        "result": "done",
        "session_id": "11111111-2222-7333-8444-555555555555",
        "total_cost_usd": 0.01,
        "usage": {"input_tokens": 3, "output_tokens": 4},
    });
    let extra_obj = extra.as_object().expect("extra must be a JSON object");
    base.as_object_mut()
        .expect("base is a JSON object")
        .extend(extra_obj.clone());
    base
}

pub fn init_msg() -> Value {
    json!({
        "type": "system",
        "subtype": "init",
        "session_id": "11111111-2222-7333-8444-555555555555"
    })
}

/// One level over the whole complexity range that lists `refs` (model refs, in preference
/// order). Assign it to `config.router.levels`.
pub fn levels(refs: &[&str]) -> Vec<Level> {
    vec![level("all", 0, 100, refs)]
}

/// A level spanning `min..=max` that lists `refs`.
pub fn level(name: &str, min: u8, max: u8, refs: &[&str]) -> Level {
    Level {
        name: name.into(),
        min,
        max,
        tier: None,
        models: refs
            .iter()
            .map(|r| r.parse().expect("valid model ref"))
            .collect(),
        families: std::collections::BTreeMap::new(),
    }
}

/// Writes an executable file (mode `0o755`) at `path`.
pub fn write_executable(path: &Path, content: &str) {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).expect("create script parent dir");
    }
    std::fs::write(path, content).expect("write executable");
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755))
        .expect("set executable permissions");
}

/// Opens the SQLite store at `paths.state_db()`.
pub fn open_store(paths: &Paths) -> Store {
    Store::open(paths.state_db()).expect("open state.db")
}

/// Writes an account TOML file and ensures its home directory exists.
pub fn write_account_toml_in(
    paths: &Paths,
    home: &Path,
    name: &str,
    harness: &str,
    binary: &Path,
    cap: Option<u32>,
) {
    let acct_home = home.join(format!(".{name}"));
    std::fs::create_dir_all(&acct_home).expect("create account home");
    std::fs::create_dir_all(paths.accounts_dir()).expect("create accounts dir");
    let mut toml = format!(
        "name = \"{name}\"\nharness = \"{harness}\"\nhome = \"{}\"\nbinary = \"{}\"\n",
        acct_home.display(),
        binary.display()
    );
    if let Some(cap) = cap {
        toml.push_str(&format!("cap = {cap}\n"));
    }
    std::fs::write(paths.account_file(name), toml).expect("write account toml");
}

/// Writes a wrapper script and account TOML backed by `fake-harness`.
#[allow(clippy::too_many_arguments)]
pub fn write_fake_account_in(
    work_dir: &Path,
    paths: &Paths,
    home: &Path,
    name: &str,
    harness: &str,
    cap: Option<u32>,
    first: &str,
    resume: Option<&str>,
    fork: Option<&str>,
) {
    let wrapper = work_dir.join(format!("{name}.sh"));
    let log = work_dir.join(format!("{name}.log"));
    let fake = fake_harness();
    let body = if resume.is_none() && fork.is_none() {
        let script_path = work_dir.join(format!("{name}.jsonl"));
        std::fs::write(&script_path, first).expect("write fake-harness script");
        format!(
            "#!/bin/sh\nexport FAKE_HARNESS_SCRIPT={}\nexport FAKE_HARNESS_LOG={}\nexec {} \"$@\"\n",
            script_path.display(),
            log.display(),
            fake.display()
        )
    } else {
        let write = |tag: &str, text: &str| {
            let p = work_dir.join(format!("{name}.{tag}.jsonl"));
            std::fs::write(&p, text).expect("write fake-harness script");
            p
        };
        let first_p = write("first", first);
        let resume_p = write("resume", resume.unwrap_or(first));
        let fork_p = write("fork", fork.unwrap_or(first));
        format!(
            "#!/bin/sh\nexport FAKE_HARNESS_LOG={}\nS={}\ncase \" $* \" in\n  *\" --fork-session \"*) S={};;\n  *\" --resume \"*) S={};;\nesac\nexport FAKE_HARNESS_SCRIPT=$S\nexec {} \"$@\"\n",
            log.display(),
            first_p.display(),
            fork_p.display(),
            resume_p.display(),
            fake.display()
        )
    };
    write_executable(&wrapper, &body);
    write_account_toml_in(paths, home, name, harness, &wrapper, cap);
}

/// Temporary isolated `Paths`, home directory, socket path and fake-harness builders.
pub struct TestEnv {
    pub dir: TempDir,
    pub paths: Paths,
    pub home: PathBuf,
    pub sock: PathBuf,
}

impl Default for TestEnv {
    fn default() -> Self {
        Self::new()
    }
}

impl TestEnv {
    pub fn new() -> Self {
        // Unix socket paths are limited to ~108 bytes, so stay under a short /tmp dir.
        let dir = tempfile::Builder::new()
            .prefix("so-")
            .tempdir_in("/tmp")
            .expect("create /tmp/so-* tempdir");
        let cfg = dir.path().join("cfg");
        let home = dir.path().join("home");
        std::fs::create_dir_all(&cfg).expect("create cfg dir");
        std::fs::create_dir_all(&home).expect("create home dir");
        let sock = dir.path().join("run/s.sock");
        Self {
            paths: Paths::from_dir(cfg),
            home,
            sock,
            dir,
        }
    }

    pub fn store(&self) -> Store {
        open_store(&self.paths)
    }

    /// Writes an account TOML file and ensures its home directory exists.
    pub fn write_account_toml(&self, name: &str, harness: &str, binary: &Path, cap: Option<u32>) {
        write_account_toml_in(&self.paths, &self.home, name, harness, binary, cap);
    }

    /// Writes an account backed by `fake-harness` replaying `first`, or `resume` when
    /// invoked with `--resume`, or `fork` when invoked with `--fork-session`.
    pub fn write_fake_account(
        &self,
        name: &str,
        harness: &str,
        cap: Option<u32>,
        first: &str,
        resume: Option<&str>,
        fork: Option<&str>,
    ) {
        write_fake_account_in(
            self.dir.path(),
            &self.paths,
            &self.home,
            name,
            harness,
            cap,
            first,
            resume,
            fork,
        );
    }

    /// An executable script that exits 0, written into the test dir. Stand-in binaries
    /// for accounts whose runs only need to start (`/bin/true` is not portable).
    pub fn noop_binary(&self, name: &str) -> PathBuf {
        let path = self.dir.path().join(format!("{name}-noop.sh"));
        write_executable(&path, "#!/bin/sh\nexit 0\n");
        path
    }

    /// Where the fake harness of `name` records each launch (argv and stdin lines).
    pub fn launch_log(&self, name: &str) -> PathBuf {
        self.dir.path().join(format!("{name}.log"))
    }

    /// The complete JSON lines of the launch log; a partial trailing line (the fake
    /// harness may still be writing) is ignored.
    pub fn log_records(&self, name: &str) -> Vec<Value> {
        let text = std::fs::read_to_string(self.launch_log(name)).unwrap_or_default();
        let complete = match text.rfind('\n') {
            Some(i) => &text[..=i],
            None => "",
        };
        complete
            .lines()
            .filter_map(|l| serde_json::from_str::<Value>(l).ok())
            .collect()
    }

    /// The `argv` of every launch of the account's harness, oldest first.
    pub fn launches(&self, name: &str) -> Vec<Vec<String>> {
        self.log_records(name)
            .into_iter()
            .filter_map(|v| {
                v["argv"].as_array().map(|a| {
                    a.iter()
                        .filter_map(|x| x.as_str().map(String::from))
                        .collect()
                })
            })
            .collect()
    }

    /// Every line the fake harness of `name` read from its stdin (prompts and messages).
    pub fn stdin_lines(&self, name: &str) -> Vec<String> {
        self.log_records(name)
            .into_iter()
            .filter_map(|v| v["stdin"].as_str().map(String::from))
            .collect()
    }

    /// The recorded launches of an account grouped as `(argv, stdin lines)` per launch.
    pub fn launch_transcripts(&self, name: &str) -> Vec<(Vec<String>, Vec<String>)> {
        let mut out: Vec<(Vec<String>, Vec<String>)> = Vec::new();
        for v in self.log_records(name) {
            if let Some(a) = v["argv"].as_array() {
                let argv = a
                    .iter()
                    .filter_map(|s| s.as_str().map(String::from))
                    .collect();
                out.push((argv, Vec::new()));
            } else if let Some(s) = v["stdin"].as_str()
                && let Some(last) = out.last_mut()
            {
                last.1.push(s.to_string());
            }
        }
        out
    }

    /// Polls (bounded) until the fake harness of `name` has read at least `min` stdin
    /// lines, then returns them.
    pub async fn wait_stdin_lines(&self, name: &str, min: usize) -> Vec<String> {
        poll_until(
            Duration::from_millis(25),
            || async {
                let said = self.stdin_lines(name);
                (said.len() >= min).then_some(said)
            },
            || {
                format!(
                    "{name} never read {min} stdin line(s) within {WAIT_TIMEOUT:?}: {:?}",
                    self.stdin_lines(name)
                )
            },
        )
        .await
    }

    pub fn set_enabled(&self, name: &str, enabled: bool) {
        let path = self.paths.account_file(name);
        let text = std::fs::read_to_string(&path).expect("read account file");
        let text: String = text
            .lines()
            .filter(|l| !l.starts_with("enabled"))
            .map(|l| format!("{l}\n"))
            .collect();
        std::fs::write(path, format!("{text}enabled = {enabled}\n")).expect("write account file");
    }
}
