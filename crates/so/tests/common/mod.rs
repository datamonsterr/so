#![allow(dead_code, unused_imports, clippy::unwrap_used)]

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

use assert_cmd::Command;
pub use so_testkit::CLAUDE_TRANSCRIPT as TRANSCRIPT;
pub use so_testkit::fake_harness;

/// Removes the variables that could point a child at the real user's files or services.
pub fn scrub(c: &mut Command) {
    for k in [
        "XDG_CONFIG_HOME",
        "XDG_DATA_HOME",
        "XDG_STATE_HOME",
        "XDG_CACHE_HOME",
        "XDG_RUNTIME_DIR",
        "CLAUDE_CONFIG_DIR",
        "CODEX_HOME",
        "SO_RUN_ID",
        "SO_RUN_TOKEN",
        "SO_MODELS_DEV_URL",
        "SO_DECIDER",
        "SO_CONFIG_DIR",
        "SO_LOG",
        "SO_SOCKET",
        "SUPERORCHESTRATOR_RUN_ID",
        "SUPERORCHESTRATOR_RUN_TOKEN",
        "SUPERORCHESTRATOR_MODELS_DEV_URL",
        "SUPERORCHESTRATOR_DECIDER",
        "CLOUDFLARE_ACCOUNT_ID",
        "CLOUDFLARE_API_TOKEN",
    ] {
        c.env_remove(k);
    }
}

pub struct Env {
    pub tmp: tempfile::TempDir,
    pub cfg: PathBuf,
    pub home: PathBuf,
    pub bin: PathBuf,
}

impl Env {
    pub fn new() -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let cfg = tmp.path().join("cfg");
        let home = tmp.path().join("home");
        let bin = tmp.path().join("bin");
        std::fs::create_dir_all(&home).unwrap();
        std::fs::create_dir_all(&bin).unwrap();
        Self {
            tmp,
            cfg,
            home,
            bin,
        }
    }

    /// An `so` command isolated from the real user environment.
    pub fn cmd(&self) -> Command {
        let mut c = Command::cargo_bin("so").unwrap();
        scrub(&mut c);
        c.arg("--config-dir")
            .arg(&self.cfg)
            .env("HOME", &self.home)
            .env("PATH", format!("{}:/usr/bin:/bin", self.bin.display()))
            .env("SUPERORCHESTRATOR_SOCKET", self.tmp.path().join("so.sock"))
            .env_remove("SUPERORCHESTRATOR_CONFIG_DIR")
            .env_remove("SUPERORCHESTRATOR_LOG")
            .env_remove("EDITOR")
            .env_remove("VISUAL");
        c
    }

    pub fn script(&self, name: &str, body: &str) -> PathBuf {
        let p = self.bin.join(name);
        so_testkit::write_executable(&p, &format!("#!/bin/sh\n{body}\n"));
        p
    }

    pub fn init(&self) {
        self.cmd().arg("init").assert().success();
    }

    pub fn store(&self) -> so_store::Store {
        so_testkit::open_store(&self.paths())
    }

    pub fn paths(&self) -> so_core::Paths {
        so_core::Paths::from_dir(self.cfg.clone())
    }
}

pub fn stdout(out: &assert_cmd::assert::Assert) -> String {
    String::from_utf8_lossy(&out.get_output().stdout).into_owned()
}

pub fn exists(p: &Path) -> bool {
    p.exists()
}

/// Script replaying the first recorded claude turn.
pub fn script() -> String {
    so_testkit::ok_script("go", &[])
}

pub fn add_account(e: &Env) {
    so_testkit::write_fake_account_in(
        e.tmp.path(),
        &e.paths(),
        &e.home,
        "claude-acc1",
        "claude",
        None,
        &script(),
        None,
        None,
    );
}

pub async fn cli(e: &Env, args: &[&str]) -> (String, bool) {
    let mut cmd = e.cmd();
    cmd.args(args);
    tokio::task::spawn_blocking(move || {
        let out = cmd.output().unwrap();
        if !out.status.success() {
            // Without this a failed call only shows up as a bare `assert!(ok)`.
            eprintln!(
                "cli {:?} failed ({}):\nstdout: {}\nstderr: {}",
                cmd.get_args().collect::<Vec<_>>(),
                out.status,
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr)
            );
        }
        (
            String::from_utf8_lossy(&out.stdout).into_owned(),
            out.status.success(),
        )
    })
    .await
    .unwrap()
}

/// An in-process supervisor for the CLI to talk to (it finds the socket through
/// `SUPERORCHESTRATOR_SOCKET`, which `Env::cmd` sets).
pub async fn start_supervisor(e: &Env) -> so_supervisor::SupervisorHandle {
    // The socket directory must be private.
    std::fs::set_permissions(e.tmp.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let host = so_accounts::HostEnv {
        home: e.home.clone(),
        path_var: Some("/usr/bin:/bin".into()),
        platform: so_core::Platform::current(),
    };
    let opts = so_supervisor::SupervisorOptions::new(
        e.paths(),
        so_core::Config::default(),
        e.tmp.path().join("so.sock"),
    )
    .with_host(host)
    .with_idle_exit(std::time::Duration::from_secs(600))
    .with_setup(so_supervisor::default_handlers);
    so_supervisor::Supervisor::start(opts).await.unwrap()
}
