use std::fs::OpenOptions;
use std::io;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use so_core::{Config, Paths, config::valid_machine_name, fsutil::create_private_dirs};
use tempfile::TempDir;

/// Checks the live database and WAL, decoded event payloads, invites file, and captured output.
#[allow(clippy::unwrap_used)]
pub fn assert_mesh_secrets_private(paths: &Paths, log: &[u8], link: &str) {
    assert_mesh_secrets_private_all(paths, log, Some(link), None, &[]);
}

/// Like [`assert_mesh_secrets_private`], also scanning for a Mesh Invite code and extra keys.
#[allow(clippy::unwrap_used)]
pub fn assert_mesh_secrets_private_all(
    paths: &Paths,
    log: &[u8],
    link: Option<&str>,
    code: Option<&str>,
    extra: &[&[u8]],
) {
    use data_encoding::{BASE32_NOPAD, HEXLOWER, HEXUPPER};
    let key = std::fs::read(paths.config_dir.join("mesh/secret.key")).unwrap();
    let token = std::fs::read_to_string(paths.operator_token()).unwrap();
    let mut secrets = vec![token.trim().as_bytes().to_vec()];
    let mut raw_secrets: Vec<Vec<u8>> = vec![key];
    if let Some(link) = link {
        secrets.push(link.as_bytes().to_vec());
        let ticket = BASE32_NOPAD
            .decode(link.strip_prefix("so://join/").unwrap().as_bytes())
            .unwrap();
        let ticket: serde_json::Value = serde_json::from_slice(&ticket).unwrap();
        let invite_secret: Vec<u8> = serde_json::from_value(ticket["secret"].clone()).unwrap();
        raw_secrets.push(invite_secret);
    }
    if let Some(code) = code {
        secrets.push(code.as_bytes().to_vec());
        secrets.push(code.to_ascii_uppercase().into_bytes());
        if let Some((_, words)) = code.split_once('-') {
            secrets.push(words.as_bytes().to_vec());
        }
        raw_secrets.push(code.as_bytes().to_vec());
    }
    for bytes in extra {
        raw_secrets.push(bytes.to_vec());
    }
    for secret in &raw_secrets {
        secrets.extend([
            secret.clone(),
            BASE32_NOPAD.encode(secret).into_bytes(),
            BASE32_NOPAD
                .encode(secret)
                .to_ascii_lowercase()
                .into_bytes(),
            HEXLOWER.encode(secret).into_bytes(),
            HEXUPPER.encode(secret).into_bytes(),
            serde_json::to_vec(secret).unwrap(),
            format!("{secret:?}").into_bytes(),
        ]);
    }
    let assert_private = |label: &str, bytes: &[u8]| {
        for secret in &secrets {
            assert!(!secret.is_empty());
            assert!(
                !bytes
                    .windows(secret.len())
                    .any(|candidate| candidate == secret),
                "Mesh secret leaked into {label}"
            );
        }
    };
    assert_private("logs", log);
    let invites = paths.config_dir.join("mesh/invites.toml");
    match std::fs::read(&invites) {
        Ok(bytes) => assert_private("invites file", &bytes),
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(err) => panic!("could not read invites file: {err}"),
    }
    let db = paths.state_db();
    assert_private("database", &std::fs::read(&db).unwrap());
    match std::fs::read(db.with_file_name("state.db-wal")) {
        Ok(wal) => assert_private("database WAL", &wal),
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(err) => panic!("could not read test WAL: {err}"),
    }
    let store = so_store::Store::open(&db).unwrap();
    let events = store
        .query_events(&so_store::EventQuery {
            limit: usize::MAX >> 1,
            ..Default::default()
        })
        .unwrap();
    for event in events {
        assert_private(
            "persisted event payload",
            &serde_json::to_vec(&event.data).unwrap(),
        );
    }
}

/// Inserts a run row the way so-store does, so the Machine's published load changes.
#[allow(clippy::unwrap_used)]
pub fn insert_mesh_run(paths: &Paths, id: &str, state: so_core::RunState) {
    let store = so_store::Store::open(paths.state_db()).unwrap();
    let now = chrono::Utc::now();
    let session = format!("session-{id}");
    store
        .insert_session(&so_store::SessionRow {
            id: session.clone(),
            kind: so_core::SessionKind::Orchestrator,
            client: "test".into(),
            cwd: None,
            account: None,
            pid: None,
            started_at: now,
            ended_at: None,
            status: "active".into(),
        })
        .unwrap();
    store
        .insert_run(&so_store::RunRow {
            id: id.into(),
            session_id: session,
            parent_run_id: None,
            depth: 0,
            name: Some(id.into()),
            agent: None,
            choice_id: None,
            harness: so_core::Harness::Codex,
            account: None,
            model: None,
            effort: None,
            cwd: None,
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
            created_at: now,
            started_at: None,
            finished_at: None,
            isolation: so_core::Isolation::None,
            max_turns: None,
            worktree_base: None,
            worktree_repo: None,
            timeout_ms: None,
        })
        .unwrap();
}

/// Inserts a run of `account` in `state`, so the account counts as in use.
#[allow(clippy::unwrap_used)]
pub fn insert_mesh_account_run(paths: &Paths, id: &str, account: &str, state: so_core::RunState) {
    insert_mesh_run(paths, id, state);
    so_store::Store::open(paths.state_db())
        .unwrap()
        .patch_run(
            id,
            &so_store::RunPatch {
                account: Some(Some(account.to_owned())),
                ..Default::default()
            },
        )
        .unwrap();
}

/// Starts isolated supervisors with real iroh endpoints restricted to loopback.
pub struct MeshHarness {
    pub machines: Vec<MeshMachine>,
    _root: TempDir,
}

impl MeshHarness {
    pub fn new(so: &Path, names: &[&str]) -> io::Result<Self> {
        // Use a short path even when the invoking run has a long TMPDIR.
        let root = tempfile::Builder::new()
            .prefix("so-mesh-")
            .tempdir_in("/tmp")?;
        create_private_dirs(&root.path().join("discovery"))?;
        let mut machines = Vec::new();
        for name in names {
            if !valid_machine_name(name) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "invalid Machine name",
                ));
            }
            let dir = root.path().join(name);
            std::fs::create_dir(&dir)?;
            for name in ["home", "run", "config", "data", "state", "cache"] {
                create_private_dirs(&dir.join(name))?;
            }
            let machine = MeshMachine {
                so: so.to_owned(),
                dir,
                child: None,
            };
            Config::set_many_in_file(
                &machine.paths(),
                &[("machine.name", name), ("mesh.relay", "none")],
            )
            .map_err(io::Error::other)?;
            machines.push(machine);
        }
        Ok(Self {
            machines,
            _root: root,
        })
    }
}

pub struct MeshMachine {
    so: PathBuf,
    dir: PathBuf,
    child: Option<Child>,
}

impl MeshMachine {
    pub fn paths(&self) -> Paths {
        Paths::from_dir(self.dir.join("config/so"))
    }

    pub fn socket(&self) -> PathBuf {
        self.dir.join("run/so.sock")
    }

    pub fn command(&self) -> Command {
        let mut cmd = Command::new(&self.so);
        cmd.current_dir(self.dir.join("home"))
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .env("HOME", self.dir.join("home"))
            .env("XDG_RUNTIME_DIR", self.dir.join("run"))
            .env("XDG_CONFIG_HOME", self.dir.join("config"))
            .env("XDG_DATA_HOME", self.dir.join("data"))
            .env("XDG_STATE_HOME", self.dir.join("state"))
            .env("XDG_CACHE_HOME", self.dir.join("cache"))
            .env("SO_MESH_LOOPBACK", "1")
            .env("SO_MESH_TEST_PEER_GATE", self.peer_gate())
            .env("SO_MESH_TEST_CLOCK", self.clock_file())
            .env("SO_MESH_TEST_MOVE_FAULT", self.move_fault())
            .env("SO_MESH_TEST_REMOTE_FAULT", self.remote_fault())
            .env("SO_MESH_TEST_FAST_STATUS", "1")
            .env("SO_MESH_TEST_DISCOVERY", self.discovery_dir())
            .env("SO_LOG", "debug")
            .env("TOKIO_WORKER_THREADS", "2");
        let capture = self.dir.join("peer-account-history.jsonl");
        if capture.is_file() {
            cmd.env("SO_MESH_TEST_ACCOUNT_HISTORY", capture);
        }
        cmd
    }

    pub fn log_path(&self) -> PathBuf {
        self.dir.join("supervisor.log")
    }

    pub fn peer_gate(&self) -> PathBuf {
        self.dir.join("peer-gate")
    }

    /// A file naming a fault (`mid_transfer` or `after_install`) for the next account move.
    pub fn move_fault(&self) -> PathBuf {
        self.dir.join("move-fault")
    }

    pub fn remote_fault(&self) -> PathBuf {
        self.dir.join("remote-fault")
    }

    pub fn clock_file(&self) -> PathBuf {
        self.dir.join("mesh-clock")
    }

    pub fn discovery_dir(&self) -> PathBuf {
        self.dir
            .parent()
            .expect("machine dir has harness root")
            .join("discovery")
    }

    pub fn start(&mut self) -> io::Result<()> {
        self.stop();
        let log = OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.log_path())?;
        let mut child = self
            .command()
            .args(["daemon", "--foreground"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(log)
            .spawn()?;
        let ready = self.wait_ready(&mut child);
        self.child = Some(child);
        if ready.is_err() {
            self.stop();
        }
        ready
    }

    fn wait_ready(&self, child: &mut Child) -> io::Result<()> {
        let deadline = Instant::now() + crate::WAIT_TIMEOUT;
        while UnixStream::connect(self.socket()).is_err() {
            if child.try_wait()?.is_some() || Instant::now() >= deadline {
                return Err(io::Error::other(format!(
                    "supervisor failed to start. See {}",
                    self.log_path().display()
                )));
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        Ok(())
    }

    pub fn stop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

impl Drop for MeshMachine {
    fn drop(&mut self) {
        self.stop();
    }
}

#[cfg(test)]
#[test]
fn mesh_harness_starts_isolated_supervisors() -> io::Result<()> {
    let so = crate::mesh_bin();
    let mut mesh = MeshHarness::new(&so, &["a", "b", "c"])?;
    for machine in &mut mesh.machines {
        Config::set_in_file(&machine.paths(), "mesh.enabled", "true").map_err(io::Error::other)?;
        machine.start()?;
        let out = machine.command().args(["machines", "--json"]).output()?;
        assert!(out.status.success());
        assert!(machine.paths().state_db().is_file());
        assert!(machine.paths().config_dir.join("mesh/secret.key").is_file());
        assert!(machine.log_path().is_file());
    }
    Ok(())
}
