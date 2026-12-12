use std::fs::OpenOptions;
use std::io;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use so_core::{Config, Paths, config::valid_machine_name, fsutil::create_private_dirs};
use tempfile::TempDir;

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
            .env("SO_LOG", "debug")
            .env("TOKIO_WORKER_THREADS", "2");
        cmd
    }

    pub fn log_path(&self) -> PathBuf {
        self.dir.join("supervisor.log")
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
    let so = crate::build_test_bin("so", "so", &[]);
    let mut mesh = MeshHarness::new(&so, &["a", "b", "c"])?;
    for machine in &mut mesh.machines {
        Config::set_in_file(&machine.paths(), "mesh.enabled", "true").map_err(io::Error::other)?;
        machine.start()?;
        assert!(machine.paths().state_db().is_file());
        assert!(machine.paths().config_dir.join("mesh/secret.key").is_file());
        assert!(machine.log_path().is_file());
    }
    Ok(())
}
