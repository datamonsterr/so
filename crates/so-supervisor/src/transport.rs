//! The local byte-stream transport for supervisor JSON-RPC.

use std::path::{Path, PathBuf};

#[cfg(unix)]
use so_core::Paths;

#[cfg(unix)]
mod unix;
#[cfg(windows)]
mod win32;
#[cfg(windows)]
mod windows;

#[cfg(unix)]
pub use self::unix::{Listener, connect};
#[cfg(windows)]
pub use self::windows::{Listener, connect};

#[cfg(unix)]
pub(crate) use self::unix::is_listening;
#[cfg(windows)]
pub(crate) use self::windows::is_listening;

/// A local Unix socket path or, on Windows, a local `\\.\pipe\…` name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Endpoint(PathBuf);

impl Endpoint {
    /// Uses an explicit local transport address.
    pub fn new(address: impl Into<PathBuf>) -> Self {
        Self(address.into())
    }

    /// Resolves the supervisor's bind address from the process environment.
    pub fn for_listener() -> so_core::Result<Self> {
        #[cfg(unix)]
        let address = Paths::socket_path()?;
        #[cfg(windows)]
        let address = so_core::paths::pipe_name(win32::current_user_sid)?;
        Ok(Self(address))
    }

    /// Resolves the client's connect address, including the live legacy fallback on Unix.
    pub fn for_client() -> so_core::Result<Self> {
        #[cfg(unix)]
        let address = Paths::client_socket_path().map(Self);
        #[cfg(windows)]
        let address = Self::for_listener();
        address
    }

    /// Borrows the address in the form accepted by the path-based supervisor client APIs.
    pub fn as_path(&self) -> &Path {
        &self.0
    }

    /// Returns the owned address.
    pub fn into_path(self) -> PathBuf {
        self.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
    use tokio::time::{Duration, timeout};

    const TEST_TIMEOUT: Duration = Duration::from_secs(10);

    async fn echo((mut rd, mut wr): (impl AsyncRead + Unpin, impl AsyncWrite + Unpin)) {
        let frame = rd.read_u8().await.unwrap();
        wr.write_u8(frame).await.unwrap();
        assert_eq!(rd.read_u8().await.unwrap(), 0);
    }

    async fn exchange(endpoint: &Endpoint, frame: u8) {
        let (mut rd, mut wr) = connect(endpoint).await.unwrap();
        wr.write_u8(frame).await.unwrap();
        assert_eq!(rd.read_u8().await.unwrap(), frame);
        // Keep the server handle open until the client receives its echo.
        wr.write_u8(0).await.unwrap();
    }

    async fn round_trip(listener: &mut Listener, endpoint: &Endpoint, frame: u8) {
        timeout(TEST_TIMEOUT, async {
            tokio::join!(
                async { echo(listener.accept().await.unwrap()).await },
                exchange(endpoint, frame)
            );
        })
        .await
        .unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn unix_socket_round_trip() {
        let dir = tempfile::tempdir_in("/tmp").unwrap();
        let endpoint = Endpoint::new(dir.path().join("private/sock"));
        let mut listener = Listener::bind(&endpoint).await.unwrap();
        round_trip(&mut listener, &endpoint, 42).await;
        listener.close().await;
        assert!(!endpoint.as_path().exists());
    }

    #[cfg(unix)]
    #[test]
    fn unix_socket_resolution_preserves_environment_precedence() {
        use so_core::Platform;
        use so_core::paths::{client_socket_path_with, socket_path_with};

        let dir = tempfile::tempdir().unwrap();
        let runtime = |key: &str| {
            (key == "XDG_RUNTIME_DIR").then(|| dir.path().to_string_lossy().into_owned())
        };
        let expected = dir.path().join("so.sock");
        assert_eq!(
            socket_path_with(&runtime, Platform::Linux).unwrap(),
            expected
        );
        assert_eq!(
            client_socket_path_with(&runtime, Platform::Linux).unwrap(),
            expected
        );

        let overrides = |key: &str| match key {
            "SO_SOCKET" => Some("/primary/sock".into()),
            "SUPERORCHESTRATOR_SOCKET" => Some("/legacy/sock".into()),
            _ => runtime(key),
        };
        let expected = Path::new("/primary/sock");
        assert_eq!(
            socket_path_with(&overrides, Platform::Linux).unwrap(),
            expected
        );
        assert_eq!(
            client_socket_path_with(&overrides, Platform::Linux).unwrap(),
            expected
        );
    }

    #[cfg(windows)]
    fn test_pipe() -> Endpoint {
        let mut random = [0u8; 16];
        getrandom::fill(&mut random).unwrap();
        let id = u128::from_le_bytes(random);
        Endpoint::new(format!(r"\\.\pipe\so-test-{id:032x}"))
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_pipe_handles_sequential_and_concurrent_clients() {
        use crate::SupervisorError;

        let endpoint = test_pipe();
        let mut listener = Listener::bind(&endpoint).await.unwrap();
        assert!(matches!(
            Listener::bind(&endpoint).await,
            Err(SupervisorError::SocketInUse(_))
        ));
        round_trip(&mut listener, &endpoint, 1).await;
        round_trip(&mut listener, &endpoint, 2).await;
        assert!(matches!(
            Listener::bind(&endpoint).await,
            Err(SupervisorError::SocketInUse(_))
        ));

        timeout(TEST_TIMEOUT, async {
            let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
            let first_client = async {
                let (mut rd, mut wr) = connect(&endpoint).await.unwrap();
                ready_tx.send(()).unwrap();
                wr.write_u8(3).await.unwrap();
                assert_eq!(rd.read_u8().await.unwrap(), 3);
                wr.write_u8(0).await.unwrap();
            };
            let second_client = async {
                // Occupy the only pending instance before trying the second open.
                ready_rx.await.unwrap();
                exchange(&endpoint, 4).await;
            };
            let accept_two = async {
                tokio::time::sleep(Duration::from_millis(100)).await;
                let first = listener.accept().await.unwrap();
                let second = listener.accept().await.unwrap();
                tokio::join!(echo(first), echo(second));
            };
            tokio::join!(first_client, second_client, accept_two);
        })
        .await
        .unwrap();
        listener.close().await;
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_pipe_supervisor_client_hello_and_status() {
        use so_core::Config;
        use so_core::proto::{METHOD_STATUS, StatusResult};

        use crate::{Supervisor, SupervisorClient, SupervisorOptions, default_handlers};

        let dir = tempfile::tempdir().unwrap();
        let endpoint = test_pipe();
        let cwd = dir.path().to_string_lossy();
        let opts = SupervisorOptions::new(
            so_core::Paths::from_dir(dir.path().join("config")),
            Config::default(),
            endpoint.clone().into_path(),
        )
        .with_setup(default_handlers);

        timeout(TEST_TIMEOUT, async {
            let missing = connect(&endpoint).await.err().unwrap();
            assert_eq!(missing.kind(), std::io::ErrorKind::NotFound);

            // Exercise the same missing-pipe polling and hello sequence used by external clients.
            let (server_tx, server_rx) = tokio::sync::oneshot::channel();
            let mut start = Some((opts, server_tx));
            let (client, hello) = SupervisorClient::connect_or_spawn_hello(
                endpoint.as_path(),
                || {
                    let (opts, server_tx) = start.take().expect("supervisor already started");
                    tokio::spawn(async move {
                        let _ = server_tx.send(Supervisor::start(opts).await);
                    });
                    Ok(())
                },
                "transport-test",
                &cwd,
                None,
                None,
            )
            .await
            .unwrap();
            let supervisor = server_rx.await.unwrap().unwrap();
            assert!(!hello.session_id.is_empty());
            let status: StatusResult = client.call(METHOD_STATUS, &()).await.unwrap();
            assert_eq!(status.pid, std::process::id());
            assert_eq!(status.sessions, 1);
            drop(client);
            supervisor.shutdown().await;
        })
        .await
        .unwrap();
    }
}
