use std::io;
use std::os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};

use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::{UnixListener, UnixStream};

use super::Endpoint;
use crate::error::{Result, SupervisorError};

/// A listener on the supervisor's Unix socket.
pub struct Listener {
    inner: UnixListener,
    path: PathBuf,
}

impl Listener {
    /// Binds a 0600 socket in a private directory, replacing a stale socket if necessary.
    pub async fn bind(endpoint: &Endpoint) -> Result<Self> {
        let path = endpoint.as_path().to_path_buf();
        let bind_path = path.clone();
        let listener = tokio::task::spawn_blocking(move || bind_socket_std(&bind_path))
            .await
            .map_err(|e| io::Error::other(e.to_string()))??;
        Ok(Self {
            inner: UnixListener::from_std(listener)?,
            path,
        })
    }

    /// Accepts a byte-stream connection with separate read and write halves.
    pub async fn accept(
        &mut self,
    ) -> io::Result<(
        impl AsyncRead + Unpin + Send + use<>,
        impl AsyncWrite + Unpin + Send + use<>,
    )> {
        let (stream, _) = self.inner.accept().await?;
        Ok(stream.into_split())
    }

    /// Closes the listener and removes its socket file.
    pub async fn close(self) {
        drop(self.inner);
        if let Err(e) = tokio::fs::remove_file(&self.path).await {
            tracing::warn!(error = %e, "could not remove socket file");
        }
    }
}

/// Connects to the supervisor socket, returning separate read and write halves.
pub async fn connect(
    endpoint: &Endpoint,
) -> io::Result<(
    impl AsyncRead + Unpin + Send + use<>,
    impl AsyncWrite + Unpin + Send + use<>,
)> {
    Ok(UnixStream::connect(endpoint.as_path()).await?.into_split())
}

pub(crate) fn is_listening(path: &Path) -> bool {
    std::os::unix::net::UnixStream::connect(path).is_ok()
}

fn euid() -> u32 {
    rustix::process::geteuid().as_raw()
}

fn bind_socket_std(socket_path: &Path) -> Result<std::os::unix::net::UnixListener> {
    let dir = socket_path
        .parent()
        .filter(|d| !d.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    match std::fs::metadata(dir) {
        Ok(meta) => {
            if meta.uid() != euid() || meta.permissions().mode() & 0o077 != 0 {
                return Err(SupervisorError::InsecureSocketDir(dir.to_path_buf()));
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            std::fs::DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(dir)?;
        }
        Err(e) => return Err(e.into()),
    }
    // A stale socket from a dead supervisor can be removed, but a live listener must not be
    // overwritten.
    match std::fs::symlink_metadata(socket_path) {
        Ok(meta) if meta.file_type().is_socket() => {
            match std::os::unix::net::UnixStream::connect(socket_path) {
                Ok(_) => {
                    return Err(SupervisorError::SocketInUse(socket_path.to_path_buf()));
                }
                Err(e) if e.kind() == std::io::ErrorKind::ConnectionRefused => {
                    match std::fs::remove_file(socket_path) {
                        Ok(()) => {}
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                        Err(e) => return Err(e.into()),
                    }
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
        }
        Ok(_) => return Err(SupervisorError::NotASocket(socket_path.to_path_buf())),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e.into()),
    }
    let tmp = dir.join(format!(".s{}", std::process::id()));
    let _ = std::fs::remove_file(&tmp);
    let listener = std::os::unix::net::UnixListener::bind(&tmp)?;
    let finish = || -> std::io::Result<()> {
        listener.set_nonblocking(true)?;
        std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600))?;
        std::fs::rename(&tmp, socket_path)
    };
    if let Err(e) = finish() {
        let _ = std::fs::remove_file(&tmp);
        return Err(e.into());
    }
    Ok(listener)
}
