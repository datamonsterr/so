use std::io;
use std::path::{Path, PathBuf};
use std::time::Duration;

use tokio::io::{self as tokio_io, AsyncRead, AsyncWrite};
use tokio::net::windows::named_pipe::{ClientOptions, NamedPipeServer};
use windows_sys::Win32::Foundation::{ERROR_ACCESS_DENIED, ERROR_PIPE_BUSY};
use windows_sys::Win32::Storage::FileSystem::SECURITY_IDENTIFICATION;

use super::{Endpoint, win32};
use crate::error::{Result, SupervisorError};

const LOCAL_PIPE_PREFIX: &str = r"\\.\pipe\";
const BUSY_RETRY: Duration = Duration::from_millis(50);
const BUSY_TIMEOUT: Duration = Duration::from_secs(5);

/// A listener on the supervisor's local Windows named pipe.
pub struct Listener {
    pending: NamedPipeServer,
    path: PathBuf,
    sddl: String,
}

impl Listener {
    /// Creates the first instance with an owner-only ACL and reserves the pipe name.
    pub async fn bind(endpoint: &Endpoint) -> Result<Self> {
        let path = endpoint.as_path();
        validate_name(path)?;
        let sid = win32::current_user_sid()?;
        let sddl = format!("O:{sid}D:P(A;;GA;;;{sid})");
        match win32::create_pipe(path, &sddl, true) {
            Ok(pending) => Ok(Self {
                pending,
                path: path.to_path_buf(),
                sddl,
            }),
            Err(e) if e.raw_os_error() == Some(ERROR_ACCESS_DENIED as i32) => {
                Err(SupervisorError::SocketInUse(path.to_path_buf()))
            }
            Err(e) => Err(e.into()),
        }
    }

    /// Accepts a byte-stream connection and installs the next pipe instance before returning.
    pub async fn accept(
        &mut self,
    ) -> io::Result<(
        impl AsyncRead + Unpin + Send + use<>,
        impl AsyncWrite + Unpin + Send + use<>,
    )> {
        self.pending.connect().await?;
        let next = win32::create_pipe(&self.path, &self.sddl, false)?;
        let connected = std::mem::replace(&mut self.pending, next);
        Ok(tokio_io::split(connected))
    }

    /// Closes the listening pipe handle. Windows releases the name once all handles close.
    pub async fn close(self) {
        drop(self);
    }
}

/// Connects to a local pipe, retrying while every instance is busy.
pub async fn connect(
    endpoint: &Endpoint,
) -> io::Result<(
    impl AsyncRead + Unpin + Send + use<>,
    impl AsyncWrite + Unpin + Send + use<>,
)> {
    let path = endpoint.as_path();
    validate_name(path)?;
    let mut options = ClientOptions::new();
    // A named pipe can otherwise let its server impersonate the client.
    options.security_qos_flags(SECURITY_IDENTIFICATION);
    let client = tokio::time::timeout(BUSY_TIMEOUT, async {
        loop {
            match options.open(path.as_os_str()) {
                Err(e) if e.raw_os_error() == Some(ERROR_PIPE_BUSY as i32) => {
                    tokio::time::sleep(BUSY_RETRY).await;
                }
                other => return other,
            }
        }
    })
    .await
    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "supervisor pipe stayed busy"))??;
    win32::check_owner(&client)?;
    Ok(tokio_io::split(client))
}

fn validate_name(path: &Path) -> io::Result<()> {
    let local = path
        .to_str()
        .and_then(|name| name.split_at_checked(LOCAL_PIPE_PREFIX.len()));
    if local.is_some_and(|(prefix, name)| {
        prefix.eq_ignore_ascii_case(LOCAL_PIPE_PREFIX)
            && !name.is_empty()
            && !name.contains(['\\', '/', '\0'])
    }) {
        return Ok(());
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidInput,
        r"expected a local supervisor pipe name (\\.\pipe\name)",
    ))
}

pub(crate) fn is_listening(path: &Path) -> bool {
    validate_name(path).is_ok() && win32::is_listening(path)
}
