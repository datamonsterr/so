//! Operations shared by the CLI and the web API, so neither duplicates the other.

pub mod accounts;
pub mod agents;
pub mod clairic;
pub mod config;
pub mod decider;
pub mod insights;
pub mod models;
pub mod runs;
pub mod sessions;
pub(crate) mod system_one;
pub(crate) mod system_one_keys;
pub mod usage;
pub mod workflows;
pub mod worktrees;

use std::path::Path;

use so_core::CoreError;
use so_core::proto::{INTERNAL_ERROR, INVALID_PARAMS, RpcError};

/// Serializes supervisor transactions that update config.toml and associated files.
pub fn config_write_lock() -> std::sync::MutexGuard<'static, ()> {
    static LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
    LOCK.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Logs the filesystem path and returns an opaque internal [`RpcError`].
pub(crate) fn io_err(path: &Path, source: &std::io::Error) -> RpcError {
    tracing::warn!(path = %path.display(), "filesystem error: {source}");
    RpcError::new(INTERNAL_ERROR, "a filesystem operation failed")
}

/// Maps a [`CoreError`] to an [`RpcError`], keeping filesystem paths out of the message.
pub(crate) fn core_err(e: CoreError) -> RpcError {
    match e {
        CoreError::InvalidAccountName(_)
        | CoreError::InvalidConfigKey(_)
        | CoreError::InvalidValue { .. }
        | CoreError::InvalidDuration(_)
        | CoreError::UnknownValue { .. }
        | CoreError::UnknownHarness(_) => RpcError::new(INVALID_PARAMS, e.to_string()),
        CoreError::Io { path, source } => io_err(&path, &source),
        other => {
            let m = other.to_string();
            tracing::warn!("internal error: {m}");
            RpcError::new(INTERNAL_ERROR, m.lines().next().unwrap_or_default())
        }
    }
}
