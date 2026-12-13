//! Machine Status is local load sampled once per supervisor and pushed on Peer channels.
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use iroh::EndpointId;
use serde::{Deserialize, Serialize};
use so_core::{Config, Paths, proto::RpcError};

use super::{Mesh, invalid};
use crate::SupervisorState;

pub(super) const STALE_AFTER: Duration = Duration::from_secs(30);
pub(super) const METHOD: &str = "mesh_status";
pub(super) const HEARTBEAT: Duration = Duration::from_secs(10);
/// Production coalescing window for repeated changes.
pub(super) const DEFAULT_INTERVAL: Duration = Duration::from_secs(2);
/// A sender faster than this is rate limited. The sampler ticks every 250 ms.
pub(super) const MIN_RECEIVE_INTERVAL: Duration = Duration::from_millis(200);

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Status {
    pub runs_active: u32,
    pub runs_queued: u32,
    pub cap: u32,
    pub so_version: String,
    pub observed_at: i64,
}

impl Status {
    pub fn validate(&self) -> Result<(), RpcError> {
        if self.so_version.is_empty()
            || self.so_version.len() > 64
            || !self
                .so_version
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-' | b'+'))
            || self.observed_at <= 0
        {
            return Err(invalid("mesh_status_invalid"));
        }
        Ok(())
    }

    pub fn same_load(&self, previous: &Self) -> bool {
        self.runs_active == previous.runs_active
            && self.runs_queued == previous.runs_queued
            && self.cap == previous.cap
            && self.so_version == previous.so_version
    }
}

/// Minimum spacing between Status updates accepted from one member.
#[derive(Default)]
pub(super) struct RateLimit(Mutex<BTreeMap<EndpointId, Instant>>);

impl RateLimit {
    pub fn allow(&self, id: EndpointId, now: Instant) -> bool {
        let mut last = self.0.lock().unwrap_or_else(|err| err.into_inner());
        match last.get(&id) {
            Some(at) if now.saturating_duration_since(*at) < MIN_RECEIVE_INTERVAL => false,
            _ => {
                last.insert(id, now);
                true
            }
        }
    }

    pub fn retain(&self, keep: impl Fn(&EndpointId) -> bool) {
        self.0
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .retain(|id, _| keep(id));
    }
}

/// The configured cap, reloaded only when `config.toml` changes.
pub(super) type CapCache = Arc<Mutex<Option<((Option<SystemTime>, u64), u32)>>>;

fn cached_cap(cache: &CapCache, paths: &Paths, default: u32, on_load: impl FnOnce()) -> u32 {
    let file = std::fs::metadata(paths.config_toml()).ok();
    let key = (
        file.as_ref().and_then(|meta| meta.modified().ok()),
        file.as_ref().map_or(0, std::fs::Metadata::len),
    );
    let mut cached = cache.lock().unwrap_or_else(|err| err.into_inner());
    if let Some((cached_key, cap)) = *cached
        && cached_key == key
    {
        return cap;
    }
    on_load();
    let cap = Config::load(paths).map_or(default, |config| config.limits.global_cap);
    *cached = Some((key, cap));
    cap
}

impl Mesh {
    pub(super) async fn sample_status(&self, state: &SupervisorState) -> Result<Status, RpcError> {
        let paths = state.paths.clone();
        let default_cap = state.config.limits.global_cap;
        let so_version = self.hello().so_version;
        let cache = Arc::clone(&self.cap_cache);
        #[cfg(test)]
        let loads = Arc::clone(&self.cap_loads);
        state
            .db(move |store| {
                let (running, queued) = store.mesh_run_counts()?;
                let cap = cached_cap(&cache, &paths, default_cap, || {
                    #[cfg(test)]
                    loads.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                });
                Ok(Status {
                    runs_active: u32::try_from(running).unwrap_or(u32::MAX),
                    runs_queued: u32::try_from(queued).unwrap_or(u32::MAX),
                    cap,
                    so_version,
                    observed_at: chrono::Utc::now().timestamp(),
                })
            })
            .await
    }

    /// Publishes a sample, waking Status pushers only when the load changed.
    pub(super) fn publish_status(&self, sample: Status) {
        self.status.send_if_modified(|current| {
            if current.as_ref().is_some_and(|last| last.same_load(&sample)) {
                false
            } else {
                *current = Some(sample);
                true
            }
        });
    }

    pub(super) fn status_interval(&self) -> Duration {
        *self
            .status_interval
            .read()
            .unwrap_or_else(|err| err.into_inner())
    }

    /// Changes the window that coalesces repeated Status changes.
    #[cfg(test)]
    pub(super) fn set_status_interval(&self, interval: Duration) {
        *self
            .status_interval
            .write()
            .unwrap_or_else(|err| err.into_inner()) = interval;
    }

    pub(super) async fn status_now(&self) -> i64 {
        #[cfg(any(test, feature = "test-support"))]
        {
            let members = std::sync::Arc::clone(&self.members);
            if let Ok(now) = tokio::task::spawn_blocking(move || members.now()).await {
                return now;
            }
        }
        chrono::Utc::now().timestamp()
    }
}
