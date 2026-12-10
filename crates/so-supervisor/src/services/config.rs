//! Config and router levels inspection and updates (`/api/v1/config`, `/api/v1/levels`).

use serde_json::Value;
use so_core::config::Level;
use so_core::proto::{INTERNAL_ERROR, INVALID_PARAMS, RpcError};
use so_core::{Config, CoreError, Platform};

use crate::server::SupervisorState;
use crate::services::config_write_lock;
use crate::services::decider::{KeyView, process_key_view};

/// Snapshot of `config.toml` and derived metadata for the web API.
#[derive(Debug, Clone)]
pub struct ConfigSnapshot {
    pub config: Config,
    pub ui_token_set: bool,
    pub decider_key: KeyView,
    pub platform: &'static str,
    pub restart_required: bool,
}

/// Snapshot of router levels and instruction from `config.toml`.
#[derive(Debug, Clone)]
pub struct LevelsSnapshot {
    pub levels: Vec<Level>,
    pub routing_instruction: String,
    pub restart_required: bool,
}

fn core_err(e: CoreError) -> RpcError {
    match e {
        CoreError::InvalidAccountName(_)
        | CoreError::InvalidConfigKey(_)
        | CoreError::InvalidValue { .. }
        | CoreError::InvalidDuration(_)
        | CoreError::UnknownValue { .. }
        | CoreError::UnknownHarness(_) => RpcError::new(INVALID_PARAMS, e.to_string()),
        CoreError::Io { path, source } => {
            tracing::warn!(path = %path.display(), "filesystem error: {source}");
            RpcError::new(INTERNAL_ERROR, "a filesystem operation failed")
        }
        other => {
            let m = other.to_string();
            tracing::warn!("internal error: {m}");
            RpcError::new(INTERNAL_ERROR, m.lines().next().unwrap_or_default())
        }
    }
}

fn flatten(prefix: &str, v: &Value, out: &mut Vec<(String, Value)>) {
    match v {
        Value::Object(o) => {
            for (k, v) in o {
                let key = if prefix.is_empty() {
                    k.clone()
                } else {
                    format!("{prefix}.{k}")
                };
                flatten(&key, v, out);
            }
        }
        other => out.push((prefix.to_string(), other.clone())),
    }
}

/// A JSON leaf as the TOML text `Config::set` reads.
fn toml_text(key: &str, v: &Value) -> Result<String, RpcError> {
    let t = toml::Value::try_from(v)
        .map_err(|e| RpcError::new(INVALID_PARAMS, format!("`{key}`: {e}")))?;
    Ok(t.to_string())
}

/// Loads `config.toml` from disk and compares it to the live supervisor config.
pub fn get_config(state: &SupervisorState) -> Result<ConfigSnapshot, RpcError> {
    let disk = Config::load(&state.paths).map_err(core_err)?;
    let restart_required = disk != state.config;
    let ui_token_set = disk.ui.token.is_some();
    let decider_key = process_key_view(&disk.router.jev);
    let mut config = disk;
    config.ui.token = None;
    Ok(ConfigSnapshot {
        config,
        ui_token_set,
        decider_key,
        platform: match Platform::current() {
            Platform::MacOs => "macos",
            Platform::Linux => "linux",
        },
        restart_required,
    })
}

/// Applies a partial JSON config update to `config.toml` and refreshes the installed skill.
pub fn patch_config(state: &SupervisorState, body: Value) -> Result<ConfigSnapshot, RpcError> {
    if !body.is_object() {
        return Err(RpcError::new(INVALID_PARAMS, "expected a JSON object"));
    }
    let _guard = config_write_lock();
    let mut leaves = Vec::new();
    flatten("", &body, &mut leaves);
    let mut trial = Config::load(&state.paths).map_err(core_err)?;
    let mut sets = Vec::new();
    for (key, v) in leaves {
        if key == "ui.token" {
            return Err(RpcError::new(
                INVALID_PARAMS,
                "ui.token cannot be set over the API",
            ));
        }
        let text = toml_text(&key, &v)?;
        trial.set(&key, &text).map_err(core_err)?;
        sets.push((key, text));
    }
    let entries: Vec<(&str, &str)> = sets.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
    Config::set_many_in_file(&state.paths, &entries).map_err(core_err)?;
    crate::services::agents::refresh_skill(state);
    get_config(state)
}

/// Loads router levels and routing instruction from `config.toml`.
pub fn get_levels(state: &SupervisorState) -> Result<LevelsSnapshot, RpcError> {
    let disk = Config::load(&state.paths).map_err(core_err)?;
    Ok(LevelsSnapshot {
        restart_required: disk != state.config,
        levels: disk.router.levels,
        routing_instruction: disk.router.instruction,
    })
}

/// Replaces `router.levels` and `router.instruction` in `config.toml` atomically.
pub fn put_levels(
    state: &SupervisorState,
    levels: Vec<Level>,
    routing_instruction: String,
) -> Result<LevelsSnapshot, RpcError> {
    if levels.is_empty() {
        // `[]` would leave nothing routable and does not bring back the default tiers.
        return Err(RpcError::new(INVALID_PARAMS, "needs at least one level"));
    }
    let _guard = config_write_lock();
    let levels_toml = toml::Value::try_from(&levels)
        .map_err(|e| {
            tracing::warn!("internal error: {e}");
            RpcError::new(
                INTERNAL_ERROR,
                e.to_string().lines().next().unwrap_or_default(),
            )
        })?
        .to_string();
    let instruction = toml::Value::String(routing_instruction).to_string();
    Config::set_many_in_file(
        &state.paths,
        &[
            ("router.levels", levels_toml.as_str()),
            ("router.instruction", instruction.as_str()),
        ],
    )
    .map_err(core_err)?;
    crate::services::agents::refresh_skill(state);
    get_levels(state)
}
