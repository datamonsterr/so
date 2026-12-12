use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::duration::HumanDuration;

#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct Machine {
    pub name: Option<String>,
}

pub fn valid_machine_name(name: &str) -> bool {
    name.len() <= 32
        && name.starts_with(|c: char| c.is_ascii_lowercase())
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct Mesh {
    pub enabled: bool,
    pub relay: String,
    pub repo_cache: String,
    pub router: MeshRouter,
    pub failover: MeshFailover,
}

impl Default for Mesh {
    fn default() -> Self {
        Self {
            enabled: false,
            relay: "default".into(),
            repo_cache: "~/.cache/so/repos".into(),
            router: MeshRouter::default(),
            failover: MeshFailover::default(),
        }
    }
}

impl Mesh {
    pub(super) fn validate(&self, machine: &Machine) -> Result<(), String> {
        if machine
            .name
            .as_deref()
            .is_some_and(|name| !valid_machine_name(name))
        {
            return Err("machine.name must match ^[a-z][a-z0-9-]{0,31}$".into());
        }
        if !matches!(self.relay.as_str(), "default" | "none")
            && !url::Url::parse(&self.relay).is_ok_and(|url| {
                url.scheme() == "https"
                    && url.host().is_some()
                    && url.username().is_empty()
                    && url.password().is_none()
            })
        {
            return Err("mesh.relay must be default, none or an HTTPS relay URL".into());
        }
        if !(0.0..=1.0).contains(&self.router.min_confidence) {
            return Err("mesh.router.min_confidence must be between 0 and 1".into());
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum MeshStrategy {
    #[default]
    FillFirst,
    RoundRobin,
    Agent,
    Decider,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct MeshRouter {
    pub strategy: MeshStrategy,
    pub instruction: Option<String>,
    pub min_confidence: f64,
}

impl Default for MeshRouter {
    fn default() -> Self {
        Self {
            strategy: MeshStrategy::default(),
            instruction: None,
            min_confidence: 0.5,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum MeshFailoverMode {
    #[default]
    Redispatch,
    Wait,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct MeshFailover {
    pub mode: MeshFailoverMode,
    pub unreachable_after: HumanDuration,
}

impl Default for MeshFailover {
    fn default() -> Self {
        Self {
            mode: MeshFailoverMode::default(),
            unreachable_after: HumanDuration::from_secs(600),
        }
    }
}
