//! Rank members from the local log and latest status samples.
use std::sync::Arc;

use super::{local::machine_rows, unavailable};
use crate::SupervisorState;
use so_core::proto::{RpcError, SpawnParams};
use so_router::machine::{Candidate, rank};

pub(crate) async fn targets(
    state: &Arc<SupervisorState>,
    p: &SpawnParams,
) -> Result<Vec<String>, RpcError> {
    let Some(mesh) = state.mesh.current() else {
        return Ok(Vec::new());
    };
    if let Some(account) = &p.account {
        // Do not infer a handoff from availability. A holder pin has exactly one target.
        return match mesh.members.account_snapshot(account.clone()).await {
            Ok(s) => s
                .names
                .get(&s.holder)
                .cloned()
                .map(|name| vec![name])
                .ok_or_else(|| unavailable("machine_unavailable")),
            Err(e) if e.code == so_core::proto::NOT_FOUND => Ok(Vec::new()),
            Err(e) => Err(e),
        };
    }
    let rows = machine_rows(state).await?;
    let members: Vec<_> = rows
        .into_iter()
        .filter(|r| r.status != "unreachable")
        .filter_map(|r| {
            Some(Candidate {
                name: r.name,
                local: r.is_self,
                priority: r.priority,
                enabled: r.enabled,
                stale: r.status == "stale",
                load: r.runs?.saturating_add(r.queued.unwrap_or_default()),
                cap: r.cap?,
            })
        })
        .collect();
    let config = router(state.paths.clone(), None).await?;
    let mut last = mesh.last_pick.lock().await;
    let choices = rank(
        &members,
        config.strategy.clone(),
        last.as_deref(),
        None,
        config.min_confidence,
    );
    if matches!(config.strategy, so_core::config::MeshStrategy::RoundRobin)
        && let Some(name) = choices.first()
    {
        *last = Some(name.clone());
    }
    Ok(choices)
}

/// The local operator owns this preference. Re-read it before dispatch so that
/// changes take effect without a supervisor restart.
pub(super) async fn router(
    paths: so_core::Paths,
    value: Option<String>,
) -> Result<so_core::config::MeshRouter, RpcError> {
    tokio::task::spawn_blocking(move || {
        use so_core::Config;
        match value {
            Some(setting) => Config::set_in_file(&paths, "mesh.router.strategy", &setting),
            None => Config::load(&paths),
        }
        .map(|cfg| cfg.mesh.router)
        .map_err(|_| unavailable("could not read or update machine strategy"))
    })
    .await
    .map_err(|_| unavailable("machine strategy unavailable"))?
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn mesh_002_machine_strategy_round_trips_and_refuses_invalid_values() {
        let dir = tempfile::tempdir().unwrap();
        let paths = so_core::Paths::from_dir(dir.path().to_owned());
        for value in ["agent", "decider", "round_robin", "fill_first"] {
            router(paths.clone(), Some(value.to_owned())).await.unwrap();
            let reloaded = router(paths.clone(), None).await.unwrap();
            assert_eq!(serde_json::json!(reloaded.strategy), value);
        }
        assert!(router(paths.clone(), Some("invalid".into())).await.is_err());
        assert_eq!(
            serde_json::json!(router(paths, None).await.unwrap().strategy),
            "fill_first"
        );
    }
}
