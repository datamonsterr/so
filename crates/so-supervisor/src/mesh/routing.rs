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
    let config = &state.config.mesh.router;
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
