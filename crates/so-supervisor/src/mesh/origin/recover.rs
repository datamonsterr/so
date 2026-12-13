//! The mirror's single follower owns redispatch. It cannot consume old events while
//! replacing the remote cursor and always reloads that cursor before the next poll.
use super::*;
use so_core::config::MeshFailoverMode;
use std::collections::BTreeSet;

#[derive(Default)]
pub(super) struct Recovery {
    since: Option<Instant>,
    lost: BTreeSet<String>,
}

impl Recovery {
    pub(super) fn connected(&mut self) {
        self.since = None;
    }
    pub(super) async fn retry(&mut self, state: &Arc<SupervisorState>, id: &str) -> bool {
        let policy = &state.config.mesh.failover;
        if policy.mode == MeshFailoverMode::Wait {
            return false;
        }
        if self.since.get_or_insert_with(Instant::now).elapsed()
            < policy.unreachable_after.as_duration()
        {
            return false;
        }
        self.try_replace(state, id).await.unwrap_or(false)
    }
    async fn try_replace(&mut self, state: &Arc<SupervisorState>, id: &str) -> R<bool> {
        let runs = &state.runs;
        let Some(mesh) = state.mesh.current() else {
            return Ok(false);
        };
        let Some(old) = runs.remote_of(id).await? else {
            return Ok(false);
        };
        let lost_id = old
            .machine_id
            .parse::<EndpointId>()
            .map_err(|_| unavailable("machine_unavailable"))?;
        if mesh
            .members
            .list()
            .iter()
            .any(|(member, conn)| member.address.endpoint_id == lost_id && conn.is_some())
        {
            self.connected();
            return Ok(false);
        }
        let key = id.to_owned();
        let (row, route) = runs
            .db(move |s| Ok((s.get_run(&key)?, s.remote_policy(&key)?)))
            .await?;
        let (Some(row), Some(route)) = (row, route) else {
            return Ok(false);
        };
        if !matches!(
            row.state,
            RunState::Starting | RunState::Queued | RunState::Running
        ) {
            return Ok(false);
        }
        let Some(mut spawn) = serde_json::from_str::<Value>(&route)
            .ok()
            .and_then(|v| serde_json::from_value::<SpawnParams>(v["mesh_spawn"].clone()).ok())
        else {
            return Ok(false);
        };
        // A named account must not be used on an alternate machine.
        if spawn.account.is_some() {
            return Ok(false);
        }
        let (Some(dir), Some(repo_id), Some(mut base)) = (
            row.worktree_repo,
            old.repo_id.clone(),
            old.base_commit.clone(),
        ) else {
            return Ok(false);
        };
        let dir = PathBuf::from(dir);
        if let Some(branch) = &old.remote_branch {
            let reference = repo::remote_ref(&old.machine, branch);
            let path = dir.clone();
            if let Some(tip) = runs
                .blocking(move || repo::ref_tip(&path, &reference))
                .await?
            {
                base = tip;
            }
        }
        let key = id.to_owned();
        let prior = runs.db(move |s| s.prior_remote_attempts(&key)).await?;
        let targets = crate::mesh::routing::targets(state, &spawn).await?;
        let Some(name) = targets
            .into_iter()
            .find(|n| n != &old.machine && !self.lost.contains(n) && !is_local_machine(state, n))
        else {
            return Ok(false);
        };
        let next = member_id(&mesh, &name)?;
        if next == lost_id || prior.iter().any(|(_, host)| *host == next.to_string()) {
            return Ok(false);
        }
        let conn = connection(&mesh, next).await?;
        send_repo(state, &conn, &dir, &repo_id, &base).await?;
        spawn.prompt = Some(format!(
            "{}\n\nContinue from checkpoint {}. Earlier work may have been repeated. Inspect the checkout before continuing.",
            row.prompt.unwrap_or_default(),
            base
        ));
        let wire = SpawnWire {
            origin_run_id: id.to_owned(),
            origin_session_id: row.session_id.clone(),
            repo_id,
            base: base.clone(),
            spawn,
        };
        let reply = spawn_on(&mesh, next, &wire).await?;
        let new = RemoteRunRow {
            machine: name.clone(),
            machine_id: next.to_string(),
            remote_run_id: reply.run_id,
            ..old.clone()
        };
        let previous = old.clone();
        if !runs
            .db(move |s| s.replace_remote_attempt(&previous, &new))
            .await?
        {
            cancel_orphan(state, next, id.to_owned());
            return Ok(false);
        }
        self.lost.insert(old.machine.clone());
        self.connected();
        cancel_superseded(state, lost_id, id.to_owned());
        runs.emit(&row.session_id,Some(id),EventType::StateChanged,json!({
            "reason":"machine_unreachable","from":row.state,"to":row.state,
            "previous_machine":old.machine,"machine":name,"outcome":"superseded","checkpoint":base
        })).await;
        Ok(true)
    }
}
