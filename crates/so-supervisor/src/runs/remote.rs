//! Remote runs on the origin Machine (SPEC 22.6): mirrored run rows, applying a Machine's
//! events to them exactly once, and finishing them with the Machine's result.
//!
//! A mirrored run is an ordinary row in `runs` that no harness backs: the Machine that runs it
//! owns it, and its events, state and result are copied here. The queue never starts it
//! (it is inserted past `queued`), and a restart does not fail it (`adopt` keeps it).

use std::path::PathBuf;
use std::sync::{Arc, Weak};

use chrono::Utc;
use serde_json::{Value, json};
use so_core::proto::{INVALID_REQUEST, UNAVAILABLE};
use so_core::{ErrorKind, Event, EventType, MessageKind, RunState, new_id};
use so_store::{ApplyRemote, MessageRow, RemoteRunRow, RunRow};

use super::lifecycle::Outcome;
use super::{R, RunManager, RunRt, lock, rpc};
use crate::server::SupervisorState;

/// What the origin still has to ask the Machine after applying a batch.
#[derive(Debug, Default)]
pub(crate) struct Pending {
    /// Mirrored runs the Machine has finished: `(local id, Machine's id)`.
    pub finished: Vec<(String, String)>,
    /// Mirrored runs at the review gate whose result the origin does not have yet.
    pub gated: Vec<(String, String)>,
}

/// A run the Machine reports in the tree: its id and state.
pub(crate) type TreeState = (String, RunState);

impl RunManager {
    /// Remembers the supervisor, so a mirrored run can reach the Mesh.
    pub(crate) fn connect_supervisor(&self, state: Weak<SupervisorState>) {
        let _ = self.inner.supervisor.set(state);
    }

    pub(crate) fn supervisor(&self) -> Option<Arc<SupervisorState>> {
        self.inner.supervisor.get().and_then(Weak::upgrade)
    }

    /// `mesh.repo_cache` with `~` expanded.
    pub(crate) fn repo_cache_root(&self) -> R<PathBuf> {
        let template = self.config().mesh.repo_cache.clone();
        match self.host() {
            Some(host) => host
                .expand(&template)
                .map_err(|e| rpc(UNAVAILABLE, e.to_string())),
            None => Ok(PathBuf::from(template)),
        }
    }

    /// The mirror information of `run_id`, `None` for a run this Machine runs itself.
    pub(crate) async fn remote_of(&self, run_id: &str) -> R<Option<RemoteRunRow>> {
        let id = run_id.to_string();
        self.db(move |s| s.get_remote_run(&id)).await
    }

    /// Records a run the Machine started. It is `starting` (never `queued`, so the queue
    /// leaves it alone) until the Machine says more.
    pub(crate) async fn insert_mirror(
        &self,
        row: RunRow,
        remote: RemoteRunRow,
        policy: Option<String>,
    ) -> R<()> {
        debug_assert_eq!(row.state, RunState::Starting);
        lock(&self.inner.runs).insert(row.id.clone(), RunRt::default());
        let id = row.id.clone();
        let result = self
            .db(move |s| s.insert_remote_with_policy(&row, &remote, policy.as_deref()))
            .await;
        if result.is_err() {
            lock(&self.inner.runs).remove(&id);
        }
        result
    }

    /// Keeps a restarted supervisor's mirrored run in the registry, so `wait_agent` waits for
    /// it until the Machine's result is applied.
    pub(crate) fn adopt_mirror(&self, run_id: &str) {
        lock(&self.inner.runs).insert(run_id.to_string(), RunRt::default());
    }

    /// Whether a follower is not yet running for `run_id`; marks it as running when so.
    pub(crate) fn claim_follower(&self, run_id: &str) -> bool {
        lock(&self.inner.followers).insert(run_id.to_string())
    }

    /// The lock that serialises the branch fetches of the mirrored run `run_id`.
    pub(crate) fn branch_fetch_lock(&self, run_id: &str) -> Arc<tokio::sync::Mutex<()>> {
        Arc::clone(
            lock(&self.inner.branch_fetches)
                .entry(run_id.to_owned())
                .or_default(),
        )
    }

    pub(crate) fn release_follower(&self, run_id: &str) {
        lock(&self.inner.followers).remove(run_id);
        lock(&self.inner.branch_fetches).remove(run_id);
    }

    /// Applies one batch of a root run's events and the states of its tree, exactly once:
    /// an event at or below the cursor is skipped, and the cursor moves with the event.
    pub(crate) async fn apply_remote_batch(
        &self,
        root: &str,
        events: Vec<(u64, Event)>,
        tree: &[TreeState],
    ) -> R<Pending> {
        let mut publish = Vec::new();
        for (seq, event) in events {
            if let Some(stored) = self.apply_remote_event(root, seq, event).await? {
                publish.push(stored);
            }
        }
        let pending = self.sync_remote_states(root, tree).await?;
        // Subscribers hear of an event only once the states it implies are in the store.
        for event in publish {
            self.inner.bus.publish(&event);
        }
        Ok(pending)
    }

    /// The Machine's run id `remote` as a run of this Machine.
    async fn mirror_of(&self, machine_id: &str, remote: &str) -> R<Option<RemoteRunRow>> {
        let (machine_id, remote) = (machine_id.to_string(), remote.to_string());
        self.db(move |s| s.get_remote_run_by_remote(&machine_id, &remote))
            .await
    }

    async fn apply_remote_event(&self, root: &str, seq: u64, event: Event) -> R<Option<Event>> {
        let root_id = root.to_string();
        let Some(root_remote) = self.db(move |s| s.get_remote_run(&root_id)).await? else {
            return Err(rpc(INVALID_REQUEST, "not a mirrored run"));
        };
        let stored_through = |applied: ApplyRemote| matches!(applied, ApplyRemote::Applied(_));
        let skip = |this: &Self, root: &str| {
            let (root, this) = (root.to_string(), this.clone());
            async move {
                this.db(move |s| s.apply_remote_event(&root, seq, None, None))
                    .await
            }
        };
        let Some(remote_id) = event.run_id.clone() else {
            skip(self, root).await?;
            return Ok(None);
        };
        // Events the origin writes itself, from its own view of the run.
        let terminal_state = event.event_type == EventType::StateChanged
            && event.data["to"]
                .as_str()
                .and_then(|s| s.parse::<RunState>().ok())
                .is_some_and(|s| s.is_terminal());
        if matches!(
            event.event_type,
            EventType::RunFinished
                | EventType::WorktreeCreated
                | EventType::WorktreeRemoved
                | EventType::ReviewAccepted
        ) || terminal_state
        {
            // A new run still gets its row from its `run_queued`; these never do.
            skip(self, root).await?;
            return Ok(None);
        }
        // The origin wrote the root's own `run_queued` when it sent the run.
        if event.event_type == EventType::RunQueued && remote_id == root_remote.remote_run_id {
            skip(self, root).await?;
            return Ok(None);
        }
        let mut mirror = self.mirror_of(&root_remote.machine_id, &remote_id).await?;
        if mirror.is_none() && event.event_type == EventType::RunQueued {
            mirror = self.insert_mirror_child(&root_remote, &event).await?;
        }
        let Some(mirror) = mirror else {
            tracing::warn!(root, remote_id, "event of a run that is not mirrored");
            skip(self, root).await?;
            return Ok(None);
        };
        let local_row = {
            let id = mirror.run_id.clone();
            self.db(move |s| s.get_run(&id))
                .await?
                .ok_or_else(|| rpc(INVALID_REQUEST, "mirrored run missing"))?
        };
        let mut data = event.data.clone();
        self.remap_ids(&root_remote, &mut data).await?;
        if let Some(object) = data.as_object_mut() {
            object.insert("machine".into(), json!(root_remote.machine));
            object.insert("remote_seq".into(), json!(seq));
        }
        let message = self
            .remote_message(&local_row, event.event_type, &data)
            .await;
        let stored = Event {
            id: new_id(),
            session_id: local_row.session_id.clone(),
            run_id: Some(local_row.id.clone()),
            ts: event.ts,
            event_type: event.event_type,
            data,
        };
        let applied = {
            let (root, event, message) = (root.to_string(), stored.clone(), message.clone());
            self.db(move |s| s.apply_remote_event(&root, seq, Some(&event), message.as_ref()))
                .await?
        };
        if message.is_some() && stored_through(applied) {
            self.inner.msg_tick.send_modify(|n| *n += 1);
        }
        Ok(matches!(applied, ApplyRemote::Applied(_)).then_some(stored))
    }

    /// Ids the Machine used that the origin knows under another id (`to`, `from`, ...).
    async fn remap_ids(&self, root: &RemoteRunRow, data: &mut Value) -> R<()> {
        let Some(object) = data.as_object_mut() else {
            return Ok(());
        };
        for key in ["to", "from", "parent_run", "run"] {
            let Some(remote) = object.get(key).and_then(Value::as_str).map(str::to_owned) else {
                continue;
            };
            if let Some(mirror) = self.mirror_of(&root.machine_id, &remote).await? {
                object.insert(key.into(), json!(mirror.run_id));
            }
        }
        Ok(())
    }

    /// What a Machine's event says to the parent as a message: progress and questions.
    async fn remote_message(
        &self,
        run: &RunRow,
        kind: EventType,
        data: &Value,
    ) -> Option<MessageRow> {
        let (kind, body) = match kind {
            EventType::Progress => {
                let step = data["step"].as_str()?;
                let status = data["status"].as_str()?;
                let body = match data["note"].as_str() {
                    Some(note) => format!("{step}: {status} ({note})"),
                    None => format!("{step}: {status}"),
                };
                (MessageKind::Progress, body)
            }
            EventType::QuestionAsked => {
                let question = data["question"].as_str()?;
                let body = match data["options"].as_array() {
                    Some(options) if !options.is_empty() => {
                        let options: Vec<&str> = options.iter().filter_map(Value::as_str).collect();
                        format!("{question}\nOptions: {}", options.join(" | "))
                    }
                    _ => question.to_owned(),
                };
                (MessageKind::Question, body)
            }
            _ => return None,
        };
        Some(MessageRow {
            id: new_id(),
            session_id: run.session_id.clone(),
            from_run: Some(run.id.clone()),
            to_run: run.parent_run_id.clone(),
            kind,
            body,
            created_at: Utc::now(),
            read_at: None,
        })
    }

    /// A run the Machine's run spawned: its `run_queued` event tells what the row needs.
    async fn insert_mirror_child(
        &self,
        root: &RemoteRunRow,
        queued: &Event,
    ) -> R<Option<RemoteRunRow>> {
        let Some(remote_id) = queued.run_id.clone() else {
            return Ok(None);
        };
        let root_id = root.run_id.clone();
        let Some(root_row) = self.db(move |s| s.get_run(&root_id)).await? else {
            return Ok(None);
        };
        let data = &queued.data;
        let parent = match data["parent_run"].as_str() {
            Some(p) => self
                .mirror_of(&root.machine_id, p)
                .await?
                .map(|m| m.run_id)
                .unwrap_or_else(|| root.run_id.clone()),
            None => root.run_id.clone(),
        };
        let harness = data["harness"]
            .as_str()
            .and_then(|h| h.parse().ok())
            .unwrap_or(root_row.harness);
        let row = RunRow {
            id: new_id(),
            session_id: root_row.session_id.clone(),
            parent_run_id: Some(parent),
            depth: data["depth"]
                .as_i64()
                .map_or(root_row.depth + 1, |d| root_row.depth + d.max(1)),
            name: data["name"].as_str().map(str::to_owned),
            agent: None,
            choice_id: None,
            harness,
            account: None,
            model: None,
            effort: None,
            cwd: root_row.cwd.clone(),
            worktree_path: None,
            branch: None,
            native_session_id: None,
            state: RunState::Starting,
            review: false,
            output_schema: None,
            result_json: None,
            checkpoints_json: None,
            report_json: None,
            error_kind: None,
            prompt: None,
            created_at: queued.ts,
            started_at: None,
            finished_at: None,
            isolation: so_core::Isolation::None,
            max_turns: None,
            worktree_base: None,
            worktree_repo: None,
            timeout_ms: None,
        };
        let remote = RemoteRunRow {
            run_id: row.id.clone(),
            machine: root.machine.clone(),
            machine_id: root.machine_id.clone(),
            remote_run_id: remote_id.clone(),
            root_run_id: Some(root.run_id.clone()),
            repo_id: None,
            base_commit: None,
            remote_branch: None,
            remote_seq: 0,
            join_command: None,
            join_cwd: None,
        };
        // A restart can replay the event: the child is then already there.
        if let Some(existing) = self.mirror_of(&root.machine_id, &remote_id).await? {
            return Ok(Some(existing));
        }
        self.insert_mirror(row, remote.clone(), None).await?;
        Ok(Some(remote))
    }

    /// Moves the mirrored runs of a tree to the states the Machine reports. Runs that are
    /// finished there are returned: their result is fetched and applied next.
    async fn sync_remote_states(&self, root: &str, tree: &[TreeState]) -> R<Pending> {
        let mut pending = Pending::default();
        let root_id = root.to_string();
        let Some(root_remote) = self.db(move |s| s.get_remote_run(&root_id)).await? else {
            return Ok(pending);
        };
        for (remote_id, target) in tree {
            let Some(mirror) = self.mirror_of(&root_remote.machine_id, remote_id).await? else {
                continue;
            };
            let id = mirror.run_id.clone();
            let Some(row) = self.db(move |s| s.get_run(&id)).await? else {
                continue;
            };
            if row.state.is_terminal() {
                continue;
            }
            if target.is_terminal() {
                pending.finished.push((row.id, remote_id.clone()));
                continue;
            }
            if *target == RunState::PendingReview && row.result_json.is_none() {
                pending.gated.push((row.id.clone(), remote_id.clone()));
            }
            self.mirror_to(&row, *target).await;
        }
        Ok(pending)
    }

    /// `row.state -> target`, through `running` when the transition is not direct. A
    /// transition the store refuses is left: the next report tries again.
    async fn mirror_to(&self, row: &RunRow, target: RunState) {
        let mut from = row.state;
        if from == target || matches!(target, RunState::Queued | RunState::Starting) {
            return;
        }
        let mut path = Vec::new();
        if !from.can_transition(target) {
            path.push(RunState::Running);
        }
        path.push(target);
        for next in path {
            if from == next {
                continue;
            }
            let (id, f) = (row.id.clone(), from);
            if self
                .db_raw(move |s| s.update_run_state(&id, f, next))
                .await
                .is_err()
            {
                return;
            }
            from = next;
        }
    }

    /// Ends a mirrored run with what the Machine reports. Idempotent: a run that already
    /// ended stays as it is.
    pub(crate) async fn finish_mirror(
        &self,
        run_id: &str,
        state: RunState,
        result_json: Option<String>,
        report_json: Option<String>,
        error_kind: Option<ErrorKind>,
    ) -> bool {
        let id = run_id.to_string();
        let Ok(Some(row)) = self.db(move |s| s.get_run(&id)).await else {
            return false;
        };
        if row.state.is_terminal() || !state.is_terminal() {
            return false;
        }
        if let Some(report) = report_json {
            let id = run_id.to_string();
            let _ = self.db(move |s| s.set_run_report(&id, &report)).await;
        }
        if matches!(row.state, RunState::Starting | RunState::Queued) {
            self.mirror_to(&row, RunState::Running).await;
        }
        let mut outcome = Outcome::cancelled();
        outcome.to = state;
        outcome.result_json = result_json;
        outcome.error_kind = error_kind;
        outcome.reason = None;
        self.finish(run_id, outcome).await
    }

    /// Stores the result the Machine reports at the review gate.
    pub(crate) async fn store_gate_result(
        &self,
        run_id: &str,
        result_json: Option<String>,
        report_json: Option<String>,
    ) {
        let id = run_id.to_string();
        let _ = self
            .db(move |s| {
                if let Some(report) = report_json {
                    s.set_run_report(&id, &report)?;
                }
                if let Some(result) = result_json {
                    s.patch_run(
                        &id,
                        &so_store::RunPatch {
                            result_json: Some(Some(result)),
                            ..Default::default()
                        },
                    )?;
                }
                Ok(())
            })
            .await;
    }

    /// Removes the finished run's worktree and branch on the host once the origin has the
    /// work. The commits live on in the origin's `refs/so/remote`.
    pub(crate) async fn cleanup_acked_worktree(&self, row: &RunRow) {
        let Some(created) = crate::services::worktrees::created_of(row) else {
            return;
        };
        let (run, session) = (row.id.clone(), row.session_id.clone());
        let removed = self
            .blocking(move || super::worktree::remove(&created, true))
            .await;
        if matches!(removed, Ok(Ok(()))) {
            self.emit(
                &session,
                Some(&run),
                EventType::WorktreeRemoved,
                json!({"reason": "acknowledged by the origin"}),
            )
            .await;
        }
    }
}

// ------------------------------------------------------------ what the origin's caller does

impl RunManager {
    /// `spawn_agent` with its `machine` pin: a Machine other than this one runs the task.
    pub(crate) async fn spawn_routed(
        &self,
        ctx: &crate::dispatch::ConnCtx,
        p: so_core::proto::SpawnParams,
    ) -> R<(String, Vec<String>)> {
        #[cfg(target_os = "linux")]
        if let Some(state) = self.supervisor() {
            use crate::mesh::{origin, routing};
            if let Some(name) = &p.machine {
                if !origin::is_local_machine(&state, name) {
                    let name = name.clone();
                    let mut params = p;
                    params.machine = None;
                    return origin::spawn_remote(&state, ctx, params, &name).await;
                }
            } else if p.isolation != Some(so_core::Isolation::None) {
                let choices = routing::targets(&state, &p).await?;
                for name in choices {
                    if origin::is_local_machine(&state, &name) {
                        break;
                    }
                    match origin::spawn_remote(&state, ctx, p.clone(), &name).await {
                        Err(e) if e.message == "machine_full" && p.account.is_none() => continue,
                        result => return result,
                    }
                }
            }
        } else if p.machine.is_some() {
            return Err(rpc(UNAVAILABLE, "machine_unavailable"));
        }
        #[cfg(not(target_os = "linux"))]
        if p.machine.is_some() {
            return Err(rpc(UNAVAILABLE, "machine_unavailable"));
        }
        let mut params = p;
        params.machine = None;
        self.spawn(ctx, params).await
    }

    /// Cancels a mirrored run on its Machine and ends the mirror.
    pub(crate) async fn cancel_mirror(&self, run_id: &str, remote: &RemoteRunRow) -> bool {
        if self.relay_cancel(remote).await.is_err() {
            return false;
        }
        self.finish(run_id, Outcome::cancelled()).await
    }

    pub(crate) async fn relay_cancel(&self, remote: &RemoteRunRow) -> R<()> {
        #[cfg(target_os = "linux")]
        {
            let state = self
                .supervisor()
                .ok_or_else(|| rpc(UNAVAILABLE, "machine_unavailable"))?;
            crate::mesh::origin::relay_cancel(&state, remote).await
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = remote;
            Err(rpc(UNAVAILABLE, "machine_unavailable"))
        }
    }

    /// Delivers a message to a mirrored run through its Machine.
    pub(crate) async fn relay_message(
        &self,
        remote: &RemoteRunRow,
        text: &str,
        kind: MessageKind,
    ) -> R<()> {
        #[cfg(target_os = "linux")]
        {
            let state = self
                .supervisor()
                .ok_or_else(|| rpc(UNAVAILABLE, "machine_unavailable"))?;
            crate::mesh::origin::relay_message(&state, remote, text, kind).await
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = (remote, text, kind);
            Err(rpc(UNAVAILABLE, "machine_unavailable"))
        }
    }

    /// Accepts or rejects a mirrored run at the review gate of its Machine.
    pub(crate) async fn relay_review(
        &self,
        remote: &RemoteRunRow,
        accept: bool,
        feedback: Option<&str>,
    ) -> R<()> {
        #[cfg(target_os = "linux")]
        {
            let state = self
                .supervisor()
                .ok_or_else(|| rpc(UNAVAILABLE, "machine_unavailable"))?;
            crate::mesh::origin::relay_review(&state, remote, accept, feedback).await
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = (remote, accept, feedback);
            Err(rpc(UNAVAILABLE, "machine_unavailable"))
        }
    }

    /// Sends the HEAD of `repo` to the Machines that cache it, in the background.
    pub(crate) fn prewarm_after_merge(&self, repo: PathBuf) {
        #[cfg(target_os = "linux")]
        if let Some(state) = self.supervisor() {
            crate::mesh::origin::prewarm(&state, repo);
        }
        #[cfg(not(target_os = "linux"))]
        let _ = repo;
    }

    /// Brings a mirrored run's branch up to date from its Machine. An unreachable Machine
    /// leaves what was fetched before.
    pub(crate) async fn refresh_remote_branch(&self, run_id: &str) -> R<()> {
        #[cfg(target_os = "linux")]
        {
            let state = self
                .supervisor()
                .ok_or_else(|| rpc(UNAVAILABLE, "machine_unavailable"))?;
            crate::mesh::origin::fetch_branch(&state, run_id)
                .await
                .map(|_| ())
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = run_id;
            Ok(())
        }
    }

    /// The branch of a mirrored run in the base repository, for diffs.
    pub(crate) fn mirror_created(row: &RunRow) -> Option<super::worktree::Created> {
        Some(super::worktree::Created {
            path: PathBuf::new(),
            branch: row.branch.clone()?,
            base: row.worktree_base.clone()?,
            repo: PathBuf::from(row.worktree_repo.clone()?),
        })
    }

    /// Keeps the review decision in the Machine's hands and the base checkout's: the branch
    /// is made current first, and the Machine is told afterwards.
    pub(crate) async fn mirror_accept_prepare(&self, row: &RunRow) -> R<()> {
        self.refresh_remote_branch(&row.id).await
    }
}
