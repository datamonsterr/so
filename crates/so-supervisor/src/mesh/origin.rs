//! Remote runs, the origin side (SPEC 22.6): sending the repo, starting the run on another
//! Machine, following its events, bringing its branch back and relaying what the origin's
//! caller does to it.
//!
//! The origin never trusts the Machine's names: a branch must pass [`repo::valid_branch`]
//! before it becomes a ref, and a bundle is bounded.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use data_encoding::BASE64;
use iroh::EndpointId;
use iroh::endpoint::Connection;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use so_core::proto::{
    INVALID_PARAMS, METHOD_PEER_REPO_PUT, METHOD_PEER_REPO_STATE, METHOD_PEER_RUN_ACK,
    METHOD_PEER_RUN_BUNDLE, METHOD_PEER_RUN_CANCEL, METHOD_PEER_RUN_EVENTS,
    METHOD_PEER_RUN_MESSAGE, METHOD_PEER_RUN_RESULT, METHOD_PEER_RUN_REVIEW, METHOD_PEER_SPAWN,
    NOT_FOUND, RpcError, SpawnParams, UNAVAILABLE,
};
use so_core::{EventType, MessageKind, RunState};
use so_store::{RemoteRunRow, RunRow};
use tokio::time::timeout;

use crate::dispatch::ConnCtx;
use crate::runs::worktree;
use crate::server::wait_shutdown;
use crate::{MAX_LINE_BYTES, SupervisorState};

use super::peer::call;
use super::remote::{
    AckParams, BundleParams, BundleReply, EventsParams, EventsReply, MAX_PROMPT_BYTES,
    MessageParams, RepoPutParams, RepoPutReply, RepoStateParams, RepoStateReply, ResultReply,
    ReviewParams, RunParams, SpawnReply, SpawnWire,
};
use super::{Mesh, repo};

/// The host answers a spawn within this long (SPEC 22.6).
const SPAWN_TIMEOUT: Duration = Duration::from_secs(10);
/// The longest a whole branch download may take.
const DOWNLOAD_DEADLINE: Duration = Duration::from_secs(600);
/// Consecutive failed fetches of a branch before the origin goes on without it.
const MAX_FETCH_FAILURES: u32 = 5;
/// How long a control call waits for the host.
const CALL_TIMEOUT: Duration = Duration::from_secs(15);
/// How long the origin waits for a channel before it reports the Machine unavailable.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// A follower's events call is held open this long for new events, and a little less in tests.
const POLL_WAIT_MS: u64 = 2_000;
const BACKOFF_FIRST: Duration = Duration::from_secs(1);
const BACKOFF_MAX: Duration = Duration::from_secs(30);

/// Timings that tests shorten (`test-support` only; `SO_MESH_TEST_FAST_STATUS=1`).
pub(super) fn fast() -> bool {
    #[cfg(any(test, feature = "test-support"))]
    {
        so_core::env::get("MESH_TEST_FAST_STATUS").as_deref() == Some("1")
    }
    #[cfg(not(any(test, feature = "test-support")))]
    {
        false
    }
}

fn spawn_timeout() -> Duration {
    if fast() {
        Duration::from_secs(3)
    } else {
        SPAWN_TIMEOUT
    }
}

fn backoff_bounds() -> (Duration, Duration) {
    if fast() {
        (Duration::from_millis(50), Duration::from_secs(1))
    } else {
        (BACKOFF_FIRST, BACKOFF_MAX)
    }
}

type R<T> = Result<T, RpcError>;

fn unavailable(code: &'static str) -> RpcError {
    RpcError::new(UNAVAILABLE, code)
}

/// The wire codes a host answers with; anything else is `remote_failed`, whatever the host
/// wrote (its text is never shown to the caller).
const HOST_CODES: &[&str] = &[
    "remote_invalid",
    "remote_refused",
    "remote_failed",
    "remote_run_not_found",
    "remote_run_forbidden",
    "remote_repo_invalid",
    "remote_base_missing",
    "remote_prompt_too_large",
    "remote_message_too_large",
    "remote_checks_refused",
    "remote_cancelled",
    "remote_bundle_invalid",
    "remote_bundle_prerequisites",
    "remote_bundle_corrupt",
    "remote_bundle_too_large",
    "remote_too_many_uploads",
    "machine_full",
];

/// A host's refusal as one of [`HOST_CODES`]; a transport failure is `machine_unavailable`.
fn host_error(error: RpcError) -> RpcError {
    if error.message == "unreachable" {
        return unavailable("machine_unavailable");
    }
    match HOST_CODES.iter().find(|code| **code == error.message) {
        Some(code) => RpcError::new(error.code, *code),
        None => RpcError::new(error.code, "remote_failed"),
    }
}

/// The member `name`'s endpoint id, or `machine_unavailable`.
fn member_id(mesh: &Mesh, name: &str) -> R<EndpointId> {
    mesh.members
        .member_named(name)
        .map(|member| member.address.endpoint_id)
        .ok_or_else(|| unavailable("machine_unavailable"))
}

async fn connection(mesh: &Mesh, id: EndpointId) -> R<Connection> {
    timeout(CONNECT_TIMEOUT, mesh.members.wait_connection(id))
        .await
        .map_err(|_| unavailable("machine_unavailable"))?
        .map_err(|_| unavailable("machine_unavailable"))
}

async fn ask<T: DeserializeOwned>(
    conn: &Connection,
    method: &str,
    params: impl serde::Serialize,
    limit: Duration,
) -> R<T> {
    let params = serde_json::to_value(params).map_err(|_| unavailable("remote_failed"))?;
    timeout(limit, call(conn, method, params, MAX_LINE_BYTES))
        .await
        .map_err(|_| unavailable("machine_unavailable"))?
        .map_err(host_error)
}

/// What a repo transfer sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Transfer {
    kind: &'static str,
    bytes: u64,
    millis: u128,
}

/// Where this Machine keeps bundles in flight.
fn scratch(state: &SupervisorState) -> R<PathBuf> {
    let dir = state.runs.repo_cache_root()?.join("so-transfer");
    std::fs::create_dir_all(&dir).map_err(|_| unavailable("remote_failed"))?;
    Ok(dir)
}

/// Makes sure the host's Repo cache has `base`: nothing when it does, otherwise a bundle of
/// `base` minus the commits the host reports (a full one when it has none).
async fn send_repo(
    state: &SupervisorState,
    conn: &Connection,
    repo_dir: &Path,
    repo_id: &str,
    base: &str,
) -> R<Transfer> {
    let started = Instant::now();
    let host: RepoStateReply = ask(
        conn,
        METHOD_PEER_REPO_STATE,
        RepoStateParams {
            repo_id: repo_id.to_owned(),
            base: base.to_owned(),
        },
        CALL_TIMEOUT,
    )
    .await?;
    if host.has_base {
        return Ok(Transfer {
            kind: "none",
            bytes: 0,
            millis: started.elapsed().as_millis(),
        });
    }
    let mut tips = host.tips;
    let incremental = !tips.is_empty();
    let mut attempt = 0;
    loop {
        attempt += 1;
        let file = scratch(state)?.join(format!("{}.bundle", so_core::new_id()));
        let (repo_dir_owned, base_owned, tips_owned, out) = (
            repo_dir.to_owned(),
            base.to_owned(),
            tips.clone(),
            file.clone(),
        );
        state
            .runs
            .blocking(move || repo::create_bundle(&repo_dir_owned, &base_owned, &tips_owned, &out))
            .await?
            .map_err(|_| unavailable("remote_bundle_failed"))?;
        let result = upload(state, conn, &file, repo_id, base).await;
        let _ = tokio::fs::remove_file(&file).await;
        match result {
            Ok(bytes) => {
                return Ok(Transfer {
                    kind: if tips.is_empty() {
                        "full"
                    } else {
                        "incremental"
                    },
                    bytes,
                    millis: started.elapsed().as_millis(),
                });
            }
            // The host's cache moved on (or lost commits): once more with everything.
            Err(error)
                if error.message == "remote_bundle_prerequisites"
                    && incremental
                    && attempt == 1 =>
            {
                tips.clear();
            }
            Err(error) => return Err(error),
        }
    }
}

/// Sends the bundle in `file` in chunks.
async fn upload(
    state: &SupervisorState,
    conn: &Connection,
    file: &Path,
    repo_id: &str,
    base: &str,
) -> R<u64> {
    let total = tokio::fs::metadata(file)
        .await
        .map_err(|_| unavailable("remote_bundle_failed"))?
        .len();
    if total > repo::MAX_BUNDLE_BYTES {
        return Err(RpcError::new(INVALID_PARAMS, "remote_bundle_too_large"));
    }
    let upload = so_core::new_id();
    let mut offset = 0;
    loop {
        let (path, at) = (file.to_owned(), offset);
        let chunk = state
            .runs
            .blocking(move || repo::read_chunk(&path, at, repo::CHUNK_BYTES))
            .await?
            .map_err(|_| unavailable("remote_bundle_failed"))?;
        let end = offset + chunk.len() as u64;
        let last = end >= total;
        let reply: RepoPutReply = ask(
            conn,
            METHOD_PEER_REPO_PUT,
            RepoPutParams {
                repo_id: repo_id.to_owned(),
                base: base.to_owned(),
                upload: upload.clone(),
                offset,
                total,
                data: BASE64.encode(&chunk),
                last,
            },
            CALL_TIMEOUT,
        )
        .await?;
        if last {
            return if reply.complete {
                Ok(total)
            } else {
                Err(unavailable("remote_bundle_failed"))
            };
        }
        offset = reply.received;
    }
}

/// Tells `machine_id` to drop the run `origin_run` it may have started for this origin. It
/// goes on in the background, a few times with backoff, if the first try fails.
fn cancel_orphan(state: &Arc<SupervisorState>, machine_id: EndpointId, origin_run: String) {
    schedule_cancel(state, machine_id, origin_run, false);
}

fn cancel_superseded(state: &Arc<SupervisorState>, machine_id: EndpointId, origin_run: String) {
    schedule_cancel(state, machine_id, origin_run, true);
}

fn schedule_cancel(
    state: &Arc<SupervisorState>,
    machine_id: EndpointId,
    origin_run: String,
    durable: bool,
) {
    let tries = if durable { u32::MAX } else { 5 };
    let (task_state, mut stop) = (Arc::clone(state), Stop::new(state));
    state.mesh.spawn_task(async move {
        let (first, max) = backoff_bounds();
        let mut pause = first;
        for _ in 0..tries {
            let sent = async {
                let mesh = task_state
                    .mesh
                    .current()
                    .ok_or_else(|| unavailable("machine_unavailable"))?;
                let conn = connection(&mesh, machine_id).await?;
                ask::<Value>(
                    &conn,
                    METHOD_PEER_RUN_CANCEL,
                    RunParams {
                        run: origin_run.clone(),
                        by_origin: true,
                    },
                    CALL_TIMEOUT,
                )
                .await
            };
            tokio::select! {
                () = stop.wait() => return,
                result = sent => if result.is_ok() {
                    if durable{
                        let key=origin_run.clone();
                        let _=task_state.runs.db(move |s|s.mark_remote_cancelled(&key,&machine_id.to_string())).await;
                    }
                    return
                },
            }
            tokio::select! {
                () = stop.wait() => return,
                () = tokio::time::sleep(pause) => {}
            }
            pause = (pause * 2).min(max);
        }
    });
}

/// Answers of a host that mean it started nothing (a validation or policy refusal).
fn definite_refusal(code: &str) -> bool {
    matches!(
        code,
        "remote_invalid"
            | "remote_checks_refused"
            | "remote_prompt_too_large"
            | "remote_repo_invalid"
            | "remote_base_missing"
            | "remote_refused"
            | "remote_cancelled"
            | "machine_full"
    )
}

/// `peer_spawn`, once more when the first answer did not come (a spawn is idempotent on the
/// origin's run id).
async fn spawn_on(mesh: &Mesh, id: EndpointId, wire: &SpawnWire) -> R<SpawnReply> {
    let conn = connection(mesh, id).await?;
    match ask(&conn, METHOD_PEER_SPAWN, wire, spawn_timeout()).await {
        // The channel may have been replaced meanwhile, so it is looked up again.
        Err(error) if error.message == "machine_unavailable" => {
            let conn = connection(mesh, id).await?;
            ask(&conn, METHOD_PEER_SPAWN, wire, spawn_timeout()).await
        }
        other => other,
    }
}

/// `spawn_agent(machine: NAME)`: sends the repo, starts the run on the Machine and mirrors it.
pub(crate) async fn spawn_remote(
    state: &Arc<SupervisorState>,
    ctx: &ConnCtx,
    mut p: SpawnParams,
    machine: &str,
) -> R<(String, Vec<String>)> {
    let runs = &state.runs;
    let mesh = state
        .mesh
        .current()
        .ok_or_else(|| unavailable("machine_unavailable"))?;
    let machine_id = member_id(&mesh, machine)?;
    if p.prompt
        .as_ref()
        .is_some_and(|text| text.len() > MAX_PROMPT_BYTES)
    {
        return Err(RpcError::new(INVALID_PARAMS, "remote_prompt_too_large"));
    }
    let session_id = ctx
        .session_id
        .clone()
        .ok_or_else(|| RpcError::new(INVALID_PARAMS, "hello required"))?;
    let sid = session_id.clone();
    let session = runs
        .db(move |s| s.get_session(&sid))
        .await?
        .ok_or_else(|| RpcError::new(NOT_FOUND, "session not found"))?;
    let cwd = runs
        .caller_cwd(ctx, session.cwd.clone(), p.cwd.clone())
        .await?;
    let probe = cwd.clone();
    let info = runs
        .blocking(move || worktree::repo_info(&probe))
        .await?
        .filter(|info| info.has_head)
        .ok_or_else(|| {
            RpcError::new(
                INVALID_PARAMS,
                "a run on another Machine needs a git repository with commits",
            )
        })?;
    let mut warnings = Vec::new();
    if info.dirty {
        warnings.push(format!(
            "{} has uncommitted changes; they are not carried over to {machine}",
            info.toplevel.display()
        ));
    }
    let top = info.toplevel.clone();
    let (repo_id, base, base_branch) = runs
        .blocking(move || {
            Ok::<_, String>((
                repo::repo_id_of(&top)?,
                repo::head_of(&top)?,
                worktree::current_branch(&top),
            ))
        })
        .await?
        .map_err(|_| RpcError::new(INVALID_PARAMS, "remote_repo_invalid"))?;
    let conn = connection(&mesh, machine_id).await?;
    let transfer = send_repo(state, &conn, &info.toplevel, &repo_id, &base).await?;

    let run_id = so_core::new_id();
    // The Machine uses its own accounts and routing: only the caller's pins travel.
    p.cwd = None;
    p.machine = None;
    let wire = SpawnWire {
        origin_run_id: run_id.clone(),
        origin_session_id: session_id.clone(),
        repo_id: repo_id.clone(),
        base: base.clone(),
        spawn: p.clone(),
    };
    let reply = match spawn_on(&mesh, machine_id, &wire).await {
        Ok(reply) => reply,
        Err(error) => {
            // The host may have started the run whose answer was lost: it is told to drop it.
            if !definite_refusal(&error.message) {
                cancel_orphan(state, machine_id, run_id.clone());
            }
            return Err(error);
        }
    };
    warnings.extend(reply.warnings.iter().cloned());

    let depth = i64::from(ctx.depth) + 1;
    let row = RunRow {
        id: run_id.clone(),
        session_id: session_id.clone(),
        parent_run_id: ctx.run_id.clone(),
        depth,
        name: p.name.clone(),
        agent: p.agent.clone(),
        choice_id: None,
        harness: reply.harness,
        account: None,
        model: reply.model.clone(),
        effort: p.effort.clone(),
        cwd: Some(info.toplevel.to_string_lossy().into_owned()),
        worktree_path: None,
        branch: None,
        native_session_id: None,
        state: RunState::Starting,
        review: p.review,
        output_schema: p.output_schema.as_ref().map(Value::to_string),
        result_json: None,
        checkpoints_json: p
            .checkpoints
            .as_ref()
            .and_then(|c| serde_json::to_string(c).ok()),
        report_json: None,
        error_kind: None,
        prompt: p.prompt.clone(),
        created_at: chrono::Utc::now(),
        started_at: None,
        finished_at: None,
        isolation: so_core::Isolation::Worktree,
        max_turns: p.max_turns,
        worktree_base: Some(base.clone()),
        worktree_repo: Some(info.toplevel.to_string_lossy().into_owned()),
        timeout_ms: None,
    };
    let remote = RemoteRunRow {
        run_id: run_id.clone(),
        machine: machine.to_owned(),
        machine_id: machine_id.to_string(),
        remote_run_id: reply.run_id.clone(),
        root_run_id: None,
        repo_id: Some(repo_id),
        base_commit: Some(base.clone()),
        remote_branch: None,
        remote_seq: 0,
        join_command: None,
        join_cwd: None,
    };
    let mut policy = p.clone();
    policy.prompt = None;
    runs.insert_mirror(row, remote, Some(json!({"mesh_spawn":policy}).to_string()))
        .await?;
    runs.emit(
        &session_id,
        Some(&run_id),
        EventType::RunQueued,
        json!({
            "harness": reply.harness,
            "name": p.name,
            "depth": depth,
            "parent_run": ctx.run_id,
            "machine": machine,
            "admission": reply.admission,
        }),
    )
    .await;
    // What `accept_run(merge)` needs to know about where the work started.
    runs.emit(
        &session_id,
        Some(&run_id),
        EventType::WorktreeCreated,
        json!({
            "branch": Value::Null,
            "base": base,
            "repo": info.toplevel,
            "base_branch": base_branch,
            "machine": machine,
            "transfer": {
                "kind": transfer.kind,
                "bytes": transfer.bytes,
                "millis": transfer.millis,
            },
        }),
    )
    .await;
    follow(state, &run_id);
    Ok((run_id, warnings))
}

// ------------------------------------------------------------------------ following

/// Starts the task that follows the mirrored run `run_id` (once).
pub(crate) fn follow(state: &Arc<SupervisorState>, run_id: &str) {
    if !state.runs.claim_follower(run_id) {
        return;
    }
    let (task_state, run, stop) = (Arc::clone(state), run_id.to_owned(), Stop::new(state));
    let started = state.mesh.spawn_task(async move {
        follower(&task_state, &run, stop).await;
        task_state.runs.release_follower(&run);
    });
    if !started {
        state.runs.release_follower(run_id);
    }
}

/// Follows every mirrored run that has not finished: after a restart, and once the Mesh is up.
pub(crate) async fn resume_followers(state: &Arc<SupervisorState>) {
    if let Ok(pending) = state.runs.db(|s| s.pending_remote_cancellations()).await {
        for (id, host) in pending {
            if let Ok(machine) = host.parse() {
                cancel_superseded(state, machine, id);
            }
        }
    }
    let open = state.runs.db(|s| s.list_open_remote_roots()).await;
    for root in open.unwrap_or_default() {
        follow(state, &root.run_id);
    }
}

enum Step {
    Continue,
    Done,
}

/// When a background task of the Mesh must end: the supervisor shuts down, or the Mesh it
/// belongs to is cleared (a `disconnect`).
pub(super) struct Stop {
    shutdown: tokio::sync::watch::Receiver<bool>,
    epoch: tokio::sync::watch::Receiver<u64>,
    start: u64,
}

impl Stop {
    pub(super) fn new(state: &SupervisorState) -> Self {
        let epoch = state.mesh.epoch();
        let start = *epoch.borrow();
        Self {
            shutdown: state.shutdown_signal(),
            epoch,
            start,
        }
    }

    fn stopped(&self) -> bool {
        *self.shutdown.borrow() || *self.epoch.borrow() != self.start
    }

    pub(super) async fn wait(&mut self) {
        let start = self.start;
        tokio::select! {
            () = wait_shutdown(&mut self.shutdown) => {}
            _ = self.epoch.wait_for(|e| *e != start) => {}
        }
    }
}

/// What one follower remembers between calls.
#[derive(Default)]
struct Follow {
    last_tip: Option<String>,
    fetch_failures: u32,
    /// The branch cannot be brought over; the run goes on without it.
    no_branch: bool,
}

mod recover;

async fn follower(state: &Arc<SupervisorState>, run_id: &str, mut stop: Stop) {
    let (first, max) = backoff_bounds();
    let mut backoff = first;
    let mut follow = Follow::default();
    let mut recovery = recover::Recovery::default();
    loop {
        if stop.stopped() {
            return;
        }
        let step = tokio::select! {
            () = stop.wait() => return,
            step = follow_once(state, run_id, &mut follow) => step,
        };
        let pause = match step {
            Ok(Step::Done) => return,
            Ok(Step::Continue) => {
                backoff = first;
                recovery.connected();
                continue;
            }
            Err(error) => {
                if error.message == "machine_unavailable" && recovery.retry(state, run_id).await {
                    follow = Follow::default();
                    backoff = first;
                    continue;
                }
                tracing::debug!(run_id, error = %error.message, "following a Remote run failed");
                let pause = backoff;
                backoff = (backoff * 2).min(max);
                pause
            }
        };
        tokio::select! {
            () = stop.wait() => return,
            () = tokio::time::sleep(pause) => {}
        }
    }
}

fn poll_wait_ms() -> u64 {
    if fast() { 200 } else { POLL_WAIT_MS }
}

/// Codes after which asking again cannot help.
fn permanent(code: &str) -> bool {
    matches!(
        code,
        "remote_bundle_too_large"
            | "remote_invalid"
            | "remote_bundle_invalid"
            | "remote_bundle_corrupt"
    )
}

/// Brings the run's branch over. A branch that cannot come (too large, refused as malformed,
/// or failing again and again) does not hold the run back: the origin records why there is no
/// diff and goes on. An unreachable Machine is only ever retried.
async fn bring_branch(
    state: &Arc<SupervisorState>,
    run_id: &str,
    follow: &mut Follow,
    last: bool,
) -> R<()> {
    if follow.no_branch {
        return Ok(());
    }
    let error = match fetch_branch(state, run_id).await {
        Ok(_) => {
            follow.fetch_failures = 0;
            return Ok(());
        }
        Err(error) => error,
    };
    if error.message == "machine_unavailable" {
        return Err(error);
    }
    if !last {
        // Mid-run a failure only means no fresh diff yet: the events still go on, and the
        // branch is tried again with the next commit and at the end.
        tracing::debug!(run_id, error = %error.message, "could not fetch the branch yet");
        return Ok(());
    }
    follow.fetch_failures += 1;
    if !permanent(&error.message) && follow.fetch_failures < MAX_FETCH_FAILURES {
        return Err(error);
    }
    follow.no_branch = true;
    let session = state
        .runs
        .db({
            let id = run_id.to_owned();
            move |s| s.get_run(&id)
        })
        .await?
        .map(|row| row.session_id);
    if let Some(session) = session {
        state
            .runs
            .emit(
                &session,
                Some(run_id),
                EventType::Progress,
                json!({
                    "step": "branch",
                    "status": "warning",
                    "note": format!(
                        "the branch of this run could not be brought over ({}); there is no diff or merge for it here",
                        error.message
                    ),
                }),
            )
            .await;
    }
    Ok(())
}

/// One events call and everything it implies. `Done` once the run has ended on both sides and
/// the Machine has been told so.
async fn follow_once(state: &Arc<SupervisorState>, run_id: &str, follow: &mut Follow) -> R<Step> {
    let runs = &state.runs;
    let Some(root) = runs.remote_of(run_id).await? else {
        return Ok(Step::Done);
    };
    let mesh = state
        .mesh
        .current()
        .ok_or_else(|| unavailable("machine_unavailable"))?;
    #[cfg(any(test, feature = "test-support"))]
    if mesh.fake_offline().await {
        tokio::time::sleep(Duration::from_millis(100)).await;
        return Err(unavailable("machine_unavailable"));
    }
    let id: EndpointId = root
        .machine_id
        .parse()
        .map_err(|_| unavailable("machine_unavailable"))?;
    if !mesh.members.is_member(id) {
        // A Machine that left the Mesh will never take the acknowledgement.
        let done = runs
            .db({
                let id = root.run_id.clone();
                move |s| s.get_run(&id)
            })
            .await?
            .is_none_or(|row| row.state.is_terminal());
        if done {
            let id = root.run_id.clone();
            runs.db(move |s| s.set_remote_result_acked(&id)).await?;
            return Ok(Step::Done);
        }
        return Err(unavailable("machine_unavailable"));
    }
    let conn = connection(&mesh, id).await?;
    let wait = poll_wait_ms();
    let reply: EventsReply = ask(
        &conn,
        METHOD_PEER_RUN_EVENTS,
        EventsParams {
            run: root.remote_run_id.clone(),
            since_seq: root.remote_seq,
            wait_ms: wait,
        },
        Duration::from_millis(wait) + CALL_TIMEOUT,
    )
    .await?;
    if reply.lagged {
        // The Machine dropped the reply: the cursor is where the next call starts.
        return Ok(Step::Continue);
    }
    // What the Machine says about the run comes first, so the branch fetched below is the
    // one named here.
    {
        let (id, branch, join, cwd) = (
            root.run_id.clone(),
            reply.branch.clone(),
            reply.join_command.clone(),
            reply.join_cwd.clone(),
        );
        runs.db(move |s| {
            s.set_remote_info(&id, branch.as_deref(), join.as_deref(), cwd.as_deref())
        })
        .await?;
    }
    // The branch follows the run's commits (SPEC 22.6), and is in before the run is shown
    // at the review gate.
    if reply.tip.is_some() && reply.tip != follow.last_tip {
        bring_branch(state, &root.run_id, follow, false).await?;
        follow.last_tip.clone_from(&reply.tip);
    }
    let applied = !reply.events.is_empty();
    let seq = reply.events.last().map_or(root.remote_seq, |e| e.seq);
    let events = reply.events.into_iter().map(|e| (e.seq, e.event)).collect();
    let tree: Vec<_> = reply.runs.iter().map(|r| (r.id.clone(), r.state)).collect();
    let pending = runs.apply_remote_batch(&root.run_id, events, &tree).await?;
    for (local, remote) in &pending.gated {
        if let Ok(result) = fetch_result(&conn, remote).await {
            runs.store_gate_result(local, result.result_json, result.report_json)
                .await;
        }
    }
    for (local, remote) in &pending.finished {
        if *local == root.run_id {
            // The branch is final: fetch it before the run is reported finished.
            bring_branch(state, &root.run_id, follow, true).await?;
        }
        let result = fetch_result(&conn, remote).await?;
        runs.finish_mirror(
            local,
            result.state,
            result.result_json,
            result.report_json,
            result.error_kind,
        )
        .await;
    }
    let local_done = runs
        .db({
            let id = root.run_id.clone();
            move |s| s.get_run(&id)
        })
        .await?
        .is_none_or(|row| row.state.is_terminal());
    let host_done = reply.runs.first().is_some_and(|r| r.state.is_terminal());
    let finished = local_done && host_done && !reply.more;
    if finished {
        // Told every time until it is known to have arrived, so a lost reply, a failed call
        // or a restart in between costs nothing (the Machine keeps the result until then).
        let _: Value = ask(
            &conn,
            METHOD_PEER_RUN_ACK,
            AckParams {
                run: root.remote_run_id.clone(),
                seq,
                result: true,
            },
            CALL_TIMEOUT,
        )
        .await?;
        let id = root.run_id.clone();
        runs.db(move |s| s.set_remote_result_acked(&id)).await?;
        return Ok(Step::Done);
    }
    if applied {
        let _: Value = ask(
            &conn,
            METHOD_PEER_RUN_ACK,
            AckParams {
                run: root.remote_run_id.clone(),
                seq,
                result: false,
            },
            CALL_TIMEOUT,
        )
        .await?;
    }
    Ok(Step::Continue)
}

async fn fetch_result(conn: &Connection, remote: &str) -> R<ResultReply> {
    ask(
        conn,
        METHOD_PEER_RUN_RESULT,
        RunParams {
            run: remote.to_owned(),
            by_origin: false,
        },
        CALL_TIMEOUT,
    )
    .await
}

// ------------------------------------------------------------------------ the branch

/// Brings the run's branch from its Machine into `refs/so/remote/<machine>/<branch>` of the
/// base repository. Returns the tip, `None` when the run has no new commits.
pub(crate) async fn fetch_branch(state: &Arc<SupervisorState>, run_id: &str) -> R<Option<String>> {
    let runs = &state.runs;
    // One fetch at a time per run: a second caller finds the tip already known and has
    // nothing to bring.
    let gate = runs.branch_fetch_lock(run_id);
    let _held = gate.lock().await;
    let remote = runs
        .remote_of(run_id)
        .await?
        .ok_or_else(|| RpcError::new(NOT_FOUND, "not a Remote run"))?;
    let id = run_id.to_owned();
    let row = runs
        .db(move |s| s.get_run(&id))
        .await?
        .ok_or_else(|| RpcError::new(NOT_FOUND, "run not found"))?;
    let repo_dir = PathBuf::from(
        row.worktree_repo
            .clone()
            .ok_or_else(|| unavailable("remote_failed"))?,
    );
    let mesh = state
        .mesh
        .current()
        .ok_or_else(|| unavailable("machine_unavailable"))?;
    let id: EndpointId = remote
        .machine_id
        .parse()
        .map_err(|_| unavailable("machine_unavailable"))?;
    let conn = connection(&mesh, id).await?;
    // Commits the origin already has from this run need not be sent again.
    let known = match remote.remote_branch.clone() {
        Some(branch) if repo::valid_branch(&branch) => {
            let (dir, machine) = (repo_dir.clone(), remote.machine.clone());
            runs.blocking(move || {
                repo::ref_tip(&dir, &repo::remote_ref(&machine, &branch))
                    .into_iter()
                    .collect()
            })
            .await?
        }
        _ => Vec::new(),
    };
    let file = scratch(state)?.join(format!("{}.bundle", so_core::new_id()));
    let result = match timeout(
        DOWNLOAD_DEADLINE,
        download(state, &conn, &remote, &known, &file),
    )
    .await
    {
        Ok(result) => result,
        Err(_) => Err(unavailable("remote_bundle_failed")),
    };
    let out = match result {
        Ok(Some((tip, branch))) => {
            let (dir, bundle, machine, b) = (
                repo_dir.clone(),
                file.clone(),
                remote.machine.clone(),
                branch.clone(),
            );
            let fetched = runs
                .blocking(move || repo::fetch_branch(&dir, &bundle, &machine, &b))
                .await?
                .map_err(|error| match error {
                    repo::BundleError::Corrupt => {
                        RpcError::new(INVALID_PARAMS, "remote_bundle_corrupt")
                    }
                    repo::BundleError::Prerequisites => {
                        RpcError::new(INVALID_PARAMS, "remote_bundle_invalid")
                    }
                    repo::BundleError::Failed(_) => unavailable("remote_bundle_failed"),
                });
            let fetched = match fetched {
                Ok(tip) => tip,
                Err(error) => {
                    let _ = tokio::fs::remove_file(&file).await;
                    return Err(error);
                }
            };
            if fetched != tip {
                let _ = tokio::fs::remove_file(&file).await;
                return Err(unavailable("remote_bundle_failed"));
            }
            let (id, local_ref) = (
                run_id.to_owned(),
                repo::remote_ref(&remote.machine, &branch),
            );
            runs.db(move |s| {
                s.set_remote_info(&id, Some(&branch), None, None)?;
                s.patch_run(
                    &id,
                    &so_store::RunPatch {
                        branch: Some(Some(local_ref)),
                        ..Default::default()
                    },
                )
            })
            .await?;
            Ok(Some(tip))
        }
        Ok(None) => Ok(None),
        Err(error) => Err(error),
    };
    let _ = tokio::fs::remove_file(&file).await;
    out
}

/// Reads the bundle of new commits into `file`. `None` when there is nothing new.
async fn download(
    state: &SupervisorState,
    conn: &Connection,
    remote: &RemoteRunRow,
    known: &[String],
    file: &Path,
) -> R<Option<(String, String)>> {
    let mut offset = 0;
    let mut first: Option<(String, String, u64)> = None;
    loop {
        let reply: BundleReply = ask(
            conn,
            METHOD_PEER_RUN_BUNDLE,
            BundleParams {
                run: remote.remote_run_id.clone(),
                known: known.to_vec(),
                offset,
            },
            CALL_TIMEOUT,
        )
        .await?;
        let (Some(tip), Some(branch)) = (reply.tip.clone(), reply.branch.clone()) else {
            return Ok(None);
        };
        if !repo::valid_sha(&tip) || !repo::valid_branch(&branch) {
            return Err(RpcError::new(INVALID_PARAMS, "remote_invalid"));
        }
        match &first {
            None => first = Some((tip.clone(), branch.clone(), reply.total)),
            // The branch moved while the bundle was read: the next fetch takes the rest.
            Some((t, b, total)) if *t != tip || *b != branch || *total != reply.total => {
                return Err(unavailable("remote_bundle_changed"));
            }
            Some(_) => {}
        }
        let bytes = BASE64
            .decode(reply.data.as_bytes())
            .map_err(|_| RpcError::new(INVALID_PARAMS, "remote_invalid"))?;
        if bytes.len() > repo::CHUNK_BYTES {
            return Err(RpcError::new(INVALID_PARAMS, "remote_invalid"));
        }
        let (path, at, total) = (file.to_owned(), offset, reply.total);
        let received = state
            .runs
            .blocking(move || repo::append_chunk(&path, at, &bytes, total))
            .await?
            .map_err(|error| {
                // Too big or out of order is the host's doing; anything else is local I/O.
                if error.starts_with("bundle_") {
                    RpcError::new(INVALID_PARAMS, "remote_bundle_invalid")
                } else {
                    unavailable("remote_bundle_failed")
                }
            })?;
        if reply.last {
            return Ok(Some((tip, branch)));
        }
        offset = received;
    }
}

// ------------------------------------------------------------------------ controls

async fn host_of(state: &Arc<SupervisorState>, remote: &RemoteRunRow) -> R<Connection> {
    let mesh = state
        .mesh
        .current()
        .ok_or_else(|| unavailable("machine_unavailable"))?;
    let id: EndpointId = remote
        .machine_id
        .parse()
        .map_err(|_| unavailable("machine_unavailable"))?;
    connection(&mesh, id).await
}

/// Cancels a mirrored run on its Machine.
pub(crate) async fn relay_cancel(state: &Arc<SupervisorState>, remote: &RemoteRunRow) -> R<()> {
    let conn = host_of(state, remote).await?;
    let _: Value = ask(
        &conn,
        METHOD_PEER_RUN_CANCEL,
        RunParams {
            run: remote.remote_run_id.clone(),
            by_origin: false,
        },
        CALL_TIMEOUT,
    )
    .await?;
    Ok(())
}

/// Sends a message to a mirrored run on its Machine.
pub(crate) async fn relay_message(
    state: &Arc<SupervisorState>,
    remote: &RemoteRunRow,
    text: &str,
    kind: MessageKind,
) -> R<()> {
    let conn = host_of(state, remote).await?;
    let _: Value = ask(
        &conn,
        METHOD_PEER_RUN_MESSAGE,
        MessageParams {
            run: remote.remote_run_id.clone(),
            text: text.to_owned(),
            kind: Some(kind),
        },
        CALL_TIMEOUT,
    )
    .await?;
    Ok(())
}

/// Accepts or rejects a mirrored run at the review gate on its Machine.
pub(crate) async fn relay_review(
    state: &Arc<SupervisorState>,
    remote: &RemoteRunRow,
    accept: bool,
    feedback: Option<&str>,
) -> R<()> {
    let conn = host_of(state, remote).await?;
    let _: Value = ask(
        &conn,
        METHOD_PEER_RUN_REVIEW,
        ReviewParams {
            run: remote.remote_run_id.clone(),
            accept,
            feedback: feedback.map(str::to_owned),
        },
        CALL_TIMEOUT,
    )
    .await?;
    Ok(())
}

/// Whether `name` is this Machine's own name.
pub(crate) fn is_local_machine(state: &SupervisorState, name: &str) -> bool {
    match state.mesh.current() {
        Some(mesh) => mesh.hello().name == name,
        None => state
            .config
            .machine
            .name
            .as_deref()
            .is_some_and(|local| local == name),
    }
}

// ------------------------------------------------------------------------ pre-warm

/// Longest between two checks of the HEAD of repos that have Remote runs open.
const HEAD_CHECK: Duration = Duration::from_secs(60);

/// Sends the new HEAD of `repo_dir` to every Machine that caches the repo, in the
/// background. Machines that cannot be reached are skipped, and shutdown ends it.
pub(crate) fn prewarm(state: &Arc<SupervisorState>, repo_dir: PathBuf) {
    let (task_state, mut stop) = (Arc::clone(state), Stop::new(state));
    state.mesh.spawn_task(async move {
        tokio::select! {
            () = stop.wait() => {}
            _ = prewarm_repo(&task_state, &repo_dir) => {}
        }
    });
}

async fn prewarm_repo(state: &Arc<SupervisorState>, repo_dir: &Path) -> R<()> {
    let runs = &state.runs;
    let mesh = state
        .mesh
        .current()
        .ok_or_else(|| unavailable("machine_unavailable"))?;
    let dir = repo_dir.to_owned();
    let (repo_id, base) = runs
        .blocking(move || Ok::<_, String>((repo::repo_id_of(&dir)?, repo::head_of(&dir)?)))
        .await?
        .map_err(|_| RpcError::new(INVALID_PARAMS, "remote_repo_invalid"))?;
    let id = repo_id.clone();
    let mut missed = false;
    for machine in runs.db(move |s| s.remote_machines_with_repo(&id)).await? {
        let Ok(id) = machine.parse::<EndpointId>() else {
            continue;
        };
        if !mesh.members.is_member(id) {
            continue;
        }
        let sent = match connection(&mesh, id).await {
            Ok(conn) => send_repo(state, &conn, repo_dir, &repo_id, &base).await,
            Err(error) => Err(error),
        };
        if let Err(error) = sent {
            tracing::debug!(error = %error.message, "pre-warming a Repo cache failed");
            missed = true;
        }
    }
    // A Machine that could not be reached is tried again at the next check.
    if missed {
        return Err(unavailable("machine_unavailable"));
    }
    Ok(())
}

/// Every [`HEAD_CHECK`] while Remote runs are open: pre-warms a repo whose HEAD moved since
/// the Machines were last sent it. For a repo not seen before that is the commit its first
/// open run started from, so a HEAD that moved before the first check is caught too; after
/// that it is the HEAD of the last pre-warm that reached every Machine.
pub(super) async fn head_watch(state: Arc<SupervisorState>, mut stop: Stop) {
    let every = if fast() {
        Duration::from_millis(200)
    } else {
        HEAD_CHECK
    };
    let mut sent: std::collections::HashMap<PathBuf, String> = std::collections::HashMap::new();
    loop {
        tokio::select! {
            () = stop.wait() => return,
            () = tokio::time::sleep(every) => {}
        }
        let Ok(roots) = state.runs.db(|s| s.list_open_remote_roots()).await else {
            continue;
        };
        let mut dirs = std::collections::BTreeMap::new();
        for root in roots {
            let id = root.run_id;
            if let Ok(Some(row)) = state.runs.db(move |s| s.get_run(&id)).await
                && let (Some(dir), Some(base)) = (row.worktree_repo, row.worktree_base)
            {
                dirs.entry(PathBuf::from(dir)).or_insert(base);
            }
        }
        // A repo with no open run is forgotten; its next run starts from its own base.
        sent.retain(|dir, _| dirs.contains_key(dir));
        for (dir, started_from) in dirs {
            let probe = dir.clone();
            let Ok(Ok(head)) = state.runs.blocking(move || repo::head_of(&probe)).await else {
                continue;
            };
            let last = sent.get(&dir).cloned().unwrap_or(started_from);
            if last == head {
                continue;
            }
            // A Machine that could not be reached keeps the repo "moved" until the next check.
            let done = tokio::select! {
                () = stop.wait() => return,
                done = prewarm_repo(&state, &dir) => done.is_ok(),
            };
            if done {
                sent.insert(dir, head);
            }
        }
    }
}
