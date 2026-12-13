//! Remote runs, the host side (SPEC 22.6): what a Machine does when another member asks it to
//! take a repo, start a run, report its events or act on it.
//!
//! Every request names the run by its host id. A request is checked against the record the
//! host keeps of who the run belongs to (`remote_origin`): only the origin Machine can read,
//! cancel, message or review it. Wire errors are fixed strings.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use data_encoding::BASE64;
use iroh::endpoint::Connection;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use so_core::proto::{
    AcceptParams, INVALID_PARAMS, INVALID_REQUEST, METHOD_PEER_REPO_PUT, METHOD_PEER_REPO_STATE,
    METHOD_PEER_RUN_ACK, METHOD_PEER_RUN_BUNDLE, METHOD_PEER_RUN_CANCEL, METHOD_PEER_RUN_EVENTS,
    METHOD_PEER_RUN_MESSAGE, METHOD_PEER_RUN_RESULT, METHOD_PEER_RUN_REVIEW, METHOD_PEER_SPAWN,
    NOT_FOUND, RejectParams, Request, RpcError, SendMessageParams, SpawnParams, UNAVAILABLE,
};
use so_core::{ErrorKind, Event, Harness, Isolation, MessageKind, RunState};
use so_store::{RemoteOriginRow, RunRow};
use tokio::time::timeout;

use crate::SupervisorState;
use crate::dispatch::ConnCtx;

use super::peer::Wire;
use super::{HANDSHAKE_TIMEOUT, Mesh, repo};

/// Events in one reply, and the size at which a reply stops taking more (under
/// [`MAX_LINE_BYTES`]).
pub(super) const EVENT_BATCH: usize = 200;
const EVENT_BATCH_BYTES: usize = 4 * 1024 * 1024;
/// The longest a host holds an events call open for new events.
const MAX_WAIT_MS: u64 = 30_000;
pub(super) const MAX_PROMPT_BYTES: usize = 256 * 1024;
const MAX_MESSAGE_BYTES: usize = 64 * 1024;
const MAX_FIELD_BYTES: usize = 200;
const MAX_CHECKS: usize = 8;
const MAX_TURNS: u32 = 1_000;
/// Unfinished uploads one Machine may have open in a Repo cache.
const MAX_UPLOADS: usize = 4;
/// An unfinished upload this old is removed.
const STALE_UPLOAD: Duration = Duration::from_secs(3600);

pub(super) fn is_remote_method(method: &str) -> bool {
    matches!(
        method,
        METHOD_PEER_REPO_STATE
            | METHOD_PEER_REPO_PUT
            | METHOD_PEER_SPAWN
            | METHOD_PEER_RUN_EVENTS
            | METHOD_PEER_RUN_RESULT
            | METHOD_PEER_RUN_ACK
            | METHOD_PEER_RUN_CANCEL
            | METHOD_PEER_RUN_MESSAGE
            | METHOD_PEER_RUN_REVIEW
            | METHOD_PEER_RUN_BUNDLE
    )
}

pub(super) fn wire_error(code: i64, text: &'static str) -> RpcError {
    RpcError::new(code, text)
}

fn invalid(text: &'static str) -> RpcError {
    wire_error(INVALID_PARAMS, text)
}

fn not_found() -> RpcError {
    wire_error(NOT_FOUND, "remote_run_not_found")
}

fn forbidden() -> RpcError {
    wire_error(INVALID_REQUEST, "remote_run_forbidden")
}

fn failed(text: &'static str) -> RpcError {
    wire_error(UNAVAILABLE, text)
}

// ------------------------------------------------------------------------ wire types

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RepoStateParams {
    pub repo_id: String,
    pub base: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct RepoStateReply {
    /// The cache already has the base commit, so nothing needs sending.
    pub has_base: bool,
    /// Newest commits the cache holds: what an incremental bundle can build on.
    pub tips: Vec<String>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RepoPutParams {
    pub repo_id: String,
    pub base: String,
    pub upload: String,
    pub offset: u64,
    pub total: u64,
    /// Base64 of the chunk.
    pub data: String,
    pub last: bool,
}

#[derive(Debug, Serialize, Deserialize)]
pub(super) struct RepoPutReply {
    pub received: u64,
    pub complete: bool,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SpawnWire {
    pub origin_run_id: String,
    pub origin_session_id: String,
    pub repo_id: String,
    pub base: String,
    pub spawn: SpawnParams,
}

#[derive(Debug, Serialize, Deserialize)]
pub(super) struct SpawnReply {
    pub run_id: String,
    /// `admitted` or `queued` (SPEC 22.6).
    pub admission: String,
    pub state: RunState,
    pub harness: Harness,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub warnings: Vec<String>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct EventsParams {
    pub run: String,
    pub since_seq: u64,
    #[serde(default)]
    pub wait_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct WireEvent {
    pub seq: u64,
    pub event: Event,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct TreeRun {
    pub id: String,
    pub state: RunState,
}

#[derive(Debug, Serialize, Deserialize)]
pub(super) struct EventsReply {
    pub events: Vec<WireEvent>,
    /// More events wait after the last one returned.
    pub more: bool,
    /// The host dropped this reply and the origin must ask again from its cursor.
    #[serde(default)]
    pub lagged: bool,
    /// The run and the runs it spawned, with their states.
    pub runs: Vec<TreeRun>,
    #[serde(default)]
    pub branch: Option<String>,
    #[serde(default)]
    pub tip: Option<String>,
    #[serde(default)]
    pub join_command: Option<String>,
    #[serde(default)]
    pub join_cwd: Option<String>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RunParams {
    pub run: String,
    /// `run` is the origin's run id (an origin cancelling a spawn whose answer it lost).
    #[serde(default)]
    pub by_origin: bool,
}

#[derive(Debug, Serialize, Deserialize)]
pub(super) struct ResultReply {
    pub state: RunState,
    #[serde(default)]
    pub result_json: Option<String>,
    #[serde(default)]
    pub report_json: Option<String>,
    #[serde(default)]
    pub error_kind: Option<ErrorKind>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct AckParams {
    pub run: String,
    pub seq: u64,
    /// The origin holds the result and the branch.
    #[serde(default)]
    pub result: bool,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct MessageParams {
    pub run: String,
    pub text: String,
    #[serde(default)]
    pub kind: Option<MessageKind>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ReviewParams {
    pub run: String,
    pub accept: bool,
    #[serde(default)]
    pub feedback: Option<String>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct BundleParams {
    pub run: String,
    /// Commits the origin has: the bundle leaves them out.
    pub known: Vec<String>,
    pub offset: u64,
}

#[derive(Debug, Serialize, Deserialize)]
pub(super) struct BundleReply {
    /// `None` when the branch has nothing new.
    pub tip: Option<String>,
    pub branch: Option<String>,
    pub total: u64,
    pub offset: u64,
    pub data: String,
    pub last: bool,
}

// ------------------------------------------------------------------------ the host

impl Mesh {
    pub(super) async fn serve_remote(
        self: &Arc<Self>,
        state: Arc<SupervisorState>,
        conn: Connection,
        mut wire: Wire,
        request: Request,
    ) {
        let id = request.id.clone();
        let host = Host {
            mesh: self,
            state: &state,
            peer: conn.remote_id().to_string(),
        };
        let result = host.handle(&conn, &request.method, request.params).await;
        let Some(result) = result else { return };
        let _ = timeout(HANDSHAKE_TIMEOUT, async {
            let _ = wire.reply(id, result).await;
            wire.finish().await;
        })
        .await;
    }
}

struct Host<'a> {
    mesh: &'a Arc<Mesh>,
    state: &'a Arc<SupervisorState>,
    /// The calling Machine's endpoint id.
    peer: String,
}

fn parse<T: serde::de::DeserializeOwned>(params: Value) -> Result<T, RpcError> {
    serde_json::from_value(params).map_err(|_| invalid("remote_invalid"))
}

fn encode<T: Serialize>(value: &T) -> Result<Value, RpcError> {
    serde_json::to_value(value).map_err(|_| failed("remote_failed"))
}

impl Host<'_> {
    /// `None` when the call was dropped on purpose (a test fault) and gets no reply.
    async fn handle(
        &self,
        conn: &Connection,
        method: &str,
        params: Value,
    ) -> Option<Result<Value, RpcError>> {
        #[cfg(any(test, feature = "test-support"))]
        if method == METHOD_PEER_RUN_ACK
            && params["result"] == true
            && self.mesh.remote_fault_is("ackfail").await
        {
            // The final acknowledgement fails for as long as the test says.
            return Some(Err(failed("remote_failed")));
        }
        #[cfg(any(test, feature = "test-support"))]
        if method == METHOD_PEER_SPAWN
            && (self.mesh.remote_fault_is("spawn_lost_all").await
                || self.mesh.take_remote_fault(&["spawn_lost"]).await.is_some())
        {
            // The run starts, but the origin gets an answer it reads as a lost channel.
            let _ = self.spawn(params).await;
            return Some(Err(failed("unreachable")));
        }
        #[cfg(any(test, feature = "test-support"))]
        {
            if method == METHOD_PEER_SPAWN
                && self
                    .mesh
                    .take_remote_fault(&["cancel_first"])
                    .await
                    .is_some()
                && let Some(origin_run) = params["origin_run_id"].as_str()
            {
                // The origin's cancel gets here before its spawn.
                let _ = self
                    .cancel(json!({"run": origin_run, "by_origin": true}))
                    .await;
            }
            if method == METHOD_PEER_RUN_BUNDLE && self.mesh.remote_fault_is("bundle_fail").await {
                return Some(Err(invalid("remote_bundle_too_large")));
            }
        }
        if method == METHOD_PEER_RUN_EVENTS {
            #[cfg(any(test, feature = "test-support"))]
            match self.mesh.take_remote_fault(&["kill", "lagged_reply"]).await {
                Some(fault) if fault == "kill" => {
                    conn.close(1u32.into(), b"fault: killed");
                    return None;
                }
                Some(_) => {
                    // The host's buffer overflowed: the reply is dropped and flagged.
                    return Some(self.lagged(params).await);
                }
                None => {}
            }
        }
        let _ = conn;
        Some(match method {
            METHOD_PEER_REPO_STATE => match parse(params) {
                Ok(p) => self.repo_state(p).await,
                Err(error) => Err(error),
            },
            METHOD_PEER_REPO_PUT => self.repo_put(params).await,
            METHOD_PEER_SPAWN => self.spawn(params).await,
            METHOD_PEER_RUN_EVENTS => self.events(params).await,
            METHOD_PEER_RUN_RESULT => self.result(params).await,
            METHOD_PEER_RUN_ACK => self.ack(params).await,
            METHOD_PEER_RUN_CANCEL => self.cancel(params).await,
            METHOD_PEER_RUN_MESSAGE => self.message(params).await,
            METHOD_PEER_RUN_REVIEW => self.review(params).await,
            METHOD_PEER_RUN_BUNDLE => self.bundle(params).await,
            _ => Err(invalid("remote_invalid")),
        })
    }

    #[cfg(any(test, feature = "test-support"))]
    async fn lagged(&self, params: Value) -> Result<Value, RpcError> {
        let p: EventsParams = parse(params)?;
        let (_, row) = self.authorize(&p.run, true).await?;
        let mut reply = self.events_reply(&row, Vec::new(), true).await?;
        reply.lagged = true;
        encode(&reply)
    }

    fn cache_root(&self) -> Result<PathBuf, RpcError> {
        self.state
            .runs
            .repo_cache_root()
            .map_err(|_| failed("remote_failed"))
    }

    /// The origin's run named `run`, and the origin row of the run it belongs to. `root_only`
    /// admits only the run that was dispatched, not the runs it spawned.
    async fn authorize(
        &self,
        run: &str,
        root_only: bool,
    ) -> Result<(RemoteOriginRow, RunRow), RpcError> {
        let (peer, run) = (self.peer.clone(), run.to_owned());
        self.state
            .runs
            .db(move |s| {
                let mut next = Some(run);
                for depth in 0.. {
                    let Some(id) = next else { break };
                    let Some(row) = s.get_run(&id)? else { break };
                    if let Some(origin) = s.get_remote_origin(&id)? {
                        return Ok(Some((origin, row, depth)));
                    }
                    if depth > 64 {
                        break;
                    }
                    next = row.parent_run_id;
                }
                Ok(None)
            })
            .await
            .map_err(|_| failed("remote_failed"))?
            .ok_or_else(not_found)
            .and_then(|(origin, row, depth)| {
                if origin.origin_machine_id != peer {
                    return Err(forbidden());
                }
                if root_only && depth > 0 {
                    return Err(forbidden());
                }
                // A run that is a root is `row`; a child returns its own row, so the caller
                // can act on it, and the root's origin row.
                Ok((origin, row))
            })
    }

    async fn repo_state(&self, p: RepoStateParams) -> Result<Value, RpcError> {
        if !repo::valid_repo_id(&p.repo_id) || !repo::valid_sha(&p.base) {
            return Err(invalid("remote_repo_invalid"));
        }
        let cache = repo::cache_dir(&self.cache_root()?, &p.repo_id)
            .map_err(|_| invalid("remote_repo_invalid"))?;
        let base = p.base;
        let reply = self
            .state
            .runs
            .blocking(move || RepoStateReply {
                has_base: repo::has_commit(&cache, &base),
                tips: repo::cache_tips(&cache),
            })
            .await
            .map_err(|_| failed("remote_failed"))?;
        encode(&reply)
    }

    async fn repo_put(&self, params: Value) -> Result<Value, RpcError> {
        let p: RepoPutParams = parse(params)?;
        if !repo::valid_repo_id(&p.repo_id)
            || !repo::valid_sha(&p.base)
            || !repo::valid_token(&p.upload)
        {
            return Err(invalid("remote_repo_invalid"));
        }
        if p.total > repo::MAX_BUNDLE_BYTES {
            return Err(invalid("remote_bundle_too_large"));
        }
        let bytes = BASE64
            .decode(p.data.as_bytes())
            .map_err(|_| invalid("remote_invalid"))?;
        if bytes.len() > repo::CHUNK_BYTES {
            return Err(invalid("remote_invalid"));
        }
        let cache = repo::cache_dir(&self.cache_root()?, &p.repo_id)
            .map_err(|_| invalid("remote_repo_invalid"))?;
        // The Machine's id is part of the name, so each Machine's open uploads count apart.
        let mine: String = self
            .peer
            .chars()
            .filter(char::is_ascii_alphanumeric)
            .take(16)
            .collect();
        let upload = cache
            .join("so-incoming")
            .join(format!("{mine}.{}.bundle", p.upload));
        let (offset, total, last, base) = (p.offset, p.total, p.last, p.base);
        let outcome = self
            .state
            .runs
            .blocking(move || -> Result<RepoPutReply, &'static str> {
                repo::init_cache(&cache).map_err(|_| "remote_failed")?;
                let incoming = cache.join("so-incoming");
                sweep_stale(&incoming);
                if !upload.is_file() && open_uploads(&incoming, &mine) >= MAX_UPLOADS {
                    return Err("remote_too_many_uploads");
                }
                let received = repo::append_chunk(&upload, offset, &bytes, total)
                    .map_err(|_| "remote_bundle_invalid")?;
                if !last {
                    return Ok(RepoPutReply {
                        received,
                        complete: false,
                    });
                }
                if received != total {
                    return Err("remote_bundle_invalid");
                }
                let unpacked = repo::unbundle_into(&cache, &upload);
                let _ = std::fs::remove_file(&upload);
                unpacked.map_err(|error| match error {
                    // The only one the origin answers with a full bundle.
                    repo::BundleError::Prerequisites => "remote_bundle_prerequisites",
                    repo::BundleError::Corrupt => "remote_bundle_corrupt",
                    repo::BundleError::Failed(_) => "remote_failed",
                })?;
                if !repo::has_commit(&cache, &base) {
                    return Err("remote_base_missing");
                }
                Ok(RepoPutReply {
                    received,
                    complete: true,
                })
            })
            .await
            .map_err(|_| failed("remote_failed"))?;
        match outcome {
            Ok(reply) => encode(&reply),
            Err(code) => Err(wire_error(INVALID_PARAMS, code)),
        }
    }

    async fn spawn(&self, params: Value) -> Result<Value, RpcError> {
        let wire: SpawnWire = parse(params)?;
        let runs = &self.state.runs;
        if !repo::valid_repo_id(&wire.repo_id)
            || !repo::valid_sha(&wire.base)
            || wire.origin_run_id.is_empty()
            || wire.origin_run_id.len() > MAX_FIELD_BYTES
            || wire.origin_session_id.is_empty()
            || wire.origin_session_id.len() > MAX_FIELD_BYTES
        {
            return Err(invalid("remote_invalid"));
        }
        // A retried spawn waits for the one in flight and gets its run; a cancel waits too.
        let gate = self.mesh.spawn_gate(&self.peer, &wire.origin_run_id);
        let _in_flight = gate.lock().await;
        #[cfg(any(test, feature = "test-support"))]
        {
            if self.mesh.remote_fault_is("spawn_slow_all").await {
                tokio::time::sleep(Duration::from_millis(8_000)).await;
            } else if self.mesh.take_remote_fault(&["spawn_slow"]).await.is_some() {
                tokio::time::sleep(Duration::from_millis(4_000)).await;
            }
        }
        let (peer, origin_run) = (self.peer.clone(), wire.origin_run_id.clone());
        if runs
            .db(move |s| s.has_remote_tombstone(&peer, &origin_run))
            .await
            .map_err(|_| failed("remote_failed"))?
        {
            return Err(wire_error(INVALID_REQUEST, "remote_cancelled"));
        }
        let mut spawn = wire.spawn;
        if spawn
            .prompt
            .as_ref()
            .is_some_and(|p| p.len() > MAX_PROMPT_BYTES)
            || spawn
                .name
                .as_ref()
                .is_some_and(|n| n.len() > MAX_FIELD_BYTES)
            || spawn
                .agent
                .as_ref()
                .is_some_and(|a| a.len() > MAX_FIELD_BYTES)
            || spawn
                .output_schema
                .as_ref()
                .is_some_and(|s| s.to_string().len() > MAX_PROMPT_BYTES)
        {
            return Err(invalid("remote_prompt_too_large"));
        }
        // A shell command would run on this Machine for another Machine's caller.
        if spawn.checks.iter().any(|c| c.starts_with("cmd:")) {
            return Err(invalid("remote_checks_refused"));
        }
        if spawn.checks.len() > MAX_CHECKS
            || spawn.checks.iter().any(|c| c.len() > MAX_FIELD_BYTES)
            || spawn.timeout.as_ref().is_some_and(|t| t.len() > 32)
            || spawn.max_turns.is_some_and(|n| n > MAX_TURNS)
            || spawn.check_attempts.is_some_and(|n| n > MAX_TURNS)
        {
            return Err(invalid("remote_invalid"));
        }
        let cache = repo::cache_dir(&self.cache_root()?, &wire.repo_id)
            .map_err(|_| invalid("remote_repo_invalid"))?;
        let base = wire.base.clone();
        let (probe, base_probe) = (cache.clone(), base.clone());
        if !runs
            .blocking(move || repo::has_commit(&probe, &base_probe))
            .await
            .map_err(|_| failed("remote_failed"))?
        {
            return Err(invalid("remote_base_missing"));
        }
        // A retried spawn finds its run.
        let (peer, origin_run) = (self.peer.clone(), wire.origin_run_id.clone());
        let existing = runs
            .db(move |s| s.get_remote_origin_by_origin(&peer, &origin_run))
            .await
            .map_err(|_| failed("remote_failed"))?;
        if let Some(origin) = existing {
            let row = runs
                .resolve_run(&origin.run_id)
                .await
                .map_err(|_| not_found())?;
            return encode(&spawn_reply(&row, Vec::new()));
        }
        // Serialize admission on the target after the replay check, so retrying
        // an acknowledged spawn does not consume another slot.
        let _admission = self.mesh.admission.lock().await;
        let local = super::local::machine_rows(self.state)
            .await?
            .into_iter()
            .find(|r| r.is_self)
            .ok_or_else(|| failed("machine_unavailable"))?;
        if !local.enabled
            || local
                .runs
                .unwrap_or(u32::MAX)
                .saturating_add(local.queued.unwrap_or_default())
                >= local.cap.unwrap_or_default()
        {
            return Err(failed("machine_full"));
        }
        let origin_name = self
            .mesh
            .members
            .list()
            .into_iter()
            .find(|(member, _)| member.address.endpoint_id.to_string() == self.peer)
            .map_or_else(|| "origin".to_owned(), |(member, _)| member.name);
        let session_id = format!(
            "remote-{}-{}",
            self.peer.chars().take(8).collect::<String>(),
            wire.origin_session_id
        );
        // The run is placed under the cache and always isolated (SPEC 22.6): the origin's
        // own paths and isolation choice do not apply here.
        spawn.cwd = Some(cache.to_string_lossy().into_owned());
        spawn.isolation = Some(Isolation::Worktree);
        spawn.wait = false;
        spawn.machine = None;
        let run_id = so_core::new_id();
        let origin = RemoteOriginRow {
            run_id: run_id.clone(),
            origin_machine_id: self.peer.clone(),
            origin_machine: origin_name.clone(),
            origin_session_id: wire.origin_session_id,
            origin_run_id: wire.origin_run_id,
            session_id: session_id.clone(),
            repo_id: wire.repo_id,
            base_commit: base,
            acked_seq: 0,
            result_acked: false,
        };
        let (session, row) = (session_id.clone(), origin.clone());
        runs.db(move |s| {
            s.ensure_remote_session(&session, &origin_name, chrono::Utc::now())?;
            s.insert_remote_origin(&row)
        })
        .await
        .map_err(|_| failed("remote_failed"))?;
        let ctx = ConnCtx::internal(&session_id);
        match runs.spawn_with_id(&ctx, spawn, run_id.clone()).await {
            Ok((id, warnings)) => {
                let row = runs.resolve_run(&id).await.map_err(|_| not_found())?;
                encode(&spawn_reply(&row, warnings))
            }
            Err(error) => {
                let id = run_id;
                let _ = runs.db(move |s| s.delete_remote_origin(&id)).await;
                Err(refusal(&error))
            }
        }
    }

    async fn events(&self, params: Value) -> Result<Value, RpcError> {
        let p: EventsParams = parse(params)?;
        let (_, row) = self.authorize(&p.run, true).await?;
        let runs = &self.state.runs;
        let mut sub = runs.subscribe(std::slice::from_ref(&row.session_id), None);
        let (id, since) = (row.id.clone(), p.since_seq);
        let read = |id: String| async move {
            runs.db(move |s| s.events_of_tree_after(&id, since, EVENT_BATCH + 1))
                .await
        };
        let mut batch = read(id.clone())
            .await
            .map_err(|_| failed("remote_failed"))?;
        let wait = Duration::from_millis(p.wait_ms.min(MAX_WAIT_MS));
        if batch.is_empty() && !wait.is_zero() {
            tokio::select! {
                _ = sub.recv() => {}
                () = tokio::time::sleep(wait) => {}
            }
            batch = read(id).await.map_err(|_| failed("remote_failed"))?;
        }
        let events = batch
            .into_iter()
            .map(|(seq, event)| WireEvent { seq, event })
            .collect();
        encode(&self.events_reply(&row, events, false).await?)
    }

    /// Builds a reply from `events`, trimming it to the batch limits.
    async fn events_reply(
        &self,
        row: &RunRow,
        mut events: Vec<WireEvent>,
        lagged: bool,
    ) -> Result<EventsReply, RpcError> {
        let mut more = events.len() > EVENT_BATCH;
        events.truncate(EVENT_BATCH);
        let mut size = 0;
        let keep = events
            .iter()
            .position(|e| {
                size += serde_json::to_vec(e).map_or(0, |b| b.len());
                size > EVENT_BATCH_BYTES
            })
            // An event that is itself too big still goes alone, so the stream cannot stall.
            .map_or(events.len(), |at| at.max(1));
        more |= keep < events.len();
        events.truncate(keep);
        let runs = &self.state.runs;
        let id = row.id.clone();
        let tree = runs
            .db(move |s| s.run_tree_states(&id))
            .await
            .map_err(|_| failed("remote_failed"))?
            .into_iter()
            .map(|(id, state)| TreeRun { id, state })
            .collect();
        let latest = runs
            .resolve_run(&row.id)
            .await
            .map_err(|_| failed("remote_failed"))?;
        let join = runs.join_for(&latest);
        let (branch, repo_dir) = (latest.branch.clone(), latest.worktree_repo.clone());
        let tip = match (branch.clone(), repo_dir) {
            (Some(branch), Some(repo_dir)) => runs
                .blocking(move || repo::branch_tip(std::path::Path::new(&repo_dir), &branch))
                .await
                .map_err(|_| failed("remote_failed"))?,
            _ => None,
        };
        Ok(EventsReply {
            events,
            more,
            lagged,
            runs: tree,
            branch,
            tip,
            join_command: join.as_ref().map(|j| crate::runs::display_argv(&j.argv)),
            join_cwd: join.map(|j| j.cwd.to_string_lossy().into_owned()),
        })
    }

    async fn result(&self, params: Value) -> Result<Value, RpcError> {
        let p: RunParams = parse(params)?;
        let (_, row) = self.authorize(&p.run, false).await?;
        let id = row.id.clone();
        let report = self
            .state
            .runs
            .db(move |s| s.get_run(&id))
            .await
            .map_err(|_| failed("remote_failed"))?
            .ok_or_else(not_found)?;
        encode(&ResultReply {
            state: report.state,
            result_json: report.result_json,
            report_json: report.report_json,
            error_kind: report.error_kind,
        })
    }

    async fn ack(&self, params: Value) -> Result<Value, RpcError> {
        let p: AckParams = parse(params)?;
        let (origin, row) = self.authorize(&p.run, true).await?;
        let (id, seq, result) = (origin.run_id.clone(), p.seq, p.result);
        self.state
            .runs
            .db(move |s| s.ack_remote_origin(&id, seq, result))
            .await
            .map_err(|_| failed("remote_failed"))?;
        if p.result && row.state.is_terminal() {
            // The origin has the branch: the host's copy of the work is no longer needed.
            self.state.runs.cleanup_acked_worktree(&row).await;
        }
        Ok(json!({"ok": true}))
    }

    async fn cancel(&self, params: Value) -> Result<Value, RpcError> {
        let p: RunParams = parse(params)?;
        let mut run = p.run;
        // Serialised with a spawn of the same run that is still in flight.
        let gate = p.by_origin.then(|| self.mesh.spawn_gate(&self.peer, &run));
        let _in_flight = match &gate {
            Some(gate) => Some(gate.lock().await),
            None => None,
        };
        if p.by_origin {
            let (peer, origin_run) = (self.peer.clone(), run.clone());
            let found = self
                .state
                .runs
                .db(move |s| s.get_remote_origin_by_origin(&peer, &origin_run))
                .await
                .map_err(|_| failed("remote_failed"))?;
            // Nothing was started: a spawn that comes later is refused.
            let Some(origin) = found else {
                let (peer, origin_run) = (self.peer.clone(), run);
                self.state
                    .runs
                    .db(move |s| s.insert_remote_tombstone(&peer, &origin_run, chrono::Utc::now()))
                    .await
                    .map_err(|_| failed("remote_failed"))?;
                return Ok(json!({"ok": true}));
            };
            run = origin.run_id;
        }
        let (_, row) = self.authorize(&run, p.by_origin).await?;
        self.state
            .runs
            .cancel(&row.id)
            .await
            .map_err(|_| failed("remote_failed"))?;
        Ok(json!({"ok": true}))
    }

    async fn message(&self, params: Value) -> Result<Value, RpcError> {
        let p: MessageParams = parse(params)?;
        if p.text.len() > MAX_MESSAGE_BYTES {
            return Err(invalid("remote_message_too_large"));
        }
        let (_, row) = self.authorize(&p.run, false).await?;
        let ctx = ConnCtx::internal(&row.session_id);
        self.state
            .runs
            .send_message(
                &ctx,
                SendMessageParams {
                    run: row.id,
                    text: p.text,
                    kind: p.kind,
                },
            )
            .await
            .map_err(|error| refusal(&error))?;
        Ok(json!({"ok": true}))
    }

    async fn review(&self, params: Value) -> Result<Value, RpcError> {
        let p: ReviewParams = parse(params)?;
        if p.feedback
            .as_ref()
            .is_some_and(|f| f.len() > MAX_MESSAGE_BYTES)
        {
            return Err(invalid("remote_message_too_large"));
        }
        let (_, row) = self.authorize(&p.run, true).await?;
        let ctx = ConnCtx::internal(&row.session_id);
        let runs = &self.state.runs;
        // The origin merges into its own checkout, so accepting here never merges.
        if p.accept {
            runs.accept_run(
                &ctx,
                AcceptParams {
                    run: row.id,
                    merge: false,
                },
            )
            .await
            .map_err(|error| refusal(&error))?;
        } else {
            runs.reject_run(
                &ctx,
                RejectParams {
                    run: row.id,
                    feedback: p.feedback.unwrap_or_default(),
                },
            )
            .await
            .map_err(|error| refusal(&error))?;
        }
        Ok(json!({"ok": true}))
    }

    async fn bundle(&self, params: Value) -> Result<Value, RpcError> {
        let p: BundleParams = parse(params)?;
        if p.known.len() > repo::MAX_TIPS || p.known.iter().any(|k| !repo::valid_sha(k)) {
            return Err(invalid("remote_invalid"));
        }
        let (_, row) = self.authorize(&p.run, true).await?;
        let latest = self
            .state
            .runs
            .resolve_run(&row.id)
            .await
            .map_err(|_| not_found())?;
        let (Some(branch), Some(repo_dir), Some(base)) = (
            latest.branch.clone(),
            latest.worktree_repo.clone(),
            latest.worktree_base.clone(),
        ) else {
            return encode(&empty_bundle());
        };
        let out_dir = self.cache_root()?.join("so-outgoing");
        let (run_id, known, offset) = (latest.id.clone(), p.known, p.offset);
        let reply = self
            .state
            .runs
            .blocking(move || -> Result<BundleReply, &'static str> {
                let repo_dir = PathBuf::from(repo_dir);
                let Some(tip) = repo::branch_tip(&repo_dir, &branch) else {
                    return Ok(empty_bundle());
                };
                std::fs::create_dir_all(&out_dir).map_err(|_| "remote_failed")?;
                sweep_stale(&out_dir);
                // One file per tip and set of known commits, so the origin can read it in
                // chunks while the run goes on.
                let key = {
                    use sha2::Digest;
                    let mut hash = sha2::Sha256::new();
                    hash.update(run_id.as_bytes());
                    hash.update(tip.as_bytes());
                    for k in &known {
                        hash.update(k.as_bytes());
                    }
                    data_encoding::HEXLOWER.encode(&hash.finalize())
                };
                let file = out_dir.join(format!("{key}.bundle"));
                if !file.is_file() {
                    // Written under a name of its own and moved into place, so two callers
                    // never share a half-made file.
                    let part = out_dir.join(format!("{key}.{}.part", so_core::new_id()));
                    let made =
                        repo::create_branch_bundle(&repo_dir, &branch, &tip, &base, &known, &part);
                    let made = match made {
                        Ok(made) => made,
                        Err(_) => {
                            let _ = std::fs::remove_file(&part);
                            return Err("remote_failed");
                        }
                    };
                    if !made {
                        return Ok(empty_bundle());
                    }
                    std::fs::rename(&part, &file).map_err(|_| "remote_failed")?;
                }
                let total = std::fs::metadata(&file).map_err(|_| "remote_failed")?.len();
                if total > repo::MAX_BUNDLE_BYTES {
                    let _ = std::fs::remove_file(&file);
                    return Err("remote_bundle_too_large");
                }
                let chunk = repo::read_chunk(&file, offset, repo::CHUNK_BYTES)
                    .map_err(|_| "remote_failed")?;
                let end = offset + chunk.len() as u64;
                Ok(BundleReply {
                    tip: Some(tip),
                    branch: Some(branch),
                    total,
                    offset,
                    data: BASE64.encode(&chunk),
                    last: end >= total,
                })
            })
            .await
            .map_err(|_| failed("remote_failed"))?;
        match reply {
            Ok(reply) => encode(&reply),
            Err(code) => Err(wire_error(UNAVAILABLE, code)),
        }
    }
}

fn empty_bundle() -> BundleReply {
    BundleReply {
        tip: None,
        branch: None,
        total: 0,
        offset: 0,
        data: String::new(),
        last: true,
    }
}

fn spawn_reply(row: &RunRow, warnings: Vec<String>) -> SpawnReply {
    SpawnReply {
        run_id: row.id.clone(),
        admission: if row.state == RunState::Queued {
            "queued"
        } else {
            "admitted"
        }
        .into(),
        state: row.state,
        harness: row.harness,
        model: row.model.clone(),
        warnings,
    }
}

/// A refusal of the host's run manager as one of the fixed wire codes: its text may name
/// paths or accounts of this Machine and is not sent.
fn refusal(error: &RpcError) -> RpcError {
    match error.code {
        NOT_FOUND => not_found(),
        INVALID_PARAMS => invalid("remote_invalid"),
        INVALID_REQUEST => wire_error(INVALID_REQUEST, "remote_refused"),
        _ => failed("remote_failed"),
    }
}

/// Uploads of the Machine whose file names start with `mine` that are still open.
fn open_uploads(dir: &std::path::Path, mine: &str) -> usize {
    std::fs::read_dir(dir).map_or(0, |entries| {
        entries
            .flatten()
            .filter(|e| {
                e.file_name()
                    .to_string_lossy()
                    .starts_with(&format!("{mine}."))
            })
            .count()
    })
}

/// Removes what a stopped Mesh left in the transfer directories: bundles being sent,
/// received in part, or waiting for an origin to read them.
pub(super) fn sweep_transfers(cache_root: &std::path::Path) {
    let _ = std::fs::remove_dir_all(cache_root.join("so-transfer"));
    let _ = std::fs::remove_dir_all(cache_root.join("so-outgoing"));
    let Ok(entries) = std::fs::read_dir(cache_root) else {
        return;
    };
    for entry in entries.flatten() {
        if entry.file_name().to_string_lossy().ends_with(".git") {
            let _ = std::fs::remove_dir_all(entry.path().join("so-incoming"));
        }
    }
}

/// Removes files in `dir` older than [`STALE_UPLOAD`].
fn sweep_stale(dir: &std::path::Path) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let old = entry
            .metadata()
            .and_then(|m| m.modified())
            .ok()
            .and_then(|m| m.elapsed().ok())
            .is_some_and(|age| age > STALE_UPLOAD);
        if old {
            let _ = std::fs::remove_file(entry.path());
        }
    }
}

impl Mesh {
    /// The lock that serialises spawns (and cancels by origin) of one origin run.
    fn spawn_gate(&self, peer: &str, origin_run: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut gates = self.spawn_gates.lock().unwrap_or_else(|e| e.into_inner());
        // Gates nobody holds any more go away with the next lookup.
        gates.retain(|_, gate| Arc::strong_count(gate) > 1);
        Arc::clone(
            gates
                .entry((peer.to_owned(), origin_run.to_owned()))
                .or_default(),
        )
    }

    /// Test hook (`test-support`): consumes the fault the test named in
    /// `SO_MESH_TEST_REMOTE_FAULT` when it is one of `faults`, so it happens once.
    #[cfg(any(test, feature = "test-support"))]
    pub(super) async fn take_remote_fault(&self, faults: &[&str]) -> Option<String> {
        let path = self.remote_fault.as_ref()?;
        let text = tokio::fs::read_to_string(path).await.ok()?;
        let fault = text.trim();
        if faults.contains(&fault) {
            let fault = fault.to_owned();
            let _ = tokio::fs::remove_file(path).await;
            return Some(fault);
        }
        None
    }

    /// Test hook (`test-support`): the origin behaves as if it were offline while the test
    /// has set `SO_MESH_TEST_REMOTE_FAULT` to `offline`.
    #[cfg(any(test, feature = "test-support"))]
    pub(super) async fn fake_offline(&self) -> bool {
        self.remote_fault_is("offline").await
    }

    /// Test hook (`test-support`): the fault file names `fault`, which stays in force.
    #[cfg(any(test, feature = "test-support"))]
    pub(super) async fn remote_fault_is(&self, fault: &str) -> bool {
        let Some(path) = self.remote_fault.as_ref() else {
            return false;
        };
        tokio::fs::read_to_string(path)
            .await
            .is_ok_and(|text| text.trim() == fault)
    }
}

/// How long a finished run's result waits on its host for an origin that never took it.
const RETENTION: Duration = Duration::from_secs(7 * 24 * 3600);

/// Gives up on results nobody comes for (SPEC 22.6.1): when the origin Machine is no longer a
/// member of the Mesh, or after [`RETENTION`]. The run's worktree and events are dropped.
pub(super) async fn retention_sweep(state: &Arc<SupervisorState>) {
    let runs = &state.runs;
    let Some(mesh) = state.mesh.current() else {
        return;
    };
    #[cfg(any(test, feature = "test-support"))]
    let now_ttl = mesh.remote_fault_is("retain_now").await;
    #[cfg(not(any(test, feature = "test-support")))]
    let now_ttl = false;
    let Ok(origins) = runs.db(|s| s.list_unacked_remote_origins()).await else {
        return;
    };
    for origin in origins {
        let id = origin.run_id.clone();
        let Ok(Some(row)) = runs.db(move |s| s.get_run(&id)).await else {
            continue;
        };
        if !row.state.is_terminal() {
            continue;
        }
        let member = origin
            .origin_machine_id
            .parse::<iroh::EndpointId>()
            .is_ok_and(|id| mesh.members.is_member(id));
        let old = now_ttl
            || row.finished_at.is_some_and(|t| {
                (chrono::Utc::now() - t)
                    .to_std()
                    .is_ok_and(|age| age > RETENTION)
            });
        if member && !old {
            continue;
        }
        runs.cleanup_acked_worktree(&row).await;
        let id = origin.run_id;
        let _ = runs.db(move |s| s.purge_remote_origin(&id)).await;
    }
    let before = chrono::Utc::now() - chrono::Duration::from_std(RETENTION).unwrap_or_default();
    let _ = runs.db(move |s| s.prune_remote_tombstones(before)).await;
}

/// Until the Mesh ends, once an hour (and at start): gives up on results nobody collects.
pub(super) async fn background(state: Arc<SupervisorState>, mut stop: super::origin::Stop) {
    let every = if super::origin::fast() {
        Duration::from_millis(200)
    } else {
        Duration::from_secs(3600)
    };
    loop {
        tokio::select! {
            () = stop.wait() => return,
            () = retention_sweep(&state) => {}
        }
        tokio::select! {
            () = stop.wait() => return,
            () = tokio::time::sleep(every) => {}
        }
    }
}
