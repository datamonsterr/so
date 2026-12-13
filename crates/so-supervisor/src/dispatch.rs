//! Method registry and the built-in `hello` and `status` methods.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, RwLock};

use serde::Serialize;
use serde_json::Value;
use so_core::SessionKind;
use so_core::proto::{
    HelloParams, HelloResult, INTERNAL_ERROR, INVALID_PARAMS, INVALID_REQUEST, METHOD_ACCEPT_RUN,
    METHOD_ACCOUNT_LIST, METHOD_CANCEL_AGENT, METHOD_CANCEL_WORKFLOW, METHOD_DECIDER_GET,
    METHOD_DECIDER_SET, METHOD_DECIDER_TEST, METHOD_GET_RUN, METHOD_JOIN_RUN, METHOD_LEVELS_GET,
    METHOD_LEVELS_PUT, METHOD_LIST_AGENTS, METHOD_LIST_HARNESSES, METHOD_LIST_RUNS,
    METHOD_NOT_FOUND, METHOD_READ_MESSAGES, METHOD_REJECT_RUN, METHOD_ROUTE, METHOD_SEND_MESSAGE,
    METHOD_STATUS, METHOD_SUBSCRIBE, METHOD_SYSTEM_ONE_GET, METHOD_SYSTEM_ONE_SET, METHOD_UI_START,
    METHOD_UNSUBSCRIBE, METHOD_WAIT_AGENT, METHOD_WORKFLOW_STATUS, NOT_FOUND, Notification,
    Request, Response, RpcError, StatusResult,
};
use so_store::SessionRow;
use subtle::ConstantTimeEq;
use tokio::sync::{mpsc, watch};

use crate::run_identity::token_hash;
use crate::server::SupervisorState;

pub type HandlerFuture = Pin<Box<dyn Future<Output = Result<Value, RpcError>> + Send>>;
type Handler = Arc<dyn Fn(ConnCtx, Value) -> HandlerFuture + Send + Sync>;

/// Sends server-initiated notifications on one connection.
#[derive(Debug, Clone)]
pub struct Notifier {
    tx: mpsc::Sender<String>,
}

impl Notifier {
    pub(crate) fn new(tx: mpsc::Sender<String>) -> Self {
        Self { tx }
    }

    /// Queues a notification line. Returns `false` when the connection is gone.
    pub async fn notify(&self, method: &str, params: impl Serialize) -> bool {
        let Ok(params) = serde_json::to_value(params) else {
            return false;
        };
        let note = Notification {
            jsonrpc: so_core::proto::JSONRPC.to_string(),
            method: method.to_string(),
            params,
        };
        match serde_json::to_string(&note) {
            Ok(line) => self.send_line_after(line, || {}).await,
            Err(_) => false,
        }
    }

    /// Reserves a queue slot before running the callback and making the line visible to the writer.
    pub(crate) async fn send_line_after(
        &self,
        mut line: String,
        before_send: impl FnOnce(),
    ) -> bool {
        line.push('\n');
        let Ok(slot) = self.tx.reserve().await else {
            return false;
        };
        before_send();
        slot.send(line);
        true
    }

    /// Non-blocking send for protocol-level replies; `false` when the queue is full or the
    /// connection is gone (the caller then drops the connection).
    pub(crate) fn try_send_line(&self, mut line: String) -> bool {
        line.push('\n');
        self.tx.try_send(line).is_ok()
    }

    /// Non-blocking notification send for live event subscriptions.
    pub(crate) fn try_notify(&self, method: &str, params: impl Serialize) -> TrySendOutcome {
        let Ok(params) = serde_json::to_value(params) else {
            return TrySendOutcome::Sent;
        };
        let note = Notification {
            jsonrpc: so_core::proto::JSONRPC.to_string(),
            method: method.to_string(),
            params,
        };
        let Ok(mut line) = serde_json::to_string(&note) else {
            return TrySendOutcome::Sent;
        };
        line.push('\n');
        match self.tx.try_send(line) {
            Ok(()) => TrySendOutcome::Sent,
            Err(mpsc::error::TrySendError::Full(_)) => TrySendOutcome::Full,
            Err(mpsc::error::TrySendError::Closed(_)) => TrySendOutcome::Closed,
        }
    }
}

/// Outcome of a non-blocking [`Notifier::try_notify`] call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TrySendOutcome {
    Sent,
    Full,
    Closed,
}

/// Maximum concurrent live event subscriptions allowed per connection.
pub(crate) const MAX_SUBSCRIPTIONS_PER_CONN: usize = 16;

#[derive(Debug, Clone)]
pub(crate) struct SubControl {
    pub stop: watch::Sender<bool>,
    pub stopped: watch::Receiver<bool>,
}

/// Per-connection registry of active `subscribe` streams.
#[derive(Debug, Default)]
pub(crate) struct ConnectionSubs {
    map: Mutex<HashMap<String, SubControl>>,
}

impl ConnectionSubs {
    pub(crate) fn is_full(&self) -> bool {
        self.map.lock().unwrap_or_else(|e| e.into_inner()).len() >= MAX_SUBSCRIPTIONS_PER_CONN
    }

    pub(crate) fn insert_checked(&self, id: String, ctl: SubControl) -> bool {
        let mut g = self.map.lock().unwrap_or_else(|e| e.into_inner());
        if g.len() >= MAX_SUBSCRIPTIONS_PER_CONN {
            return false;
        }
        g.insert(id, ctl);
        true
    }

    pub(crate) fn take(&self, id: &str) -> Option<SubControl> {
        self.map
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(id)
    }

    pub(crate) fn remove(&self, id: &str) {
        self.map
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(id);
    }
}

/// Per-connection context handed to every handler.
#[derive(Debug, Clone)]
pub struct ConnCtx {
    /// `None` until `hello`, and after an `inspect` hello (no session was opened).
    pub session_id: Option<String>,
    /// `hello` has completed.
    pub(crate) greeted: bool,
    pub run_id: Option<String>,
    pub depth: u8,
    pub notifier: Notifier,
    closed: watch::Receiver<bool>,
    cancelled: Option<watch::Receiver<bool>>,
    /// The caller is the web UI, not an orchestrator or run (recorded in event data).
    pub via_ui: bool,
    kind: ConnectionKind,
    /// Keeps the `closed` channel open for contexts that have no connection.
    _keep: Option<Arc<watch::Sender<bool>>>,
    subs: Arc<ConnectionSubs>,
}

#[derive(Debug, Clone, Copy)]
enum ConnectionKind {
    Local,
    Operator,
    #[cfg(target_os = "linux")]
    Peer(iroh::EndpointId),
}

impl ConnCtx {
    pub(crate) fn new(notifier: Notifier, closed: watch::Receiver<bool>) -> Self {
        Self {
            session_id: None,
            greeted: false,
            run_id: None,
            depth: 0,
            notifier,
            closed,
            cancelled: None,
            via_ui: false,
            kind: ConnectionKind::Local,
            _keep: None,
            subs: Arc::default(),
        }
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn peer(
        notifier: Notifier,
        closed: watch::Receiver<bool>,
        subs: Arc<ConnectionSubs>,
        endpoint_id: iroh::EndpointId,
    ) -> Self {
        Self {
            kind: ConnectionKind::Peer(endpoint_id),
            greeted: true,
            subs,
            ..Self::new(notifier, closed)
        }
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn peer_endpoint(&self) -> Option<iroh::EndpointId> {
        match self.kind {
            ConnectionKind::Peer(id) => Some(id),
            ConnectionKind::Local | ConnectionKind::Operator => None,
        }
    }

    pub(crate) fn is_operator(&self) -> bool {
        !matches!(self.kind, ConnectionKind::Local)
    }

    #[cfg(test)]
    pub(crate) fn make_test_operator(&mut self) {
        self.greeted = true;
        self.kind = ConnectionKind::Operator;
    }

    /// An Inspect connection has completed hello without opening a Session or claiming a Run.
    pub(crate) fn is_inspect(&self) -> bool {
        self.greeted && self.session_id.is_none() && self.run_id.is_none()
    }

    /// Who is acting, for event data.
    pub fn actor(&self) -> &'static str {
        if self.is_operator() {
            "operator"
        } else if self.via_ui {
            "ui"
        } else {
            "orchestrator"
        }
    }

    /// Scope a single run control call to the target's session, preserving the actor
    /// and the connection's cancellation signal.
    pub(crate) fn operator_in(&self, session_id: String) -> Self {
        debug_assert!(self.is_operator() && self.is_inspect());
        Self {
            session_id: Some(session_id),
            ..self.clone()
        }
    }

    /// A context the supervisor acts with on its own behalf in `session_id` (advisor runs);
    /// the caller sets `run_id` and `depth`.
    pub(crate) fn internal(session_id: &str) -> Self {
        Self {
            via_ui: false,
            ..Self::acting_in(session_id)
        }
    }

    /// Context for an authenticated web UI request acting as the session's orchestrator.
    /// It has no socket connection, and `closed()` never resolves.
    pub fn acting_in(session_id: &str) -> Self {
        let (tx, _rx) = mpsc::channel(1);
        let (closed_tx, closed) = watch::channel(false);
        Self {
            session_id: Some(session_id.to_string()),
            greeted: true,
            run_id: None,
            depth: 0,
            notifier: Notifier::new(tx),
            closed,
            cancelled: None,
            via_ui: true,
            kind: ConnectionKind::Local,
            _keep: Some(Arc::new(closed_tx)),
            subs: Arc::default(),
        }
    }

    /// The same caller, but its disconnecting no longer ends what it started: for a workflow
    /// that keeps running after the call that began it has gone. Notifications still go to
    /// the client while it is there.
    pub fn detached(&self) -> Self {
        let (closed_tx, closed) = watch::channel(false);
        Self {
            closed,
            cancelled: None,
            _keep: Some(Arc::new(closed_tx)),
            ..self.clone()
        }
    }

    pub(crate) fn with_cancel(&self, cancelled: watch::Receiver<bool>) -> Self {
        Self {
            cancelled: Some(cancelled),
            ..self.clone()
        }
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancelled.as_ref().is_some_and(|c| *c.borrow())
    }

    /// Resolves when the client has disconnected (read EOF or write failure), the
    /// supervisor is shutting down, or this request was cancelled. Long-running handlers
    /// (for example `wait_agent`) should `select!` on this to stop waiting.
    pub async fn closed(&self) {
        let mut rx = self.closed.clone();
        if let Some(mut crx) = self.cancelled.clone() {
            tokio::select! {
                _ = rx.wait_for(|v| *v) => {}
                _ = crx.wait_for(|v| *v) => {}
            }
        } else {
            let _ = rx.wait_for(|v| *v).await;
        }
    }

    pub fn is_closed(&self) -> bool {
        *self.closed.borrow() || self.is_cancelled()
    }

    /// Connection-level close/shutdown signal (ignoring per-request cancellation).
    pub(crate) fn connection_closed(&self) -> watch::Receiver<bool> {
        self.closed.clone()
    }

    pub(crate) fn subscriptions(&self) -> &Arc<ConnectionSubs> {
        &self.subs
    }
}

/// Registry `method name -> async handler`. Later tasks register their tools here.
#[derive(Default)]
pub struct Router {
    map: RwLock<HashMap<String, Handler>>,
}

impl Router {
    /// Registers (or replaces) the handler for `method`.
    ///
    /// A handler keeps running after the client half-closes (EOF), so its reply can still
    /// be delivered, but it is dropped (aborted at an await point) when the write side
    /// fails or the supervisor shuts down. Handlers must therefore be cancel-safe, or hand
    /// their work to a detached task. Handlers that wait for long should `select!` on
    /// [`ConnCtx::closed`] to stop waiting once the client is gone. A panicking handler
    /// yields an INTERNAL_ERROR reply for that request only.
    pub fn register<F, Fut>(&self, method: &str, f: F)
    where
        F: Fn(ConnCtx, Value) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Value, RpcError>> + Send + 'static,
    {
        let handler: Handler = Arc::new(move |ctx, params| Box::pin(f(ctx, params)));
        self.map
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .insert(method.to_string(), handler);
    }

    fn get(&self, method: &str) -> Option<Handler> {
        self.map
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(method)
            .cloned()
    }
}

pub(crate) fn internal(e: impl std::fmt::Display) -> RpcError {
    RpcError::new(INTERNAL_ERROR, e.to_string())
}

fn into_response(id: Value, r: Result<Value, RpcError>) -> Response {
    match r {
        Ok(v) => Response {
            jsonrpc: so_core::proto::JSONRPC.to_string(),
            id,
            result: Some(v),
            error: None,
        },
        Err(e) => Response::err(id, e),
    }
}

/// `hello` mutates the connection context, so the connection loop runs it inline.
pub(crate) async fn handle_hello(
    state: &Arc<SupervisorState>,
    ctx: &mut ConnCtx,
    req: Request,
) -> Response {
    let r = hello(state, ctx, req.params).await;
    into_response(req.id, r)
}

/// What a connection that opened no session (`hello` with `inspect`) may call: reads, plus the
/// controls the CLI offers on any run (`runs cancel`, `join`), `ui_start` and `status`.
/// Everything else (spawning, messaging, review, fork) belongs to a session.
const INSPECT_METHODS: &[&str] = &[
    METHOD_STATUS,
    METHOD_ROUTE,
    METHOD_GET_RUN,
    METHOD_LIST_RUNS,
    METHOD_SUBSCRIBE,
    METHOD_UNSUBSCRIBE,
    METHOD_WAIT_AGENT,
    METHOD_READ_MESSAGES,
    METHOD_LIST_HARNESSES,
    METHOD_ACCOUNT_LIST,
    METHOD_LIST_AGENTS,
    METHOD_WORKFLOW_STATUS,
    METHOD_CANCEL_AGENT,
    METHOD_CANCEL_WORKFLOW,
    METHOD_JOIN_RUN,
    METHOD_UI_START,
    METHOD_DECIDER_GET,
    METHOD_DECIDER_SET,
    METHOD_DECIDER_TEST,
];
const OPERATOR_RUN_METHODS: &[&str] = &[
    so_core::proto::METHOD_NATIVE_CONTROL,
    METHOD_ACCEPT_RUN,
    METHOD_REJECT_RUN,
    METHOD_SEND_MESSAGE,
];

/// Every other method, run on a clone of the context.
pub(crate) async fn handle_other(
    state: &Arc<SupervisorState>,
    ctx: ConnCtx,
    req: Request,
) -> Response {
    // `hello` never gets here: the connection loop runs it through `handle_hello`.
    let method = req.method.as_str();
    #[cfg(target_os = "linux")]
    if let Some(result) = crate::mesh::handle_local(state, &ctx, method, &req.params).await {
        return into_response(req.id, result);
    }
    let account_operator_method = crate::handlers::accounts::OPERATOR_METHODS.contains(&method);
    let models_method = method == so_core::proto::METHOD_SYSTEM_ONE_OPENROUTER_MODELS;
    let settings_method = matches!(
        method,
        METHOD_LEVELS_GET | METHOD_LEVELS_PUT | METHOD_SYSTEM_ONE_GET | METHOD_SYSTEM_ONE_SET
    );
    let inspect_allowed = INSPECT_METHODS.contains(&method)
        || (ctx.is_operator()
            && (account_operator_method
                || settings_method
                || models_method
                || OPERATOR_RUN_METHODS.contains(&method)));
    let r = if !ctx.greeted {
        Err(RpcError::new(INVALID_REQUEST, "hello required"))
    } else if [
        METHOD_UI_START,
        METHOD_DECIDER_GET,
        METHOD_DECIDER_SET,
        METHOD_DECIDER_TEST,
    ]
    .contains(&req.method.as_str())
        && !ctx.is_inspect()
    {
        Err(RpcError::new(
            INVALID_REQUEST,
            format!(
                "{} requires a sessionless, runless inspect/operator connection",
                req.method
            ),
        ))
    } else if (account_operator_method || settings_method || models_method) && !ctx.is_operator() {
        Err(RpcError::new(
            INVALID_REQUEST,
            "an operator connection is required",
        ))
    } else if ctx.session_id.is_none() && !inspect_allowed {
        Err(RpcError::new(
            INVALID_REQUEST,
            format!(
                "this connection is read-only (inspect hello opened no session): {} needs one",
                req.method
            ),
        ))
    } else if [METHOD_DECIDER_GET, METHOD_DECIDER_SET, METHOD_DECIDER_TEST]
        .contains(&req.method.as_str())
    {
        handle_decider(state, &req.method, req.params).await
    } else if models_method {
        so_router::system_one::openrouter_models(&state.http)
            .await
            .map_err(|message| RpcError::new(so_core::proto::UNAVAILABLE, message))
            .and_then(|models| serde_json::to_value(models).map_err(internal))
    } else if settings_method {
        let state = Arc::clone(state);
        tokio::task::spawn_blocking(move || {
            handle_router_settings(&state, req.method.as_str(), req.params)
        })
        .await
        .map_err(internal)
        .and_then(|result| result)
    } else if req.method == METHOD_STATUS {
        status_result(state)
            .await
            .and_then(|r| serde_json::to_value(r).map_err(internal))
    } else if method == METHOD_ACCOUNT_LIST || account_operator_method {
        crate::handlers::accounts::handle(state, method, req.params).await
    } else if let Some(h) = state.router.get(&req.method) {
        h(ctx, req.params).await
    } else {
        Err(RpcError::new(
            METHOD_NOT_FOUND,
            format!("unknown method: {}", req.method),
        ))
    };
    into_response(req.id, r)
}

fn handle_router_settings(
    state: &SupervisorState,
    method: &str,
    params: Value,
) -> Result<Value, RpcError> {
    use crate::services::{config, system_one};
    match method {
        METHOD_LEVELS_GET => serde_json::to_value(config::get_levels(state)?).map_err(internal),
        METHOD_LEVELS_PUT => {
            let params: so_core::proto::PutLevelsParams = serde_json::from_value(params)
                .map_err(|e| RpcError::new(INVALID_PARAMS, format!("invalid params: {e}")))?;
            serde_json::to_value(config::put_levels(
                state,
                params.levels,
                params.routing_instruction,
            )?)
            .map_err(internal)
        }
        METHOD_SYSTEM_ONE_GET => serde_json::to_value(system_one::get(state)).map_err(internal),
        METHOD_SYSTEM_ONE_SET => {
            let patch = serde_json::from_value(params)
                .map_err(|_| RpcError::new(INVALID_PARAMS, "invalid System One settings"))?;
            serde_json::to_value(system_one::set(state, patch)?).map_err(internal)
        }
        _ => Err(RpcError::new(METHOD_NOT_FOUND, "unknown settings method")),
    }
}

async fn hello(
    state: &Arc<SupervisorState>,
    ctx: &mut ConnCtx,
    params: Value,
) -> Result<Value, RpcError> {
    if ctx.greeted {
        return Err(RpcError::new(INVALID_REQUEST, "hello already completed"));
    }
    let has_token = params.get("operator_token").is_some() || params.get("run_token").is_some();
    let p: HelloParams = serde_json::from_value(params).map_err(|e| {
        let message = if has_token {
            "invalid hello params".to_string()
        } else {
            format!("invalid hello params: {e}")
        };
        RpcError::new(INVALID_PARAMS, message)
    })?;
    if let Some(token) = p.operator_token.as_deref() {
        if !p.inspect || p.run_id.is_some() {
            return Err(RpcError::new(
                INVALID_REQUEST,
                "operator token requires inspect: true and no run_id",
            ));
        }
        if !bool::from(token_hash(token).ct_eq(&state.operator_token_hash)) {
            return Err(RpcError::new(INVALID_REQUEST, "invalid operator token"));
        }
        ctx.kind = ConnectionKind::Operator;
    }
    if p.inspect && p.run_id.is_none() {
        // Inspection only: no session row, so a `status` or `runs show` leaves no trace.
        ctx.greeted = true;
        let mut result = hello_result(state, String::new(), None, 0);
        result.operator = ctx.is_operator();
        return serde_json::to_value(result).map_err(internal);
    }
    let result = if let Some(run_id) = p.run_id {
        let id = run_id.clone();
        let run = state
            .db(move |s| s.get_run(&id))
            .await?
            .ok_or_else(|| RpcError::new(NOT_FOUND, format!("run not found: {run_id}")))?;
        let id = run.id.clone();
        let expected = state.db(move |s| s.get_run_token_hash(&id)).await?;
        let valid = p
            .run_token
            .as_deref()
            .zip(expected.as_deref())
            .is_some_and(|(token, hash)| {
                let actual = token_hash(token);
                bool::from(actual.as_slice().ct_eq(hash))
            });
        if !valid {
            return Err(RpcError::new(INVALID_REQUEST, "invalid run identity token"));
        }
        hello_result(
            state,
            run.session_id,
            Some(run.id),
            u32::try_from(run.depth).unwrap_or(0),
        )
    } else {
        let row = SessionRow {
            id: so_core::new_id(),
            kind: SessionKind::Orchestrator,
            client: p.client,
            cwd: Some(p.cwd),
            account: None,
            pid: p.pid.map(i64::from),
            started_at: chrono::Utc::now(),
            ended_at: None,
            status: "active".to_string(),
        };
        let id = row.id.clone();
        state.db(move |s| s.insert_session(&row)).await?;
        hello_result(state, id, None, 0)
    };
    ctx.greeted = true;
    ctx.session_id = Some(result.session_id.clone());
    ctx.run_id = result.run_id.clone();
    ctx.depth = u8::try_from(result.depth).unwrap_or(u8::MAX);
    serde_json::to_value(result).map_err(internal)
}

fn hello_result(
    state: &SupervisorState,
    session_id: String,
    run_id: Option<String>,
    depth: u32,
) -> HelloResult {
    HelloResult {
        operator: false,
        session_id,
        run_id,
        depth,
        build_id: Some(so_core::buildinfo::build_id().to_string()),
        stale: state.is_stale(),
    }
}

/// The `status` result: pid, version, uptime and counts.
pub async fn status_result(state: &Arc<SupervisorState>) -> Result<StatusResult, RpcError> {
    let (sessions, runs) = state
        .db(|s| {
            // Dead wrapper sessions are not active sessions.
            s.reap_dead_interactive_sessions()?;
            Ok((s.count_active_sessions()?, s.count_active_runs()?))
        })
        .await?;
    let stale_reason = state.stale_reason();
    Ok(StatusResult {
        build_id: Some(so_core::buildinfo::build_id().to_string()),
        stale: stale_reason.is_some(),
        stale_reason,
        pid: std::process::id(),
        version: env!("CARGO_PKG_VERSION").to_string(),
        uptime_s: state.started.elapsed().as_secs(),
        sessions: u32::try_from(sessions).unwrap_or(u32::MAX),
        active_runs: u32::try_from(runs).unwrap_or(u32::MAX),
    })
}

fn decider_rpc_error(error: crate::services::decider::DeciderError) -> RpcError {
    use crate::services::decider::DeciderError;
    match error {
        DeciderError::Invalid(message) => RpcError::new(INVALID_PARAMS, message),
        DeciderError::Internal(message) => RpcError::new(INTERNAL_ERROR, message),
    }
}

async fn handle_decider(
    state: &Arc<SupervisorState>,
    method: &str,
    params: Value,
) -> Result<Value, RpcError> {
    use crate::services::decider;
    match method {
        METHOD_DECIDER_GET => {
            let state = Arc::clone(state);
            let view =
                tokio::task::spawn_blocking(move || decider::view(&state.paths, &state.config))
                    .await
                    .map_err(internal)?
                    .map_err(decider_rpc_error)?;
            serde_json::to_value(view).map_err(internal)
        }
        METHOD_DECIDER_SET => {
            let patch = decider::DeciderPatch::from_value(params).map_err(decider_rpc_error)?;
            let state = Arc::clone(state);
            let view = tokio::task::spawn_blocking(move || {
                decider::set(&state.paths, &state.config, patch)
            })
            .await
            .map_err(internal)?
            .map_err(decider_rpc_error)?;
            serde_json::to_value(view).map_err(internal)
        }
        METHOD_DECIDER_TEST => {
            let request: decider::DeciderTestRequest = serde_json::from_value(params)
                .map_err(|_| RpcError::new(INVALID_PARAMS, "invalid decider test request"))?;
            let result = decider::test_decider(&state.paths, &state.http, request.prompt)
                .await
                .map_err(decider_rpc_error)?;
            serde_json::to_value(result).map_err(internal)
        }
        _ => Err(RpcError::new(METHOD_NOT_FOUND, "unknown decider method")),
    }
}
