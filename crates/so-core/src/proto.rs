//! JSON-RPC 2.0 over newline-delimited JSON between clients and the supervisor.

use std::collections::BTreeMap;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::report::{Checkpoint, RunReport};
use crate::types::{
    Choice, ErrorKind, Event, EventType, Harness, Headroom, Isolation, MessageKind, RunState,
};

pub const JSONRPC: &str = "2.0";

// Standard JSON-RPC error codes.
pub const PARSE_ERROR: i64 = -32700;
pub const INVALID_REQUEST: i64 = -32600;
pub const METHOD_NOT_FOUND: i64 = -32601;
pub const INVALID_PARAMS: i64 = -32602;
pub const INTERNAL_ERROR: i64 = -32603;
// Application error codes.
pub const DEPTH_LIMIT: i64 = -32001;
pub const CAP_EXCEEDED: i64 = -32002;
pub const NOT_FOUND: i64 = -32003;
pub const UNAVAILABLE: i64 = -32004;
/// A call took longer than its deadline.
pub const TIMEOUT: i64 = -32005;
/// A configured routing decider could not be reached (after its fallback model).
pub const DECIDER_UNREACHABLE: i64 = -32006;
/// A signed account entry would exceed the Mesh account or log budget.
pub const ACCOUNT_BUDGET: i64 = -32007;

// Method names.
pub const METHOD_HELLO: &str = "hello";
pub const METHOD_MESH_INVITE: &str = "mesh_invite";
pub const METHOD_MESH_JOIN: &str = "mesh_join";
pub const METHOD_MACHINE_SET: &str = "machine_set";
pub const METHOD_MESH_MACHINES: &str = "mesh_machines";
pub const METHOD_MESH_ACCOUNT: &str = "mesh_account";
/// Moves an account's login to another Machine (Operator connections only, SPEC 22.5).
pub const METHOD_MESH_ACCOUNT_MOVE: &str = "mesh_account_move";
/// Peer call: asks an account's Holder to hand it to a target Machine.
pub const METHOD_PEER_ACCOUNT_RELEASE: &str = "account_release";
/// Peer call: the Holder sends the auth files. The only place their bytes travel.
pub const METHOD_PEER_ACCOUNT_ACCEPT: &str = "account_accept";
/// Peer call: the Holder tells the target to drop a copy after a move failed.
pub const METHOD_PEER_ACCOUNT_ABORT: &str = "account_abort";
pub const METHOD_MESH_DISCONNECT: &str = "mesh_disconnect";
/// Peer calls for Remote runs (SPEC 22.6). Only a Mesh member may call them.
///
/// The origin asks what the host's Repo cache already has.
pub const METHOD_PEER_REPO_STATE: &str = "peer_repo_state";
/// The origin sends one chunk of a git bundle into the host's Repo cache.
pub const METHOD_PEER_REPO_PUT: &str = "peer_repo_put";
/// The origin starts a run on the host.
pub const METHOD_PEER_SPAWN: &str = "peer_spawn";
/// The origin reads the events of a Remote run (and its children) after a sequence number.
pub const METHOD_PEER_RUN_EVENTS: &str = "peer_run_events";
/// The origin reads a finished Remote run's result.
pub const METHOD_PEER_RUN_RESULT: &str = "peer_run_result";
/// The origin tells the host which events and result it has applied.
pub const METHOD_PEER_RUN_ACK: &str = "peer_ack";
/// The origin cancels a Remote run.
pub const METHOD_PEER_RUN_CANCEL: &str = "peer_run_cancel";
/// The origin sends a message to a Remote run.
pub const METHOD_PEER_RUN_MESSAGE: &str = "peer_run_message";
/// The origin accepts or rejects a Remote run at the review gate.
pub const METHOD_PEER_RUN_REVIEW: &str = "peer_run_review";
/// The origin prepares and reads a bundle of a Remote run's branch.
pub const METHOD_PEER_RUN_BUNDLE: &str = "peer_run_bundle";
pub const METHOD_STATUS: &str = "status";
pub const METHOD_ROUTE: &str = "route";
pub const METHOD_SPAWN_AGENT: &str = "spawn_agent";
pub const METHOD_WAIT_AGENT: &str = "wait_agent";
pub const METHOD_GET_RUN: &str = "get_run";
/// Queries persisted runs with filters and keyset pagination (socket API only).
pub const METHOD_LIST_RUNS: &str = "list_runs";
/// Opens a live event subscription on the current connection (socket API only).
pub const METHOD_SUBSCRIBE: &str = "subscribe";
/// Closes a live event subscription on the current connection (socket API only).
pub const METHOD_UNSUBSCRIBE: &str = "unsubscribe";
/// Server-pushed event for an active subscription.
pub const NOTIFICATION_SUBSCRIPTION_EVENT: &str = "subscription/event";
/// Server-pushed notice that events were dropped because the connection write queue filled.
pub const NOTIFICATION_SUBSCRIPTION_LAGGED: &str = "subscription/lagged";
pub const METHOD_SEND_MESSAGE: &str = "send_message";
pub const METHOD_READ_MESSAGES: &str = "read_messages";
pub const METHOD_NATIVE_CONTROL: &str = "native_control";

/// A control targets the exact live run. Approval handles expire with their turn.
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub enum NativeControl {
    Interrupt {
        run: String,
    },
    Decide {
        run: String,
        request_id: String,
        allow: bool,
    },
}

pub const METHOD_CANCEL_AGENT: &str = "cancel_agent";
pub const METHOD_ACCEPT_RUN: &str = "accept_run";
pub const METHOD_REJECT_RUN: &str = "reject_run";
pub const METHOD_FORK_AGENT: &str = "fork_agent";
pub const METHOD_LIST_HARNESSES: &str = "list_harnesses";
pub const METHOD_LIST_AGENTS: &str = "list_agents";
pub const METHOD_RUN_WORKFLOW: &str = "run_workflow";
pub const METHOD_WORKFLOW_STATUS: &str = "workflow_status";
/// An extension of SPEC 13 (which lists no way to stop a workflow): not an MCP tool, only
/// the CLI (`workflow cancel`) and the web API use it.
pub const METHOD_CANCEL_WORKFLOW: &str = "cancel_workflow";
pub const METHOD_REPORT_PROGRESS: &str = "report_progress";
pub const METHOD_ASK_PARENT: &str = "ask_parent";
/// A run asks the advisor (the top level's model) for a hint (ADR-0018).
pub const METHOD_ASK_ADVISOR: &str = "ask_advisor";
/// Returns the command a person runs to join a run (CLI `join`).
pub const METHOD_JOIN_RUN: &str = "join_run";
/// Reads the decider settings (inspect connections only).
pub const METHOD_DECIDER_GET: &str = "decider_get";
/// Changes the decider settings (inspect connections only).
pub const METHOD_DECIDER_SET: &str = "decider_set";
/// Sends one live request to the decider (inspect connections only).
pub const METHOD_DECIDER_TEST: &str = "decider_test";
pub const METHOD_LEVELS_GET: &str = "levels_get";
pub const METHOD_LEVELS_PUT: &str = "levels_put";
pub const METHOD_SYSTEM_ONE_GET: &str = "system_one_get";
pub const METHOD_SYSTEM_ONE_SET: &str = "system_one_set";
pub const METHOD_SYSTEM_ONE_OPENROUTER_MODELS: &str = "system_one_openrouter_models";

/// Updates one provider selection. A present API key is written to SO's private storage.
#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SystemOnePatch {
    pub provider: Option<crate::config::SystemOneProvider>,
    pub model: Option<String>,
    pub account_id: Option<String>,
    pub api_key: Option<String>,
}

impl std::fmt::Debug for SystemOnePatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SystemOnePatch([REDACTED])")
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SystemOneView {
    pub provider: crate::config::SystemOneProvider,
    pub model: String,
    pub account_id: Option<String>,
    pub key_configured: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PutLevelsParams {
    pub levels: Vec<crate::config::Level>,
    pub routing_instruction: String,
}

/// Lists accounts with the same details as the full harnesses view.
pub const METHOD_ACCOUNT_LIST: &str = "account_list";
pub const METHOD_ACCOUNT_ADD: &str = "account_add";
pub const METHOD_ACCOUNT_ENABLE: &str = "account_enable";
pub const METHOD_ACCOUNT_DISABLE: &str = "account_disable";
pub const METHOD_ACCOUNT_FLAG: &str = "account_flag";
pub const METHOD_ACCOUNT_REMOVE: &str = "account_remove";
pub const METHOD_ACCOUNT_LOGIN_START: &str = "account_login_start";
pub const METHOD_ACCOUNT_LOGIN_POLL: &str = "account_login_poll";
pub const METHOD_ACCOUNT_LOGIN_CANCEL: &str = "account_login_cancel";
/// Starts the web UI inside the supervisor (CLI `ui`).
pub const METHOD_UI_START: &str = "ui_start";
/// JSON-RPC notification to cancel an in-flight request on the connection.
pub const NOTIFICATION_CANCEL_REQUEST: &str = "$/cancel_request";

fn jsonrpc() -> String {
    JSONRPC.to_string()
}

/// A JSON-RPC request. `id` is a number or a string.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct Request {
    #[serde(default = "jsonrpc")]
    pub jsonrpc: String,
    pub id: Value,
    pub method: String,
    #[serde(default)]
    pub params: Value,
}

impl std::fmt::Debug for Request {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut debug = f.debug_struct("Request");
        debug
            .field("jsonrpc", &self.jsonrpc)
            .field("id", &self.id)
            .field("method", &self.method);
        if matches!(
            self.method.as_str(),
            METHOD_HELLO
                | METHOD_MESH_JOIN
                | METHOD_MESH_ACCOUNT
                | METHOD_PEER_ACCOUNT_ACCEPT
                | METHOD_SYSTEM_ONE_SET
                | METHOD_DECIDER_SET
        ) {
            debug.field("params", &"[REDACTED]");
        } else {
            debug.field("params", &self.params);
        }
        debug.finish()
    }
}

/// Local Operator requests. Only the resulting typed, portable fields enter the Peer log.
#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub enum MeshAccountMutation {
    Add {
        harness: Harness,
        name: Option<String>,
        count: u32,
        home: Option<String>,
        cap: Option<u32>,
        priority: Option<i32>,
        pools: Option<Vec<String>>,
    },
    Import {
        harness: Harness,
        name: String,
        home: String,
    },
    Patch {
        name: String,
        cap: Option<u32>,
        priority: Option<i32>,
        enabled: Option<bool>,
        pools: Option<Vec<String>>,
    },
    Flag {
        name: String,
        pool: Option<String>,
        until: Option<chrono::DateTime<chrono::Utc>>,
        reason: Option<String>,
    },
    Remove {
        name: String,
        purge: bool,
    },
}

impl MeshAccountMutation {
    pub fn name(&self) -> Option<&str> {
        match self {
            Self::Add { name, .. } => name.as_deref(),
            Self::Import { name, .. }
            | Self::Patch { name, .. }
            | Self::Flag { name, .. }
            | Self::Remove { name, .. } => Some(name),
        }
    }
}

#[derive(Serialize, Deserialize)]
pub struct MeshAccountResult {
    pub created: Vec<crate::AccountFile>,
    pub error: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
}

/// `so account move <name> <machine> [--force]`.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MeshAccountMove {
    pub name: String,
    pub machine: String,
    #[serde(default)]
    pub force: bool,
    /// Old supervisors reject this field before acting on a force request.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub verified_fencing: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MeshAccountMoveResult {
    pub name: String,
    pub machine: String,
    pub holder_epoch: u64,
    /// Retained for clients of the previous protocol. Verified moves return false.
    pub forced: bool,
    /// Verified moves transfer the login and return false.
    pub login_required: bool,
}

/// Returns whether `target` has the syntax of a Mesh Invite code (`<digit>-<word>-<word>`).
pub fn is_invite_code(target: &str) -> bool {
    let mut segments = target.split('-');
    let (Some(digit), Some(first), Some(second), None) = (
        segments.next(),
        segments.next(),
        segments.next(),
        segments.next(),
    ) else {
        return false;
    };
    matches!(digit.as_bytes(), [b'0'..=b'9'])
        && [first, second].iter().all(|word| {
            !word.is_empty() && word.len() <= 32 && word.bytes().all(|b| b.is_ascii_lowercase())
        })
}

/// Returns whether `target` is a Mesh Invite link or code.
pub fn is_mesh_invite_target(target: &str) -> bool {
    target.starts_with("so://") || is_invite_code(target)
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct MeshJoinParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub link: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

impl std::fmt::Debug for MeshJoinParams {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MeshJoinParams")
            .field("link", &self.link.as_ref().map(|_| "[REDACTED]"))
            .field("code", &self.code.as_ref().map(|_| "[REDACTED]"))
            .field("name", &self.name)
            .finish()
    }
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct MeshInviteResult {
    pub link: String,
    pub code: String,
    pub expires: i64,
}

impl std::fmt::Debug for MeshInviteResult {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MeshInviteResult")
            .field("link", &"[REDACTED]")
            .field("code", &"[REDACTED]")
            .field("expires", &self.expires)
            .finish()
    }
}

#[derive(Serialize, Deserialize)]
pub struct MachineRow {
    #[serde(default)]
    pub priority: i32,
    #[serde(default = "machine_enabled")]
    pub enabled: bool,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub queued: Option<u32>,
    pub name: String,
    pub endpoint_id: String,
    #[serde(rename = "self")]
    pub is_self: bool,
    pub status: String,
    pub runs: Option<u32>,
    pub cap: Option<u32>,
    pub held_accounts: Option<u32>,
    pub so_version: String,
    pub status_age_s: Option<u64>,
}

fn machine_enabled() -> bool {
    true
}

impl Request {
    pub fn new(
        id: impl Into<Value>,
        method: &str,
        params: impl Serialize,
    ) -> serde_json::Result<Self> {
        Ok(Self {
            jsonrpc: jsonrpc(),
            id: id.into(),
            method: method.to_string(),
            params: serde_json::to_value(params)?,
        })
    }
}

/// A JSON-RPC notification: a request without an id and without a response.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Notification {
    #[serde(default = "jsonrpc")]
    pub jsonrpc: String,
    pub method: String,
    #[serde(default)]
    pub params: Value,
}

/// A JSON-RPC error object.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct RpcError {
    pub code: i64,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
}

impl RpcError {
    pub fn new(code: i64, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            data: None,
        }
    }
}

/// A JSON-RPC response carrying either `result` or `error`.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct Response {
    #[serde(default = "jsonrpc")]
    pub jsonrpc: String,
    pub id: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<RpcError>,
}

impl std::fmt::Debug for Response {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut debug = f.debug_struct("Response");
        debug.field("jsonrpc", &self.jsonrpc).field("id", &self.id);
        if self.result.as_ref().is_some_and(|result| {
            result
                .get("link")
                .and_then(Value::as_str)
                .is_some_and(|link| link.starts_with("so://join/"))
                || result.get("code").and_then(Value::as_str).is_some()
        }) {
            debug.field("result", &"[REDACTED]");
        } else {
            debug.field("result", &self.result);
        }
        debug.field("error", &self.error).finish()
    }
}

impl Response {
    pub fn ok(id: Value, result: impl Serialize) -> serde_json::Result<Self> {
        Ok(Self {
            jsonrpc: jsonrpc(),
            id,
            result: Some(serde_json::to_value(result)?),
            error: None,
        })
    }

    pub fn err(id: Value, error: RpcError) -> Self {
        Self {
            jsonrpc: jsonrpc(),
            id,
            result: None,
            error: Some(error),
        }
    }
}

fn is_false(b: &bool) -> bool {
    !*b
}

fn yes() -> bool {
    true
}

// ---------------------------------------------------------------- params

#[derive(Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct HelloParams {
    pub client: String,
    pub cwd: String,
    #[serde(default)]
    pub run_id: Option<String>,
    /// Secret proof for `run_id`; never included in a hello result or public run view.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_token: Option<String>,
    /// Secret proof for an Operator connection. Only valid on a runless inspect hello.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operator_token: Option<String>,
    #[serde(default)]
    pub pid: Option<u32>,
    /// Read or control calls only: no session row is opened (SPEC 3.1: only `mcp` opens a
    /// session at startup), so `spawn_agent` and `run_workflow` are refused on the connection.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub inspect: bool,
}

impl std::fmt::Debug for HelloParams {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HelloParams")
            .field("client", &self.client)
            .field("cwd", &self.cwd)
            .field("run_id", &self.run_id)
            .field("run_token", &self.run_token.as_ref().map(|_| "[REDACTED]"))
            .field(
                "operator_token",
                &self.operator_token.as_ref().map(|_| "[REDACTED]"),
            )
            .field("pid", &self.pid)
            .field("inspect", &self.inspect)
            .finish()
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct HelloResult {
    #[serde(default, skip_serializing_if = "is_false")]
    pub operator: bool,
    pub session_id: String,
    #[serde(default)]
    pub run_id: Option<String>,
    pub depth: u32,
    /// Build id of the daemon's executable (see `buildinfo`); absent from older daemons.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub build_id: Option<String>,
    /// Set when the daemon's executable was replaced on disk after it started.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub stale: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct StatusResult {
    pub pid: u32,
    pub version: String,
    pub uptime_s: u64,
    pub sessions: u32,
    pub active_runs: u32,
    /// Build id of the daemon's executable; absent from older daemons.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub build_id: Option<String>,
    /// The daemon's executable was replaced on disk after it started: it runs old code.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub stale: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stale_reason: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RouteParams {
    pub prompt: String,
    /// Agent profile name the work is for; the decider sees it as `agent` (default `worker`).
    #[serde(default)]
    pub agent: Option<String>,
    /// Choice ids to drop from the eligible set.
    #[serde(default)]
    pub exclude: Vec<String>,
    /// Account names to skip (failover). A choice left with no account is ineligible.
    #[serde(default)]
    pub exclude_accounts: Vec<String>,
    #[serde(default)]
    pub harness: Option<String>,
    #[serde(default)]
    pub account: Option<String>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub effort: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum RouteSource {
    Clef,
    Jev,
    #[serde(rename = "openrouter")]
    OpenRouter,
    Heuristic,
    Pinned,
}

impl RouteSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Clef => "clef",
            Self::Jev => "jev",
            Self::OpenRouter => "openrouter",
            Self::Heuristic => "heuristic",
            Self::Pinned => "pinned",
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct RouteUsage {
    #[serde(default)]
    pub input_tokens: u64,
    #[serde(default)]
    pub output_tokens: u64,
    #[serde(default)]
    pub cost: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct RouteAlternative {
    pub choice_id: String,
    #[serde(default)]
    pub account: Option<String>,
    /// Not set today: alternatives are listed in routing order (the rest of the level, then
    /// other eligible choices), not scored.
    #[serde(default)]
    pub score: Option<f64>,
}

/// Result of `route` (SPEC 8.3 step 6).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct RouteResult {
    pub choice_id: String,
    pub harness: Harness,
    pub account: String,
    pub model: String,
    #[serde(default)]
    pub effort: Option<String>,
    pub source: RouteSource,
    pub rationale: String,
    #[serde(default)]
    pub confidence: Option<f64>,
    /// The decider's per-anchor probabilities, keyed "0" to "4".
    #[serde(default)]
    pub probabilities: BTreeMap<String, f64>,
    /// Complexity 0 to 100; `source` says whether the decider or the heuristic estimated it.
    #[serde(default)]
    pub complexity: Option<f64>,
    /// Name of the level the complexity falls in (or is nearest to).
    #[serde(default)]
    pub level: Option<String>,
    /// Task family classified by the decider, if available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_family: Option<crate::config::TaskFamily>,
    /// Task family probabilities from the decider, keyed by task family name.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub task_family_probabilities: BTreeMap<String, f64>,
    #[serde(default)]
    pub usage: RouteUsage,
    #[serde(default)]
    pub alternatives: Vec<RouteAlternative>,
    #[serde(default)]
    pub config_fingerprint: String,
    /// The decider model that produced the answer (the response's model id when it gave one).
    /// Also set when its answer was rejected; absent for pinned and key-less routing.
    #[serde(default)]
    pub decider_model: Option<String>,
    /// The decider models in effect for this call and where each came from. Absent when no
    /// decider was configured (no key) and for pinned calls.
    #[serde(default)]
    pub decider_models: Option<crate::config::JevModels>,
    /// Usable accounts of the chosen choice, best first (`account` is the first). Failover
    /// walks this list, then re-routes with `exclude_accounts`.
    #[serde(default)]
    pub ranked_accounts: Vec<String>,
    /// The answer came from the supervisor's decision cache. A failed backend earlier in the
    /// route can still contribute to `usage`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub decider_cached: bool,
}

/// Parameters of `spawn_agent` (SPEC 7.2).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SpawnParams {
    /// Task brief; required unless `agent` supplies one.
    #[serde(default)]
    pub prompt: Option<String>,
    /// Custom agent name.
    #[serde(default)]
    pub agent: Option<String>,
    /// `auto` (default) or a harness name.
    #[serde(default)]
    pub harness: Option<String>,
    #[serde(default)]
    pub account: Option<String>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub effort: Option<String>,
    /// Relative to the caller's cwd; subagents must stay inside their run's worktree/cwd.
    #[serde(default)]
    pub cwd: Option<String>,
    #[serde(default)]
    pub isolation: Option<Isolation>,
    /// JSON Schema for the final result.
    #[serde(default)]
    pub output_schema: Option<Value>,
    // The MCP surface keeps the item schema short. The supervisor validates each object.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(with = "Option<Vec<BTreeMap<String, Value>>>")]
    pub checkpoints: Option<Vec<Checkpoint>>,
    /// Final message in free prose instead of the RunReport JSON.
    #[serde(default, skip_serializing_if = "is_false")]
    pub prose_result: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub review: bool,
    /// `"ci"`, `"pr_threads"` or `"cmd:<shell command>"`. Only depth-0 callers may use `cmd:`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub checks: Vec<String>,
    /// Max check retries before marking blocked; defaults to `review.check_attempts`.
    #[serde(default)]
    pub check_attempts: Option<u32>,
    /// Block until the run finishes.
    #[serde(default, skip_serializing_if = "is_false")]
    pub wait: bool,
    #[serde(default)]
    pub max_turns: Option<u32>,
    /// Duration string such as `30m`.
    #[serde(default)]
    pub timeout: Option<String>,
    /// Short label for the UI.
    #[serde(default)]
    pub name: Option<String>,
    /// Mesh Machine to run on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub machine: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct SpawnResult {
    pub run_id: String,
    pub state: RunState,
    /// Final result, present when `wait` was set and the run finished.
    #[serde(default)]
    pub result: Option<Value>,
    /// Non-fatal notes for the caller, e.g. a dirty tree or a missing git repository.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
    /// Why the run failed, when `wait` was set and it did.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_kind: Option<ErrorKind>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WaitParams {
    pub runs: Vec<String>,
    #[serde(default)]
    pub timeout_ms: Option<u64>,
    /// Include routine progress in updates and return when progress is posted (default true).
    /// With `false`, progress notifications are streamed to the client, but routine progress
    /// does not end the wait or appear in updates.
    #[serde(default = "yes")]
    pub include_progress: bool,
    /// MCP only: include full result and report in finished entries. The supervisor ignores it.
    #[serde(default, skip_serializing_if = "is_false")]
    pub verbose: bool,
}

impl Default for WaitParams {
    fn default() -> Self {
        Self {
            runs: Vec::new(),
            timeout_ms: None,
            include_progress: true,
            verbose: false,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct WaitResult {
    /// Run ids that finished.
    #[serde(default)]
    pub finished: Vec<String>,
    /// Progress and question events posted while waiting.
    #[serde(default)]
    pub updates: Vec<Event>,
    #[serde(default)]
    pub timed_out: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RunRef {
    pub run: String,
}

/// Params of `get_run`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct GetRunParams {
    /// Run id or unique prefix.
    pub run: String,
    /// Include `diff`: what the run changed in its worktree (default false).
    #[serde(default)]
    pub diff: bool,
    /// Include only the changed-files/stat summary, without computing or returning the patch.
    /// Ignored when `diff` is also set (that still returns the full diff).
    #[serde(default)]
    pub diff_stat: bool,
    /// MCP only: return the full record instead of the short view. The supervisor ignores it.
    #[serde(default, skip_serializing_if = "is_false")]
    pub verbose: bool,
}

/// Params of `accept_run`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AcceptParams {
    /// Run id or unique prefix.
    pub run: String,
    /// Also merge the run's branch into the branch the base checkout is on (default false).
    /// Refused, with the run left at the review gate, when the base checkout has tracked
    /// changes or is on another branch, or when the merge conflicts (it is aborted).
    #[serde(default)]
    pub merge: bool,
}

/// Result of `accept_run`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct AcceptResult {
    pub ok: bool,
    /// The run's branch was merged by this call.
    #[serde(default)]
    pub merged: bool,
    /// The run's branch when its work is still unmerged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    /// The command that merges `branch`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub merge_command: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

/// What a run changed: `get_run` with `diff: true` (patch) or `diff_stat: true` (stat only,
/// in which case `patch` is empty).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct RunDiff {
    /// The commit the diff starts from (the merge base of the run's branch).
    pub base: String,
    pub branch: String,
    /// `git diff --stat`, plus a line per untracked file.
    pub stat: String,
    /// Committed and uncommitted changes, truncated at 64 KiB; empty in stat-only mode.
    pub patch: String,
    #[serde(default)]
    pub truncated: bool,
    /// Why the diff could not be made (the other fields are then empty).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct UsageTotals {
    #[serde(default)]
    pub input_tokens: u64,
    #[serde(default)]
    pub output_tokens: u64,
    #[serde(default)]
    pub cost: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct MachineAttempt {
    pub machine: String,
    pub outcome: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct RunView {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub machine_attempts: Vec<MachineAttempt>,
    pub run_id: String,
    /// Session the run belongs to.
    #[serde(default)]
    pub session_id: String,
    pub state: RunState,
    #[serde(default)]
    pub harness: Option<Harness>,
    #[serde(default)]
    pub account: Option<String>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub recent_events: Vec<Event>,
    #[serde(default)]
    pub result: Option<Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub checkpoints: Vec<Checkpoint>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub report: Option<RunReport>,
    #[serde(default)]
    pub usage: UsageTotals,
    #[serde(default)]
    pub worktree: Option<String>,
    #[serde(default)]
    pub branch: Option<String>,
    #[serde(default)]
    pub join_command: Option<String>,
    /// What the run changed (`get_run` with `diff: true`, for a run with a worktree).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub diff: Option<RunDiff>,
    /// Directory the join command runs in.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub join_cwd: Option<String>,
    /// Names (never values) of the environment variables the join command sets.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub join_env: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default)]
    pub depth: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_run: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_kind: Option<ErrorKind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at: Option<chrono::DateTime<chrono::Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<chrono::DateTime<chrono::Utc>>,
    /// Messages sent to or from the run, oldest first.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub messages: Vec<MessageView>,
    /// The Mesh Machine that runs it, for a Remote run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub machine: Option<String>,
}

/// Result of `join_run`: the command a person runs to join a run. Secrets travel only in
/// `env`; `Debug` prints names only.
#[derive(Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct JoinResult {
    pub argv: Vec<String>,
    #[serde(default)]
    pub env: Vec<(String, String)>,
    pub cwd: String,
}

impl std::fmt::Debug for JoinResult {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JoinResult")
            .field("argv", &self.argv)
            .field(
                "env_keys",
                &self.env.iter().map(|(k, _)| k.as_str()).collect::<Vec<_>>(),
            )
            .field("cwd", &self.cwd)
            .finish()
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SendMessageParams {
    pub run: String,
    pub text: String,
    #[serde(default)]
    pub kind: Option<MessageKind>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct MessageView {
    pub id: String,
    #[serde(default)]
    pub from_run: Option<String>,
    #[serde(default)]
    pub to_run: Option<String>,
    pub kind: MessageKind,
    pub body: String,
    pub created_at: chrono::DateTime<chrono::Utc>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct EmptyParams {}

/// Parameters of `list_harnesses`. The brief reply is the default; the full free-model catalog
/// is opt-in because most dispatches only need the configured choices.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ListHarnessesParams {
    /// Include the full free-model catalog (`free_models`) in the brief reply. Configured
    /// choices still carry their own `free` flag either way.
    #[serde(default)]
    pub free_models: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ReadMessagesResult {
    #[serde(default)]
    pub messages: Vec<MessageView>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct AckResult {
    pub ok: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RejectParams {
    pub run: String,
    pub feedback: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ForkParams {
    pub run: String,
    pub prompt: String,
}

/// Sign-in state from an auth-file existence check.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum SignInState {
    SignedIn,
    SignedOut,
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct AccountView {
    pub name: String,
    pub harness: Harness,
    pub signed_in: SignInState,
    pub enabled: bool,
    /// Kept for the orchestrator and excluded from automatic routing.
    #[serde(default, skip_serializing_if = "is_false")]
    pub reserved: bool,
    pub cap: u32,
    /// Slot-holding runs plus active interactive sessions.
    pub active_runs: u32,
    #[serde(default)]
    pub headroom: Vec<Headroom>,
    /// Set when this account could not be inspected (e.g. an unreadable account file);
    /// the other fields are then placeholders.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// Routing priority (lower is tried first).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub priority: Option<i32>,
    /// Quota pools of the account (agy: gemini and claude).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pools: Option<Vec<String>>,
    /// Active manual or automatic cooldowns.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub flags: Option<Vec<AccountFlag>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub holder: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub holder_epoch: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct AccountsListResult {
    pub accounts: Vec<AccountView>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AccountAddParams {
    pub name: String,
    pub harness: Harness,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub home: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cap: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub priority: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pools: Option<Vec<String>>,
}

/// Account name for enable, disable and login start.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AccountNameParams {
    pub name: String,
}

/// A cooldown end as an RFC 3339 timestamp or a duration such as `2h`.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
pub enum AccountFlagUntil {
    At(chrono::DateTime<chrono::Utc>),
    Duration(crate::HumanDuration),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AccountFlagParams {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pool: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub until: Option<AccountFlagUntil>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub clear: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AccountRemoveParams {
    pub name: String,
    #[serde(default)]
    pub purge: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct AccountRemoveResult {
    pub removed: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AccountLoginRef {
    pub login_id: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum AccountLoginMode {
    Running,
    Manual,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct AccountLoginStart {
    pub login_id: String,
    pub mode: AccountLoginMode,
    pub command: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum AccountLoginState {
    Running,
    Succeeded,
    Failed,
    Cancelled,
    Expired,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct AccountLoginStatus {
    pub login_id: String,
    pub mode: AccountLoginMode,
    pub state: AccountLoginState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    pub output_tail: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signed_in: Option<SignInState>,
}

/// A cooldown on an account (or one of its pools).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct AccountFlag {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pool: Option<String>,
    pub until: chrono::DateTime<chrono::Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// Parameters of `ui_start`; unset fields fall back to `[ui]` in `config.toml`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct UiStartParams {
    #[serde(default)]
    pub bind: Option<String>,
    #[serde(default)]
    pub port: Option<u16>,
    #[serde(default)]
    pub token: Option<String>,
}

/// Result of `ui_start`: where the UI listens.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct UiStartResult {
    pub url: String,
    /// True when the UI was already running (the parameters were then ignored).
    pub already_running: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct HarnessesView {
    #[serde(default)]
    pub accounts: Vec<AccountView>,
    #[serde(default)]
    pub choices: Vec<Choice>,
    /// Set when the daemon's executable was replaced after it started; `stale_reason` says
    /// what to do.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub stale: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stale_reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct AgentView {
    pub name: String,
    #[serde(default)]
    pub description: String,
    /// Where the agent was found: `user`, `superorchestrator` or `claude` (read-only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    /// The harness the agent asks for (`auto` or a harness name).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub harness: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct AgentsView {
    #[serde(default)]
    pub agents: Vec<AgentView>,
}

/// Parameters of `run_workflow` (SPEC 11): a saved workflow by `name`, or an inline `script`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RunWorkflowParams {
    /// A saved workflow (`<config>/workflows/<name>.js` or `.superorchestrator/workflows`).
    /// Subagent callers may use only workflows from the user config directory.
    #[serde(default)]
    pub name: Option<String>,
    /// Inline JavaScript instead of a saved one. Only depth-0 callers may supply this.
    #[serde(default)]
    pub script: Option<String>,
    /// Passed to the script as `args`.
    #[serde(default)]
    pub args: Option<Value>,
    /// Block until the workflow finishes (default). With `false` the id comes back at once;
    /// follow it with `workflow_status`.
    #[serde(default = "yes")]
    pub wait: bool,
    /// Ignore cached steps and run everything again (new results are still cached).
    #[serde(default)]
    pub fresh: bool,
}

impl Default for RunWorkflowParams {
    fn default() -> Self {
        Self {
            name: None,
            script: None,
            args: None,
            wait: true,
            fresh: false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct RunWorkflowResult {
    pub id: String,
    /// `running`, `succeeded`, `failed` or `cancelled`.
    #[serde(default)]
    pub state: Option<String>,
    /// The script's return value, when it finished successfully.
    #[serde(default)]
    pub result: Option<Value>,
    /// Why it failed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WorkflowStatusParams {
    /// A workflow run id or a unique prefix of it.
    pub id: String,
}

/// One `agent()` call of a workflow run.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct WorkflowStep {
    /// Order in which the script started the step.
    pub index: u32,
    /// The phase the step ran in, or `step N`.
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phase: Option<String>,
    /// `queued`, `running`, `waiting`, `stalled`, `succeeded`, `failed`, `cached` or `cancelled`.
    pub state: String,
    /// The run behind the step; none for a cached step.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<chrono::DateTime<chrono::Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<chrono::DateTime<chrono::Utc>>,
}

/// A workflow run in a list.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct WorkflowRunView {
    pub id: String,
    pub name: String,
    pub state: String,
    pub started_at: chrono::DateTime<chrono::Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<chrono::DateTime<chrono::Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
}

/// State, steps and result of a workflow run (`workflow_status`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct WorkflowStatusResult {
    pub id: String,
    #[serde(default)]
    pub name: String,
    /// `running`, `succeeded`, `failed` or `cancelled`.
    pub state: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<chrono::DateTime<chrono::Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<chrono::DateTime<chrono::Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(default)]
    pub result: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(default)]
    pub steps: Vec<WorkflowStep>,
}

/// The payload of the `workflow` message on the web stream: a run changed state or one of
/// its steps did.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct WorkflowEventData {
    pub id: String,
    pub name: String,
    pub state: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step: Option<WorkflowStep>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    pub ts: chrono::DateTime<chrono::Utc>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ReportProgressParams {
    pub step: String,
    pub status: String,
    #[serde(default)]
    pub note: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AskAdvisorParams {
    /// What you tried and where you are stuck (at most 4000 characters).
    pub question: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct AskAdvisorResult {
    pub hint: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AskParentParams {
    pub question: String,
    #[serde(default)]
    pub options: Option<Vec<String>>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct AskParentResult {
    /// The answer text, or `timeout` when `runs.ask_timeout` elapsed.
    pub answer: String,
    #[serde(default)]
    pub timed_out: bool,
}

/// Parameters of `list_runs`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ListRunsParams {
    /// Filter to these states; empty matches all states.
    #[serde(default)]
    pub states: Vec<RunState>,
    /// Filter to this session id.
    #[serde(default)]
    pub session: Option<String>,
    /// Filter to runs whose `worktree_repo` equals this path or whose `cwd` is equal to or under it.
    #[serde(default)]
    pub repo: Option<String>,
    /// Filter to direct children of this parent run id.
    #[serde(default)]
    pub parent_run: Option<String>,
    /// Include only runs with `created_at >= since`.
    #[serde(default)]
    pub since: Option<chrono::DateTime<chrono::Utc>>,
    /// Page size (default 50, clamped to 1..=500).
    #[serde(default)]
    pub limit: Option<u32>,
    /// Opaque keyset cursor returned by a previous `list_runs` call.
    #[serde(default)]
    pub cursor: Option<String>,
}

/// Compact metadata summary of one run returned by `list_runs`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct RunSummary {
    pub id: String,
    pub session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_run: Option<String>,
    #[serde(default)]
    pub depth: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<String>,
    pub harness: Harness,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort: Option<String>,
    pub state: RunState,
    #[serde(default)]
    pub review: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repo: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_kind: Option<ErrorKind>,
    pub created_at: chrono::DateTime<chrono::Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<chrono::DateTime<chrono::Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<chrono::DateTime<chrono::Utc>>,
    /// Redacted, normalized prompt excerpt (at most 200 characters).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
}

/// Result of `list_runs`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ListRunsResult {
    #[serde(default)]
    pub runs: Vec<RunSummary>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

/// Parameters of `subscribe`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SubscribeParams {
    /// Run ids or unique prefixes; `None` subscribes to all visible runs.
    #[serde(default)]
    pub runs: Option<Vec<String>>,
    /// Event types to receive; `None` subscribes to all event types.
    #[serde(default)]
    pub types: Option<Vec<EventType>>,
}

/// Result of `subscribe`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct SubscribeResult {
    pub subscription_id: String,
}

/// Parameters of `unsubscribe`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct UnsubscribeParams {
    pub subscription_id: String,
}

/// Notification payload for `subscription/event`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct SubscriptionEvent {
    pub subscription_id: String,
    pub seq: u64,
    pub event: Event,
}

/// Notification payload for `subscription/lagged`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct SubscriptionLagged {
    pub subscription_id: String,
    pub dropped: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_round_trip() {
        let r = Request::new(1, METHOD_GET_RUN, RunRef { run: "r1".into() }).unwrap();
        let line = serde_json::to_string(&r).unwrap();
        assert!(!line.contains('\n'));
        let back: Request = serde_json::from_str(&line).unwrap();
        assert_eq!(back, r);
        assert_eq!(back.jsonrpc, "2.0");
        let p: RunRef = serde_json::from_value(back.params).unwrap();
        assert_eq!(p.run, "r1");
    }

    #[test]
    fn response_result_and_error_shapes() {
        let ok = Response::ok(Value::from("a"), AckResult { ok: true }).unwrap();
        let s = serde_json::to_string(&ok).unwrap();
        assert!(s.contains("\"result\"") && !s.contains("\"error\""));
        assert_eq!(serde_json::from_str::<Response>(&s).unwrap(), ok);

        let err = Response::err(Value::from(2), RpcError::new(NOT_FOUND, "no such run"));
        let s = serde_json::to_string(&err).unwrap();
        assert!(s.contains("-32003") && !s.contains("\"result\""));
        assert_eq!(serde_json::from_str::<Response>(&s).unwrap(), err);
    }

    #[test]
    fn notification_has_no_id() {
        let n = Notification {
            jsonrpc: jsonrpc(),
            method: "event".into(),
            params: serde_json::json!({"a": 1}),
        };
        let s = serde_json::to_string(&n).unwrap();
        assert!(!s.contains("\"id\""));
        assert_eq!(serde_json::from_str::<Notification>(&s).unwrap(), n);
    }

    #[test]
    fn error_codes() {
        assert_eq!(
            [
                PARSE_ERROR,
                INVALID_REQUEST,
                METHOD_NOT_FOUND,
                INVALID_PARAMS,
                INTERNAL_ERROR
            ],
            [-32700, -32600, -32601, -32602, -32603]
        );
        assert_eq!(
            [DEPTH_LIMIT, CAP_EXCEEDED, NOT_FOUND, UNAVAILABLE],
            [-32001, -32002, -32003, -32004]
        );
    }

    #[test]
    fn params_reject_unknown_fields() {
        assert!(serde_json::from_str::<SpawnParams>(r#"{"prompt":"x","bogus":1}"#).is_err());
        let p: SpawnParams =
            serde_json::from_str(r#"{"prompt":"x","isolation":"none","review":true}"#).unwrap();
        assert_eq!(p.isolation, Some(Isolation::None));
        assert!(p.review && !p.wait);
    }

    #[test]
    fn spawn_params_schema_generation() {
        let schema = schemars::schema_for!(SpawnParams);
        let v = serde_json::to_value(&schema).unwrap();
        let props = v["properties"].as_object().unwrap();
        for k in [
            "prompt",
            "agent",
            "harness",
            "account",
            "model",
            "effort",
            "cwd",
            "isolation",
            "output_schema",
            "checkpoints",
            "review",
            "checks",
            "wait",
            "max_turns",
            "timeout",
            "name",
        ] {
            assert!(props.contains_key(k), "missing {k}");
        }
        assert_eq!(v["additionalProperties"], serde_json::json!(false));
    }

    #[test]
    fn route_result_round_trip() {
        let r = RouteResult {
            choice_id: "c".into(),
            harness: Harness::Agy,
            account: "agy-a".into(),
            model: "m".into(),
            effort: None,
            source: RouteSource::Heuristic,
            rationale: "why".into(),
            confidence: None,
            probabilities: BTreeMap::new(),
            complexity: None,
            level: None,
            task_family: None,
            task_family_probabilities: BTreeMap::new(),
            usage: RouteUsage::default(),
            alternatives: vec![],
            config_fingerprint: "f".into(),
            decider_model: None,
            decider_models: None,
            ranked_accounts: vec![],
            decider_cached: false,
        };
        let j = serde_json::to_string(&r).unwrap();
        assert_eq!(serde_json::from_str::<RouteResult>(&j).unwrap(), r);
        assert!(j.contains("\"source\":\"heuristic\""));
    }

    #[test]
    fn hello_debug_never_discloses_run_token() {
        let hello: super::HelloParams = serde_json::from_value(serde_json::json!({
            "client": "test", "cwd": "/", "run_id": "r", "run_token": "private-test-token"
        }))
        .unwrap();
        let debug = format!("{hello:?}");
        assert!(!debug.contains("private-test-token"));
        assert!(debug.contains("[REDACTED]"));
    }

    #[test]
    fn wait_params_default_and_round_trip() {
        let p: WaitParams = serde_json::from_str(r#"{"runs":["r1"]}"#).unwrap();
        assert!(p.include_progress);
        assert_eq!(p.runs, vec!["r1"]);
        assert_eq!(p.timeout_ms, None);

        let quiet: WaitParams =
            serde_json::from_str(r#"{"runs":["r1"],"include_progress":false}"#).unwrap();
        assert!(!quiet.include_progress);

        let explicit_true: WaitParams =
            serde_json::from_str(r#"{"runs":["r1"],"include_progress":true}"#).unwrap();
        assert!(explicit_true.include_progress);
    }

    #[test]
    fn list_runs_and_subscribe_params_reject_unknown_fields() {
        let lr: ListRunsParams = serde_json::from_str("{}").unwrap();
        assert!(lr.states.is_empty());
        assert!(serde_json::from_str::<ListRunsParams>(r#"{"bogus":1}"#).is_err());

        let sub: SubscribeParams = serde_json::from_str("{}").unwrap();
        assert!(sub.runs.is_none());
        assert!(sub.types.is_none());
        assert!(serde_json::from_str::<SubscribeParams>(r#"{"bogus":1}"#).is_err());

        assert!(serde_json::from_str::<UnsubscribeParams>(r#"{"subscription_id":"s1"}"#).is_ok());
        assert!(
            serde_json::from_str::<UnsubscribeParams>(r#"{"subscription_id":"s1","bogus":1}"#)
                .is_err()
        );
    }

    #[test]
    fn subscription_notifications_round_trip() {
        let ev = SubscriptionEvent {
            subscription_id: "sub-1".into(),
            seq: 42,
            event: Event {
                id: "ev-1".into(),
                session_id: "sess-1".into(),
                run_id: Some("run-1".into()),
                ts: chrono::Utc::now(),
                event_type: EventType::RunQueued,
                data: serde_json::json!({"ok": true}),
            },
        };
        let s = serde_json::to_string(&ev).unwrap();
        assert_eq!(serde_json::from_str::<SubscriptionEvent>(&s).unwrap(), ev);

        let lagged = SubscriptionLagged {
            subscription_id: "sub-1".into(),
            dropped: 7,
        };
        let s = serde_json::to_string(&lagged).unwrap();
        assert_eq!(
            serde_json::from_str::<SubscriptionLagged>(&s).unwrap(),
            lagged
        );
    }

    #[test]
    fn mesh_invite_and_join_debug_redacts_secrets() {
        let invite = MeshInviteResult {
            link: "so://join/SECRET_TICKET".into(),
            code: "7-cobalt-otter".into(),
            expires: 123,
        };
        let invite_dbg = format!("{invite:?}");
        assert!(!invite_dbg.contains("SECRET_TICKET"));
        assert!(!invite_dbg.contains("7-cobalt-otter"));
        assert!(invite_dbg.contains("[REDACTED]"));

        let join = MeshJoinParams {
            link: None,
            code: Some("7-cobalt-otter".into()),
            name: Some("b".into()),
        };
        let join_dbg = format!("{join:?}");
        assert!(!join_dbg.contains("7-cobalt-otter"));
        assert!(join_dbg.contains("[REDACTED]"));

        let resp = Response::ok(Value::from(1), &invite).unwrap();
        let resp_dbg = format!("{resp:?}");
        assert!(!resp_dbg.contains("SECRET_TICKET"));
        assert!(!resp_dbg.contains("7-cobalt-otter"));

        let code_only_resp = Response::ok(
            Value::from(1),
            serde_json::json!({"code": "7-cobalt-otter"}),
        )
        .unwrap();
        assert!(!format!("{code_only_resp:?}").contains("7-cobalt-otter"));

        assert!(is_invite_code("7-cobalt-otter"));
        assert!(!is_invite_code("12-cobalt-otter"));
        assert!(!is_invite_code("7-Cobalt-otter"));
        assert!(!is_invite_code("0196abcd-1234-7000"));
        assert!(is_mesh_invite_target("7-cobalt-otter"));
        assert!(is_mesh_invite_target("so://join/abc"));
    }
}
