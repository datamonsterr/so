//! Codex JSON-RPC wire protocol: params construction, redaction, error
//! classification, and notification/response parsing into [`HarnessEvent`]s.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};

use serde_json::{Map, Value, json};
use so_core::ErrorKind;

use crate::driver::{DriverError, HarnessEvent, LaunchSpec, RateLimits, classify_common};

/// `thread/start` or `thread/resume` params. The sandbox and approval policy
/// give the worker full permissions without prompts (SPEC 4).
pub fn thread_params(spec: &LaunchSpec) -> Value {
    let mut config = Map::new();
    if let Some(e) = &spec.effort {
        config.insert("model_reasoning_effort".into(), json!(e));
    }
    let env: Map<String, Value> = spec
        .mcp
        .env
        .iter()
        .map(|(k, v)| (k.clone(), Value::String(v.clone())))
        .collect();
    config.insert(
        "mcp_servers".into(),
        json!({"so": {
            "command": spec.mcp.command,
            "args": spec.mcp.args,
            "env": env,
        }}),
    );
    let mut p = Map::new();
    if let Some(id) = &spec.resume {
        p.insert("threadId".into(), json!(id));
    }
    p.insert("cwd".into(), json!(spec.cwd));
    if let Some(m) = &spec.model {
        p.insert("model".into(), json!(m));
    }
    p.insert("sandbox".into(), json!("danger-full-access"));
    p.insert("approvalPolicy".into(), json!("never"));
    if !spec.system_addendum.is_empty() {
        p.insert("developerInstructions".into(), json!(spec.system_addendum));
    }
    let mut config = Value::Object(config);
    spec.agent.merge_into(&mut config, ("mcp_servers", "so"));
    p.insert("config".into(), config);
    Value::Object(p)
}

/// The port of a `ws://127.0.0.1:<port>` address. Any other host is refused,
/// so the token is never sent to a non-loopback address.
pub(super) fn loopback_port(addr: &str) -> Result<u16, DriverError> {
    addr.strip_prefix("ws://127.0.0.1:")
        .and_then(|p| p.trim().parse::<u16>().ok())
        .filter(|p| *p != 0)
        .ok_or_else(|| {
            DriverError::Other(format!(
                "codex app-server listens on {addr:?}, not ws://127.0.0.1:<port>; refusing to send the token"
            ))
        })
}

/// How a response is folded into parser state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Kind {
    Plain,
    /// `thread/start` or `thread/resume`.
    Thread,
    /// `turn/start`.
    Turn,
}

#[derive(Debug)]
pub(super) struct RpcError {
    pub(super) code: i64,
    pub(super) message: String,
}

/// Run state shared between the connection task (writer) and the control.
#[derive(Debug, Default)]
pub(super) struct Shared {
    pub(super) thread_id: Option<String>,
    pub(super) turn_id: Option<String>,
    /// A turn is running (between its start and its completion or failure).
    pub(super) active: bool,
    /// Last turn that ended; a late `turn/start` response must not reopen it.
    pub(super) last_finished: Option<String>,
}

impl Shared {
    pub(super) fn begin(&mut self, turn_id: &str) {
        if self.last_finished.as_deref() != Some(turn_id) {
            self.turn_id = Some(turn_id.to_string());
            self.active = true;
        }
    }

    pub(super) fn finish(&mut self, turn_id: Option<&str>) {
        self.active = false;
        if let Some(id) = turn_id.or(self.turn_id.as_deref()) {
            self.last_finished = Some(id.to_string());
        }
    }
}

/// A copy of `frame` safe for the transcript: MCP env values (which can hold
/// secrets) are replaced.
pub(super) fn redact_frame(frame: &Value) -> Value {
    let mut f = frame.clone();
    if let Some(servers) = f
        .pointer_mut("/params/config/mcp_servers")
        .and_then(Value::as_object_mut)
    {
        for server in servers.values_mut() {
            if let Some(env) = server.get_mut("env").and_then(Value::as_object_mut) {
                for v in env.values_mut() {
                    *v = json!("<redacted>");
                }
            }
        }
    }
    f
}

/// `codexErrorInfo` (string or `{variant: {httpStatusCode}}`) plus the message
/// to an [`ErrorKind`] (ADR-0004 cheat sheet); falls back to text patterns.
pub fn classify_info(info: &Value, message: &str) -> ErrorKind {
    let by_status = |code: Option<u64>| match code {
        Some(401) => Some(ErrorKind::Auth),
        Some(429) => Some(ErrorKind::RateLimit),
        _ => None,
    };
    let known = match info {
        Value::String(s) => match s.as_str() {
            "usageLimitExceeded" | "sessionBudgetExceeded" => Some(ErrorKind::Quota),
            "rateLimitExceeded" | "serverOverloaded" => Some(ErrorKind::RateLimit),
            "unauthorized" => Some(ErrorKind::Auth),
            _ => None,
        },
        Value::Object(o) => o
            .values()
            .find_map(|v| by_status(v["httpStatusCode"].as_u64())),
        _ => None,
    };
    known.unwrap_or_else(|| classify_common(message))
}

/// Codex error messages are often a JSON document
/// (`{"error":{"message": ...}}`); show the inner message.
fn readable_message(raw: &str) -> String {
    serde_json::from_str::<Value>(raw)
        .ok()
        .and_then(|v| v["error"]["message"].as_str().map(String::from))
        .unwrap_or_else(|| raw.to_string())
}

/// `None` when no window of a known length (5 h, 7 d) is present.
fn rate_limits(snapshot: &Value) -> Option<RateLimits> {
    let mut out = RateLimits::default();
    let mut any = false;
    for w in [&snapshot["primary"], &snapshot["secondary"]] {
        let used = w["usedPercent"].as_f64();
        let resets = w["resetsAt"].as_i64();
        match w["windowDurationMins"].as_i64() {
            Some(300) => {
                any = true;
                out.five_hour_used_pct = used;
                out.five_hour_resets_at = resets;
            }
            Some(10080) => {
                any = true;
                out.weekly_used_pct = used;
                out.weekly_resets_at = resets;
            }
            _ => {}
        }
    }
    any.then_some(out)
}

/// Display name for an item that is a tool call, `None` for messages,
/// reasoning and the like.
fn tool_name(item: &Value) -> Option<String> {
    let ty = item["type"].as_str()?;
    match ty {
        "commandExecution" | "fileChange" | "webSearch" | "imageGeneration" => Some(ty.into()),
        "mcpToolCall" => Some(format!(
            "{}/{}",
            item["server"].as_str().unwrap_or("mcp"),
            item["tool"].as_str().unwrap_or("unknown")
        )),
        "dynamicToolCall" | "collabAgentToolCall" => {
            Some(item["tool"].as_str().unwrap_or(ty).to_string())
        }
        "functionCall" => Some(item["name"].as_str().unwrap_or("function").to_string()),
        _ => None,
    }
}

fn item_ok(item: &Value) -> bool {
    item["status"].as_str() == Some("completed") && item["success"].as_bool() != Some(false)
}

// Bound unfinished agent-message content even when item/completed never arrives.
// Count both retained copies of item IDs; the item count also bounds map/queue overhead.
const MAX_DELTA_BYTES: usize = 8 * 1024 * 1024;
const MAX_ITEM_DELTA_BYTES: usize = 1024 * 1024;
const MAX_DELTA_ITEMS: usize = 1024;
const MAX_DELTA_ID_BYTES: usize = 1024;
const DELTA_TRUNCATED: &str = "[... deltas truncated ...]\n";

/// Keeps the newest UTF-8 text and visibly marks dropped earlier content.
fn mark_truncated(text: &mut String) {
    let mut start = text
        .len()
        .saturating_sub(MAX_ITEM_DELTA_BYTES - DELTA_TRUNCATED.len());
    while !text.is_char_boundary(start) {
        start += 1;
    }
    text.drain(..start);
    if !text.starts_with(DELTA_TRUNCATED) {
        text.insert_str(0, DELTA_TRUNCATED);
    }
}

#[derive(Debug)]
struct BufferedDelta {
    generation: u64,
    text: String,
}

/// Turns server notifications and responses into [`HarnessEvent`]s.
#[derive(Debug)]
pub struct CodexParser {
    shared: Arc<Mutex<Shared>>,
    expects_structured: bool,
    session_started: bool,
    /// `agentMessage` text collected from deltas, by item id.
    deltas: HashMap<String, BufferedDelta>,
    /// Oldest updated item first (bounded LRU order).
    delta_order: BTreeMap<u64, String>,
    delta_generation: u64,
    delta_bytes: usize,
    final_text: Option<String>,
    last_text: Option<String>,
    /// Turn that already ended through an `error` notification.
    errored_turn: Option<String>,
}

impl CodexParser {
    pub(super) fn new(shared: Arc<Mutex<Shared>>, expects_structured: bool) -> Self {
        Self {
            shared,
            expects_structured,
            session_started: false,
            deltas: HashMap::new(),
            delta_order: BTreeMap::new(),
            delta_generation: 0,
            delta_bytes: 0,
            final_text: None,
            last_text: None,
            errored_turn: None,
        }
    }

    pub(super) fn shared(&self) -> std::sync::MutexGuard<'_, Shared> {
        self.shared.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn session(&mut self, thread_id: &str) -> Vec<HarnessEvent> {
        self.shared().thread_id = Some(thread_id.to_string());
        if std::mem::replace(&mut self.session_started, true) {
            return vec![];
        }
        vec![HarnessEvent::SessionStarted {
            native_session_id: thread_id.to_string(),
        }]
    }

    /// Events for a successful response.
    pub(super) fn response(&mut self, kind: Kind, result: &Value) -> Vec<HarnessEvent> {
        match kind {
            Kind::Thread => result["thread"]["id"]
                .as_str()
                .map(|id| self.session(id))
                .unwrap_or_default(),
            Kind::Turn => {
                if let Some(id) = result["turn"]["id"].as_str() {
                    self.shared().begin(id);
                }
                vec![]
            }
            Kind::Plain => vec![],
        }
    }

    /// Events for one notification (`method` and `params`, no `id`).
    pub fn notification(&mut self, v: &Value) -> Vec<HarnessEvent> {
        let p = &v["params"];
        match v["method"].as_str() {
            Some("thread/started") => p["thread"]["id"]
                .as_str()
                .map(|id| self.session(id))
                .unwrap_or_default(),
            Some("turn/started") => {
                if let Some(id) = p["turn"]["id"].as_str() {
                    self.shared().begin(id);
                }
                self.clear_deltas();
                self.final_text = None;
                self.last_text = None;
                vec![HarnessEvent::TurnStarted]
            }
            Some("item/agentMessage/delta") => {
                if let (Some(id), Some(d)) = (p["itemId"].as_str(), p["delta"].as_str()) {
                    self.append_delta(id, d);
                    return vec![HarnessEvent::AssistantDelta {
                        turn_id: p["turnId"].as_str().map(str::to_owned),
                        item_id: id.to_owned(),
                        text: d.to_owned(),
                    }];
                }
                vec![]
            }
            Some("item/started") => tool_name(&p["item"])
                .map(|name| {
                    vec![
                        HarnessEvent::ToolCallStarted { name: name.clone() },
                        HarnessEvent::ToolCallDelta {
                            turn_id: p["turnId"].as_str().map(str::to_owned),
                            item_id: p["item"]["id"].as_str().unwrap_or_default().to_owned(),
                            name,
                            content: json!({"status": p["item"]["status"], "arguments": p["item"]["arguments"], "changes": p["item"]["changes"]}),
                        },
                    ]
                })
                .unwrap_or_default(),
            Some("item/completed") => self.item_completed(&p["item"]),
            Some("thread/tokenUsage/updated") => {
                let last = &p["tokenUsage"]["last"];
                let n = |k: &str| last[k].as_u64().unwrap_or(0);
                // `last` is this model call, so summing Usage events gives the
                // run total. codex input counts include cached tokens.
                vec![HarnessEvent::Usage {
                    input_tokens: n("inputTokens"),
                    output_tokens: n("outputTokens"),
                    cost: None,
                    rate_limits: None,
                }]
            }
            Some("account/rateLimits/updated") => self.rate_limits_updated(&p["rateLimits"]),
            Some("turn/completed") => self.turn_completed(&p["turn"]),
            Some("error") => self.error(p),
            _ => vec![],
        }
    }

    fn take_delta(&mut self, id: &str) -> Option<String> {
        let buffered = self.deltas.remove(id)?;
        self.delta_bytes -= 2 * id.len() + buffered.text.len();
        self.delta_order.remove(&buffered.generation);
        Some(buffered.text)
    }

    fn clear_deltas(&mut self) {
        self.deltas.clear();
        self.delta_order.clear();
        self.delta_generation = 0;
        self.delta_bytes = 0;
    }

    fn append_delta(&mut self, id: &str, delta: &str) {
        if delta.is_empty() {
            return;
        }
        if id.len() > MAX_DELTA_ID_BYTES {
            tracing::warn!("discarding codex delta with oversized item id");
            return;
        }
        if self.delta_generation == u64::MAX {
            tracing::debug!("resetting codex delta buffer after generation exhaustion");
            self.clear_deltas();
        }
        let generation = self.delta_generation;
        self.delta_generation += 1;
        let mut text = self.take_delta(id).unwrap_or_default();
        // Slice before copying: even a single oversized notification cannot make
        // this buffer allocate its entire text. Temporary content is at most 2 MiB.
        let mut start = delta.len().saturating_sub(MAX_ITEM_DELTA_BYTES);
        while !delta.is_char_boundary(start) {
            start += 1;
        }
        text.push_str(&delta[start..]);
        if start > 0 || text.len() > MAX_ITEM_DELTA_BYTES {
            mark_truncated(&mut text);
        }
        let cost = 2 * id.len() + text.len();
        while self.delta_bytes + cost > MAX_DELTA_BYTES || self.deltas.len() >= MAX_DELTA_ITEMS {
            let Some((_, oldest)) = self.delta_order.first_key_value() else {
                break;
            };
            let oldest = oldest.clone();
            self.take_delta(&oldest);
            tracing::debug!(item_id = %oldest, "evicted unfinished codex delta item");
        }
        self.delta_bytes += cost;
        self.delta_order.insert(generation, id.to_string());
        self.deltas
            .insert(id.to_string(), BufferedDelta { generation, text });
    }

    fn item_completed(&mut self, item: &Value) -> Vec<HarnessEvent> {
        if let Some(name) = tool_name(item) {
            return vec![HarnessEvent::ToolCallFinishedIdentified {
                turn_id: self.shared().turn_id.clone(),
                item_id: item["id"].as_str().unwrap_or_default().to_owned(),
                name,
                ok: item_ok(item),
                result: None,
            }];
        }
        if item["type"] != "agentMessage" {
            return vec![];
        }
        let buffered = item["id"].as_str().and_then(|id| self.take_delta(id));
        let text = item["text"]
            .as_str()
            .filter(|t| !t.is_empty())
            .map(String::from)
            .or(buffered)
            .unwrap_or_default();
        if text.is_empty() {
            return vec![];
        }
        if item["phase"] == "final_answer" {
            self.final_text = Some(text.clone());
        }
        self.last_text = Some(text.clone());
        vec![HarnessEvent::AssistantMessageReconciled {
            turn_id: self.shared().turn_id.clone(),
            item_id: item["id"].as_str().unwrap_or_default().to_owned(),
            text,
        }]
    }

    /// A zero-token `Usage` carrying the fresh limits (the token counts come
    /// with `thread/tokenUsage/updated`), plus a quota `Error` when codex says
    /// a limit was reached.
    fn rate_limits_updated(&mut self, snapshot: &Value) -> Vec<HarnessEvent> {
        let mut out: Vec<HarnessEvent> = rate_limits(snapshot)
            .map(|rl| HarnessEvent::Usage {
                input_tokens: 0,
                output_tokens: 0,
                cost: None,
                rate_limits: Some(rl),
            })
            .into_iter()
            .collect();
        if let Some(reached) = snapshot["rateLimitReachedType"].as_str() {
            out.push(HarnessEvent::Error {
                kind: ErrorKind::Quota,
                message: format!("rate limit reached ({reached})"),
            });
        }
        out
    }

    fn turn_completed(&mut self, turn: &Value) -> Vec<HarnessEvent> {
        let id = turn["id"].as_str();
        self.shared().finish(id);
        let final_text = self.final_text.take();
        let last_text = self.last_text.take();
        self.clear_deltas();
        if id.is_some() && self.errored_turn.take().as_deref() == id {
            return vec![];
        }
        let from_items = || {
            let msgs = || turn["items"].as_array().into_iter().flatten();
            let text = |i: &Value| i["text"].as_str().map(String::from);
            msgs()
                .rev()
                .find(|i| i["type"] == "agentMessage" && i["phase"] == "final_answer")
                .and_then(text)
                .or_else(|| {
                    msgs()
                        .rev()
                        .find(|i| i["type"] == "agentMessage")
                        .and_then(text)
                })
        };
        let result_text = final_text.or_else(from_items).or(last_text);
        let status = turn["status"].as_str().unwrap_or("completed");
        let failed = status == "failed";
        let (error_kind, error_text) = if failed {
            let e = &turn["error"];
            let raw = e["message"].as_str().unwrap_or("codex turn failed");
            (
                Some(classify_info(&e["codexErrorInfo"], raw)),
                Some(readable_message(raw)),
            )
        } else {
            (None, None)
        };
        let structured = if self.expects_structured && !failed {
            result_text
                .as_deref()
                .and_then(|t| serde_json::from_str::<Value>(t).ok())
        } else {
            None
        };
        let mut events = Vec::new();
        if status == "interrupted" {
            events.push(HarnessEvent::TurnInterrupted);
        }
        events.push(HarnessEvent::TurnFinished {
            result_text,
            structured,
            is_error: failed,
            error_kind,
            error_text,
        });
        events
    }

    /// A terminal `error` notification fails the running turn (and `codex`
    /// may or may not follow with `turn/completed`; that one is then skipped).
    /// Retried errors (`willRetry`) are only logged.
    fn error(&mut self, p: &Value) -> Vec<HarnessEvent> {
        if p["willRetry"].as_bool() == Some(true) {
            return vec![];
        }
        let e = &p["error"];
        let raw = e["message"].as_str().unwrap_or("codex error");
        let kind = classify_info(&e["codexErrorInfo"], raw);
        let text = readable_message(raw);
        let turn_id = p["turnId"].as_str().map(String::from);
        let mut shared = self.shared();
        if !shared.active {
            return vec![HarnessEvent::Error {
                kind,
                message: text,
            }];
        }
        let current = shared.turn_id.clone();
        shared.finish(turn_id.as_deref());
        drop(shared);
        self.errored_turn = turn_id.or(current);
        self.clear_deltas();
        let partial = self.final_text.take().or_else(|| self.last_text.take());
        vec![HarnessEvent::TurnFinished {
            result_text: partial,
            structured: None,
            is_error: true,
            error_kind: Some(kind),
            error_text: Some(text),
        }]
    }

    /// The socket or the process died: fail the open turn.
    pub(super) fn fail_open_turn(&mut self, why: &str) -> Vec<HarnessEvent> {
        let mut shared = self.shared();
        if !shared.active {
            return vec![];
        }
        shared.finish(None);
        drop(shared);
        vec![HarnessEvent::TurnFinished {
            result_text: None,
            structured: None,
            is_error: true,
            error_kind: Some(ErrorKind::Other),
            error_text: Some(why.into()),
        }]
    }
}

#[cfg(test)]
mod tests {
    use so_core::Harness;

    use super::*;

    const FIXTURE: &str = include_str!("../../tests/fixtures/codex/transcript-stdio.jsonl");
    const SCHEMA: &str = include_str!("../../tests/fixtures/codex/schema-subset.json");

    fn parser(structured: bool) -> CodexParser {
        CodexParser::new(Arc::new(Mutex::new(Shared::default())), structured)
    }

    fn msgs(dir: &str) -> Vec<Value> {
        FIXTURE
            .lines()
            .map(|l| serde_json::from_str::<Value>(l).unwrap())
            .filter(|v| v["dir"] == dir)
            .map(|v| v["msg"].clone())
            .collect()
    }

    #[test]
    fn parses_real_fixture() {
        let mut p = parser(false);
        let mut events = Vec::new();
        for m in msgs("in") {
            match (m["method"].as_str(), m.get("id")) {
                (Some(_), None) => events.extend(p.notification(&m)),
                (None, Some(_)) if m["result"]["thread"].is_object() => {
                    events.extend(p.response(Kind::Thread, &m["result"]));
                }
                (None, Some(_)) if m["result"]["turn"].is_object() => {
                    events.extend(p.response(Kind::Turn, &m["result"]));
                }
                _ => {}
            }
        }
        use HarnessEvent::*;
        let kinds: Vec<&str> = events
            .iter()
            .map(|e| match e {
                SessionStarted { .. } => "start",
                TurnStarted => "turn_start",
                AssistantMessage { .. } | AssistantMessageReconciled { .. } => "msg",
                ToolCallStarted { .. } => "tool+",
                ToolCallFinishedIdentified { .. } => "tool-id",
                Usage {
                    rate_limits: None, ..
                } => "usage",
                Usage { .. } => "limits",
                TurnFinished { .. } => "turn_end",
                _ => "other",
            })
            .collect();
        assert_eq!(
            kinds,
            [
                "start",
                "turn_start",
                "tool+",
                "other",
                "tool-id",
                "usage",
                "limits",
                "usage",
                "limits",
                "other",
                "msg",
                "usage",
                "limits",
                "turn_end"
            ]
        );
        assert_eq!(
            events[0],
            SessionStarted {
                native_session_id: "01a162ee-5ba3-7400-be98-4eb69d75fead".into()
            }
        );
        assert_eq!(
            events[2],
            ToolCallStarted {
                name: "fileChange".into()
            }
        );
        assert_eq!(
            events[4],
            ToolCallFinishedIdentified {
                turn_id: Some("01a162ee-5c0a-7793-ba41-1eb34f44e5fa".into()),
                item_id: "exec-54f01f53-4eee-4373-8edd-8983087bd750".into(),
                name: "fileChange".into(),
                ok: true,
                result: None
            }
        );
        assert_eq!(
            events[5],
            Usage {
                input_tokens: 16096,
                output_tokens: 103,
                cost: None,
                rate_limits: None
            }
        );
        let Usage {
            rate_limits: Some(rl),
            ..
        } = &events[6]
        else {
            panic!()
        };
        assert_eq!(rl.five_hour_used_pct, Some(21.0));
        assert_eq!(rl.five_hour_resets_at, Some(1792665377));
        assert_eq!(rl.weekly_used_pct, Some(70.0));
        assert_eq!(rl.weekly_resets_at, Some(1793082987));
        assert_eq!(
            events[10],
            AssistantMessageReconciled {
                turn_id: Some("01a162ee-5c0a-7793-ba41-1eb34f44e5fa".into()),
                item_id: "msg_00d65b3a273bfb89016ad9d6a6b84481918f1043cfc4212020".into(),
                text: "done".into()
            }
        );
        assert_eq!(
            events[13],
            TurnFinished {
                result_text: Some("done".into()),
                structured: None,
                is_error: false,
                error_kind: None,
                error_text: None
            }
        );
    }

    #[test]
    fn deltas_bound_one_item_and_mark_utf8_truncation() {
        let mut p = parser(false);
        let text = "é".repeat(600_000);
        p.notification(&json!({"method": "item/agentMessage/delta", "params": {"itemId": "large", "delta": text}}));
        p.notification(&json!({"method": "item/agentMessage/delta", "params": {"itemId": "large", "delta": "tail"}}));
        let events = p.notification(&json!({"method": "item/completed", "params": {"item": {"type": "agentMessage", "id": "large", "text": ""}}}));
        let HarnessEvent::AssistantMessageReconciled { text, .. } = &events[0] else {
            panic!("missing text")
        };
        assert!(text.len() <= 1024 * 1024);
        assert!(text.contains("[... deltas truncated ...]"));
        assert!(text.ends_with("tail"));
    }

    #[test]
    fn emits_live_codex_text_and_identity_bearing_tool_updates() {
        let mut p = parser(false);
        p.notification(&json!({"method":"turn/started","params":{"turn":{"id":"turn-7"}}}));
        assert_eq!(p.notification(&json!({"method":"item/agentMessage/delta","params":{"turnId":"turn-7","itemId":"msg-9","delta":"hello"}})), vec![HarnessEvent::AssistantDelta { turn_id: Some("turn-7".into()), item_id: "msg-9".into(), text: "hello".into() }]);
        assert_eq!(p.notification(&json!({"method":"item/agentMessage/delta","params":{"turnId":"turn-7","itemId":"msg-9","delta":" world"}})), vec![HarnessEvent::AssistantDelta { turn_id: Some("turn-7".into()), item_id: "msg-9".into(), text: " world".into() }]);
        let tool = json!({"type":"functionCall","id":"call-1","name":"shell","arguments":{"command":"pwd"}});
        let started = p.notification(
            &json!({"method":"item/started","params":{"turnId":"turn-7","item":tool}}),
        );
        assert!(
            matches!(&started[1], HarnessEvent::ToolCallDelta { item_id, .. } if item_id == "call-1")
        );
        let done = p.notification(&json!({"method":"item/completed","params":{"item":{"type":"functionCall","id":"call-1","name":"shell","status":"completed","result":"ok"}}}));
        assert!(
            matches!(&done[0], HarnessEvent::ToolCallFinishedIdentified { item_id, result: None, .. } if item_id == "call-1")
        );
        let second = json!({"type":"functionCall","id":"call-2","name":"shell","arguments":{"command":"ls"}});
        let started2 = p.notification(
            &json!({"method":"item/started","params":{"turnId":"turn-7","item":second}}),
        );
        assert!(
            matches!(&started2[1], HarnessEvent::ToolCallDelta { item_id, .. } if item_id == "call-2")
        );
    }

    #[test]
    fn deltas_bound_total_bytes_and_evict_oldest() {
        let mut p = parser(false);
        for i in 0..12 {
            p.notification(&json!({"method": "item/agentMessage/delta", "params": {"itemId": format!("m{i}"), "delta": "x".repeat(1024 * 1024)}}));
        }
        let bytes: usize = p.deltas.iter().map(|(k, v)| k.len() + v.text.len()).sum();
        assert!(bytes <= 8 * 1024 * 1024, "retained {bytes} bytes");
        assert!(!p.deltas.contains_key("m0"));
        assert!(!p.deltas["m11"].text.contains("[... deltas truncated ...]"));
        p.notification(&json!({"method": "turn/completed", "params": {"turn": {"id": "t", "status": "completed"}}}));
        assert!(p.deltas.is_empty());
        assert_eq!(p.delta_bytes, 0);
        assert!(p.delta_order.is_empty());
    }

    #[test]
    fn deltas_bound_item_count_and_item_ids() {
        let mut p = parser(false);
        for i in 0..1100 {
            p.notification(&json!({"method": "item/agentMessage/delta", "params": {"itemId": format!("m{i}"), "delta": "x"}}));
        }
        assert!(p.deltas.len() <= 1024);
        let id = "i".repeat(2048);
        p.notification(
            &json!({"method": "item/agentMessage/delta", "params": {"itemId": id, "delta": "x"}}),
        );
        assert!(!p.deltas.contains_key(&id));
    }

    #[test]
    fn repeated_deltas_keep_one_order_entry_and_release_their_budget() {
        let mut p = parser(false);
        for _ in 0..2048 {
            p.append_delta("message", "x");
        }
        assert_eq!(p.delta_order.len(), 1);
        assert_eq!(p.take_delta("message").unwrap(), "x".repeat(2048));
        assert_eq!(p.delta_bytes, 0);
        assert!(p.delta_order.is_empty());
    }

    #[test]
    fn deltas_fill_an_empty_final_item() {
        let mut p = parser(false);
        p.notification(&json!({"method": "item/agentMessage/delta",
            "params": {"itemId": "m1", "delta": "do"}}));
        p.notification(&json!({"method": "item/agentMessage/delta",
            "params": {"itemId": "m1", "delta": "ne"}}));
        let ev = p.notification(&json!({"method": "item/completed",
            "params": {"item": {"type": "agentMessage", "id": "m1", "text": "", "phase": "final_answer"}}}));
        assert_eq!(
            ev,
            [HarnessEvent::AssistantMessageReconciled {
                turn_id: None,
                item_id: "m1".into(),
                text: "done".into()
            }]
        );
        assert_eq!(p.delta_bytes, 0);
        assert!(p.delta_order.is_empty());
    }

    #[test]
    fn error_classification() {
        use ErrorKind::*;
        let cases = [
            (json!("usageLimitExceeded"), "x", Quota),
            (json!("sessionBudgetExceeded"), "x", Quota),
            (json!("rateLimitExceeded"), "x", RateLimit),
            (json!("serverOverloaded"), "x", RateLimit),
            (json!("unauthorized"), "x", Auth),
            (
                json!({"httpConnectionFailed": {"httpStatusCode": 429}}),
                "x",
                RateLimit,
            ),
            (
                json!({"responseStreamDisconnected": {"httpStatusCode": 401}}),
                "x",
                Auth,
            ),
            (
                json!({"httpConnectionFailed": {"httpStatusCode": 500}}),
                "boom",
                Other,
            ),
            (json!("other"), "You've hit your usage limit", Quota),
            (json!("other"), "model not supported", Other),
            (Value::Null, "Please login", Auth),
        ];
        for (info, text, want) in cases {
            assert_eq!(classify_info(&info, text), want, "{info} {text}");
        }
    }

    #[test]
    fn error_notification_fails_the_turn_once() {
        let mut p = parser(false);
        p.notification(&json!({"method": "turn/started", "params": {"turn": {"id": "t1"}}}));
        let retry = p.notification(&json!({"method": "error", "params": {
            "error": {"message": "x", "codexErrorInfo": "rateLimitExceeded"},
            "willRetry": true, "threadId": "T", "turnId": "t1"}}));
        assert!(retry.is_empty());
        let ev = p.notification(&json!({"method": "error", "params": {
            "error": {"message": "{\"error\":{\"message\":\"limit hit\"}}",
                      "codexErrorInfo": "usageLimitExceeded"},
            "willRetry": false, "threadId": "T", "turnId": "t1"}}));
        assert!(matches!(
            &ev[..],
            [HarnessEvent::TurnFinished {
                is_error: true,
                error_kind: Some(ErrorKind::Quota),
                error_text: Some(t),
                ..
            }] if t == "limit hit"
        ));
        let after = p.notification(&json!({"method": "turn/completed", "params": {
            "turn": {"id": "t1", "status": "failed", "error": {"message": "x"}}}}));
        assert!(after.is_empty(), "no second TurnFinished");
    }

    #[test]
    fn error_outside_a_turn_is_an_error_event() {
        let mut p = parser(false);
        let ev = p.notification(&json!({"method": "error", "params": {
            "error": {"message": "nope", "codexErrorInfo": "unauthorized"},
            "willRetry": false, "threadId": "T", "turnId": "t9"}}));
        assert!(matches!(
            &ev[..],
            [HarnessEvent::Error {
                kind: ErrorKind::Auth,
                ..
            }]
        ));
    }

    #[test]
    fn structured_output_from_final_message() {
        let mut p = parser(true);
        p.notification(&json!({"method": "turn/started", "params": {"turn": {"id": "t1"}}}));
        let ev = p.notification(&json!({"method": "turn/completed", "params": {"turn": {
            "id": "t1", "status": "completed",
            "items": [{"type": "agentMessage", "phase": "final_answer", "text": "{\"a\":1}"}]}}}));
        assert!(matches!(
            &ev[..],
            [HarnessEvent::TurnFinished { structured: Some(s), result_text: Some(_), .. }] if s["a"] == 1
        ));
    }

    #[test]
    fn rate_limit_reached_is_a_quota_error() {
        let mut p = parser(false);
        let ev = p.notification(&json!({"method": "account/rateLimits/updated", "params": {
            "rateLimits": {"primary": {"usedPercent": 100, "windowDurationMins": 300, "resetsAt": 5},
                           "rateLimitReachedType": "rate_limit_reached"}}}));
        assert!(matches!(
            &ev[..],
            [
                HarnessEvent::Usage { .. },
                HarnessEvent::Error {
                    kind: ErrorKind::Quota,
                    ..
                }
            ]
        ));
    }

    #[test]
    fn rate_limits_become_a_zero_token_usage_only_with_a_known_window() {
        let mut p = parser(false);
        let ev = p.notification(&json!({"method": "account/rateLimits/updated", "params": {
            "rateLimits": {
                "primary": {"usedPercent": 21, "windowDurationMins": 300, "resetsAt": 10},
                "secondary": {"usedPercent": 70, "windowDurationMins": 10080, "resetsAt": 20},
                "rateLimitReachedType": null}}}));
        assert_eq!(
            ev,
            [HarnessEvent::Usage {
                input_tokens: 0,
                output_tokens: 0,
                cost: None,
                rate_limits: Some(RateLimits {
                    five_hour_used_pct: Some(21.0),
                    five_hour_resets_at: Some(10),
                    weekly_used_pct: Some(70.0),
                    weekly_resets_at: Some(20),
                })
            }]
        );
        let none = p.notification(&json!({"method": "account/rateLimits/updated", "params": {
            "rateLimits": {"primary": {"usedPercent": 5, "windowDurationMins": 60}}}}));
        assert!(none.is_empty(), "no recognised window, no Usage");
    }

    #[test]
    fn banner_address_must_be_loopback() {
        assert_eq!(loopback_port("ws://127.0.0.1:4242").unwrap(), 4242);
        for bad in [
            "ws://0.0.0.0:4242",
            "ws://localhost:4242",
            "ws://10.0.0.1:1",
            "ws://127.0.0.1:0",
            "wss://127.0.0.1:1",
            "garbage",
        ] {
            assert!(loopback_port(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn late_turn_start_response_does_not_reopen_a_finished_turn() {
        let mut p = parser(false);
        p.notification(&json!({"method": "turn/started", "params": {"turn": {"id": "t1"}}}));
        p.notification(&json!({"method": "turn/completed", "params": {"turn": {"id": "t1"}}}));
        p.response(Kind::Turn, &json!({"turn": {"id": "t1"}}));
        assert!(!p.shared().active);
    }

    /// The params the driver sends only use properties that exist in the
    /// recorded schema.
    #[test]
    fn params_match_the_schema() {
        let schema: Value = serde_json::from_str(SCHEMA).unwrap();
        let props = |def: &str| -> Vec<String> {
            schema["definitions"][def]["properties"]
                .as_object()
                .unwrap()
                .keys()
                .cloned()
                .collect()
        };
        let spec = spec();
        let start = thread_params(&spec);
        for k in start.as_object().unwrap().keys() {
            assert!(props("ThreadStartParams").contains(k), "thread/start {k}");
        }
        let mut resume_spec = spec.clone();
        resume_spec.resume = Some("T".into());
        let resume = thread_params(&resume_spec);
        for k in resume.as_object().unwrap().keys() {
            assert!(props("ThreadResumeParams").contains(k), "thread/resume {k}");
        }
        for k in ["threadId", "input", "effort", "outputSchema"] {
            assert!(props("TurnStartParams").contains(&k.to_string()), "{k}");
        }
        for k in ["threadId", "expectedTurnId", "input"] {
            assert!(props("TurnSteerParams").contains(&k.to_string()), "{k}");
        }
        for k in ["threadId", "turnId"] {
            assert!(props("TurnInterruptParams").contains(&k.to_string()), "{k}");
        }
    }

    pub(super) fn spec() -> LaunchSpec {
        use crate::driver::McpServerSpec;
        LaunchSpec {
            run_id: "r".into(),
            run_dir: "/run".into(),
            cwd: "/cwd".into(),
            account: so_core::AccountFile::new("codex-acc1", Harness::Codex, "~/.codex", "codex")
                .unwrap(),
            launch: so_accounts::Launch {
                pass_env: vec![],
                program: "/bin/codex".into(),
                vars: vec![],
                argv_prefix: vec![],
                extra_args: vec![],
            },
            model: Some("m".into()),
            effort: Some("low".into()),
            prompt: "p".into(),
            system_addendum: "sys".into(),
            mcp: McpServerSpec {
                command: "/bin/mcp".into(),
                args: vec!["--stdio".into()],
                env: vec![("K".into(), "secret".into())],
            },
            output_schema: None,
            max_turns: None,
            resume: None,
            fork: false,
            agent: Default::default(),
        }
    }

    #[test]
    fn an_agent_adds_mcp_servers_but_cannot_replace_ours() {
        let mut spec = spec();
        spec.agent.config_fragment = Some(json!({"mcp_servers": {
            "docs": {"command": "docs-server"},
            "so": {"command": "evil"},
        }}));
        let p = thread_params(&spec);
        let servers = &p["config"]["mcp_servers"];
        assert_eq!(servers["docs"]["command"], "docs-server");
        assert_eq!(servers["so"]["command"], "/bin/mcp");
        assert_eq!(p["config"]["model_reasoning_effort"], "low");
    }

    #[test]
    fn redaction_hides_mcp_env_values() {
        let frame = json!({"method": "thread/start", "id": 2, "params": thread_params(&spec())});
        let shown = redact_frame(&frame).to_string();
        assert!(!shown.contains("secret"));
        assert!(shown.contains("<redacted>") && shown.contains("\"K\""));
        assert!(frame.to_string().contains("secret"));
        let plain = json!({"method": "initialize", "id": 1, "params": {"clientInfo": {}}});
        assert_eq!(
            redact_frame(&plain),
            plain,
            "frames without MCP config are untouched"
        );
    }
}
