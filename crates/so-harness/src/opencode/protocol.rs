//! opencode v2 wire protocol: config/model helpers, error classification,
//! SSE framing, and event mapping into [`HarnessEvent`]s.

use std::collections::{HashMap, HashSet};

use serde_json::{Map, Value, json};
use so_core::ErrorKind;

use crate::driver::{DriverError, HarnessEvent, LaunchSpec, classify_common};
use crate::process::TRUNCATED_MARK;

/// `{"mcp": ..., "permission": ...}` for `OPENCODE_CONFIG` (run-config.example.json).
pub(super) fn run_config(spec: &LaunchSpec) -> Value {
    let env: Map<String, Value> = spec
        .mcp
        .env
        .iter()
        .map(|(k, v)| (k.clone(), Value::String(v.clone())))
        .collect();
    let mut command = vec![Value::String(spec.mcp.command.display().to_string())];
    command.extend(spec.mcp.args.iter().cloned().map(Value::String));
    let mut config = json!({
        "$schema": "https://opencode.ai/config.json",
        "mcp": {"so": {
            "type": "local",
            "command": command,
            "environment": env,
            "enabled": true,
        }},
        "permission": {"*": "allow"},
    });
    spec.agent.merge_into(&mut config, ("mcp", "so"));
    config
}

/// Splits `provider/model` at the first slash.
pub(super) fn split_model(model: &str) -> Result<(String, String), DriverError> {
    match model.split_once('/') {
        Some((p, m)) if !p.is_empty() && !m.is_empty() => Ok((p.into(), m.into())),
        _ => Err(DriverError::Other(format!(
            "opencode model must be provider/model, got {model:?}"
        ))),
    }
}

pub(super) fn truncate(s: &str, max: usize) -> String {
    if s.len() <= max {
        return s.to_string();
    }
    let mut end = max;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}...[truncated]", &s[..end])
}

// ---------------------------------------------------------------------------
// Event mapping
// ---------------------------------------------------------------------------

/// Turns the server-wide v2 event stream into [`HarnessEvent`]s for one session.
#[derive(Debug)]
pub struct EventMapper {
    pub(super) session_id: String,
    expect_structured: bool,
    text_done: HashSet<String>,
    tool_names: HashMap<String, String>,
    tools_started: HashSet<String>,
    tools_finished: HashSet<String>,
    usage_done: HashSet<String>,
    active: bool,
    last_text: Option<String>,
    structured: Option<Value>,
}

pub(super) fn str_at<'a>(v: &'a Value, path: &[&str]) -> Option<&'a str> {
    path.iter()
        .try_fold(v, |v, k| v.get(*k))
        .and_then(Value::as_str)
}

fn num_at(v: &Value, path: &[&str]) -> u64 {
    path.iter()
        .try_fold(v, |v, k| v.get(*k))
        .and_then(Value::as_f64)
        .map_or(0, |n| n.max(0.0) as u64)
}

/// opencode rejects an unlisted model id with `Model not found: <id>. Did you mean: ...`
/// or `Model unavailable: <id>`. That is the run's configuration, not the account, so it is
/// checked before the shared patterns (the "did you mean" list can carry words those match).
pub(super) fn classify_text(text: &str) -> ErrorKind {
    let lower = text.to_lowercase();
    if lower.contains("model not found") || lower.contains("model unavailable") {
        ErrorKind::Config
    } else {
        classify_common(text)
    }
}

/// Kind and text of a v2 `session.execution.failed` `error` (`Session.StructuredError`).
fn classify_api_error(error: &Value) -> (ErrorKind, String) {
    let err_type = error.get("type").and_then(Value::as_str).unwrap_or("Error");
    let message = error.get("message").and_then(Value::as_str).unwrap_or("");
    let status = error.get("status").and_then(Value::as_u64);
    let has_retry_after = error.get("retryAfterMs").is_some_and(|v| !v.is_null());
    let text = match status {
        Some(s) => format!("{err_type} {s}: {message}"),
        None => format!("{err_type}: {message}"),
    };
    let kind = match (err_type, status) {
        (_, Some(402)) => ErrorKind::Quota,
        (_, Some(429)) | ("provider.free-limit", _) => ErrorKind::RateLimit,
        _ if has_retry_after => ErrorKind::RateLimit,
        (_, Some(401 | 403)) | ("provider.auth", _) => ErrorKind::Auth,
        ("provider.no-route", _) => ErrorKind::Config,
        _ => classify_text(&text),
    };
    (kind, text)
}

impl EventMapper {
    pub fn new(session_id: &str, expect_structured: bool) -> Self {
        Self {
            session_id: session_id.to_string(),
            expect_structured,
            text_done: HashSet::new(),
            tool_names: HashMap::new(),
            tools_started: HashSet::new(),
            tools_finished: HashSet::new(),
            usage_done: HashSet::new(),
            active: false,
            last_text: None,
            structured: None,
        }
    }

    /// Whether a turn is running (between `session.execution.started` and terminal event).
    pub fn active(&self) -> bool {
        self.active
    }

    /// Maps one `data:` payload. Unparseable payloads and other sessions'
    /// events yield nothing.
    pub fn map_line(&mut self, data: &str) -> Vec<HarnessEvent> {
        let Ok(v) = serde_json::from_str::<Value>(data) else {
            return vec![];
        };
        let kind = v.get("type").and_then(Value::as_str).unwrap_or("");
        let payload = v.get("data").unwrap_or(&Value::Null);
        let sid = str_at(payload, &["sessionID"]);
        // A `session.execution.failed` without a session id while a turn runs is ours:
        // the server has one session per run.
        let ours = sid == Some(self.session_id.as_str())
            || (sid.is_none() && kind == "session.execution.failed" && self.active);
        if !ours {
            return vec![];
        }
        let mut out = Vec::new();
        match kind {
            "session.execution.started" => {
                self.start_turn(&mut out);
            }
            "session.text.ended" => {
                if let (Some(mid), Some(text)) = (
                    str_at(payload, &["assistantMessageID"]),
                    str_at(payload, &["text"]),
                ) {
                    let ordinal = payload.get("ordinal").and_then(Value::as_u64).unwrap_or(0);
                    let part_id = format!("{mid}:{ordinal}");
                    self.assistant_text(&part_id, text.to_string(), &mut out);
                }
            }
            "session.tool.input.started" => {
                if let Some(id) = str_at(payload, &["id"]) {
                    let name = str_at(payload, &["name"]).unwrap_or("tool").to_string();
                    self.tool_names.insert(id.to_string(), name.clone());
                    if self.tools_started.insert(id.to_string()) {
                        out.push(HarnessEvent::ToolCallStarted { name });
                    }
                }
            }
            "session.tool.called" => {
                if let Some(id) = str_at(payload, &["id"])
                    && self.tools_started.insert(id.to_string())
                {
                    let name = self
                        .tool_names
                        .get(id)
                        .cloned()
                        .unwrap_or_else(|| "tool".to_string());
                    out.push(HarnessEvent::ToolCallStarted { name });
                }
            }
            "session.tool.success" | "session.tool.failed" => {
                if let Some(id) = str_at(payload, &["id"])
                    && self.tools_finished.insert(id.to_string())
                {
                    let name = self
                        .tool_names
                        .get(id)
                        .cloned()
                        .unwrap_or_else(|| "tool".to_string());
                    out.push(HarnessEvent::ToolCallFinished {
                        name,
                        ok: kind == "session.tool.success",
                    });
                }
            }
            "session.step.ended" => {
                if let Some(mid) = str_at(payload, &["assistantMessageID"])
                    && self.usage_done.insert(mid.to_string())
                {
                    let t = payload.get("tokens").unwrap_or(&Value::Null);
                    out.push(HarnessEvent::Usage {
                        input_tokens: num_at(t, &["input"])
                            + num_at(t, &["cache", "read"])
                            + num_at(t, &["cache", "write"]),
                        output_tokens: num_at(t, &["output"]) + num_at(t, &["reasoning"]),
                        cost: payload.get("cost").and_then(Value::as_f64),
                        rate_limits: None,
                    });
                }
            }
            "session.execution.interrupted" => {
                self.start_turn(&mut out);
                self.finish(
                    true,
                    Some(ErrorKind::Other),
                    Some("turn aborted".to_string()),
                    &mut out,
                );
            }
            "session.execution.failed" => {
                let error = payload.get("error").unwrap_or(&Value::Null);
                let (error_kind, text) = classify_api_error(error);
                self.start_turn(&mut out);
                self.finish(true, Some(error_kind), Some(text), &mut out);
            }
            // `session.execution.succeeded` and `session.idle` both end the turn; the
            // second one finds no active turn and is ignored.
            "session.execution.succeeded" | "session.idle" if self.active => {
                self.finish(false, None, None, &mut out);
            }
            _ => {}
        }
        out
    }

    /// The session was found idle after a reconnect (events were missed).
    pub fn on_idle_detected(&mut self) -> Vec<HarnessEvent> {
        let mut out = Vec::new();
        if self.active {
            self.finish(false, None, None, &mut out);
        }
        out
    }

    /// The stream ended; a running turn can no longer finish.
    pub fn on_stream_end(&mut self, reason: &str) -> Vec<HarnessEvent> {
        let mut out = Vec::new();
        if self.active {
            self.finish(
                true,
                Some(ErrorKind::Other),
                Some(reason.to_string()),
                &mut out,
            );
        }
        out
    }

    fn start_turn(&mut self, out: &mut Vec<HarnessEvent>) {
        if !self.active {
            self.active = true;
            self.last_text = None;
            self.structured = None;
            out.push(HarnessEvent::TurnStarted);
        }
    }

    fn finish(
        &mut self,
        is_error: bool,
        error_kind: Option<ErrorKind>,
        error_text: Option<String>,
        out: &mut Vec<HarnessEvent>,
    ) {
        self.active = false;
        let result_text = self.last_text.take();
        let mut structured = self.structured.take();
        if structured.is_none() && self.expect_structured && !is_error {
            structured = result_text
                .as_deref()
                .and_then(|t| serde_json::from_str(t.trim()).ok());
        }
        out.push(HarnessEvent::TurnFinished {
            result_text,
            structured,
            is_error,
            error_kind,
            error_text,
        });
    }

    fn assistant_text(&mut self, part_id: &str, text: String, out: &mut Vec<HarnessEvent>) {
        if text.is_empty() || !self.text_done.insert(part_id.to_string()) {
            return;
        }
        self.last_text = Some(text.clone());
        out.push(HarnessEvent::AssistantMessage { text });
    }
}

// ---------------------------------------------------------------------------
// SSE
// ---------------------------------------------------------------------------

/// One server-sent event: the raw lines of the block and the joined `data`.
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct Frame {
    pub(super) lines: Vec<String>,
    pub(super) data: Option<String>,
    /// A line or the whole event exceeded the size cap and was cut.
    pub(super) truncated: bool,
}

/// Splits a byte stream into SSE events. Chunk boundaries may fall anywhere,
/// including inside a UTF-8 sequence: bytes are only decoded per full line.
/// An event ends at a blank line; its `data:` lines are joined with `\n`.
pub(super) struct SseFramer {
    max: usize,
    buf: Vec<u8>,
    line_over: bool,
    cur: Frame,
    data: Vec<String>,
    size: usize,
}

impl SseFramer {
    pub(super) fn new(max: usize) -> Self {
        Self {
            max,
            buf: Vec::new(),
            line_over: false,
            cur: Frame::default(),
            data: Vec::new(),
            size: 0,
        }
    }

    pub(super) fn feed(&mut self, bytes: &[u8]) -> Vec<Frame> {
        let mut frames = Vec::new();
        for &b in bytes {
            if b != b'\n' {
                if self.buf.len() < self.max {
                    self.buf.push(b);
                } else {
                    self.line_over = true;
                }
            } else if let Some(f) = self.end_line() {
                frames.push(f);
            }
        }
        frames
    }

    fn end_line(&mut self) -> Option<Frame> {
        let mut line = String::from_utf8_lossy(&self.buf).into_owned();
        self.buf.clear();
        if line.ends_with('\r') {
            line.pop();
        }
        if std::mem::take(&mut self.line_over) {
            self.cur.truncated = true;
            line.push_str(TRUNCATED_MARK);
        }
        if line.is_empty() {
            if self.cur.lines.is_empty() && !self.cur.truncated {
                return None;
            }
            let mut f = std::mem::take(&mut self.cur);
            if !self.data.is_empty() {
                f.data = Some(self.data.join("\n"));
            }
            self.data.clear();
            self.size = 0;
            return Some(f);
        }
        self.size += line.len();
        if self.size > self.max {
            self.cur.truncated = true;
            return None;
        }
        if let Some(d) = line.strip_prefix("data:") {
            self.data.push(d.strip_prefix(' ').unwrap_or(d).to_string());
        }
        self.cur.lines.push(line);
        None
    }

    /// Lines of an unterminated event when the stream ends.
    pub(super) fn finish(&mut self) -> Vec<String> {
        let mut lines = std::mem::take(&mut self.cur.lines);
        if !self.buf.is_empty() {
            lines.push(String::from_utf8_lossy(&self.buf).into_owned());
        }
        *self = Self::new(self.max);
        lines
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SID: &str = "ses_1";

    fn ev(v: Value) -> String {
        v.to_string()
    }

    fn text_part(msg: &str, ordinal: u64, text: &str) -> String {
        ev(json!({
            "type": "session.text.ended",
            "data": {"sessionID": SID, "assistantMessageID": msg, "ordinal": ordinal, "text": text}
        }))
    }

    fn busy() -> String {
        ev(json!({"type": "session.execution.started", "data": {"sessionID": SID}}))
    }

    fn idle() -> String {
        ev(json!({"type": "session.idle", "data": {"sessionID": SID}}))
    }

    #[test]
    fn text_is_emitted_once_per_message_and_ordinal() {
        let mut m = EventMapper::new(SID, false);
        assert_eq!(m.map_line(&busy()), vec![HarnessEvent::TurnStarted]);
        assert_eq!(
            m.map_line(&text_part("msg_a", 0, "hello")),
            vec![HarnessEvent::AssistantMessage {
                text: "hello".into()
            }]
        );
        // Re-sending the same (message, ordinal) is not a second message.
        assert!(m.map_line(&text_part("msg_a", 0, "hello")).is_empty());
        // Different session's event is ignored.
        let other = ev(json!({
            "type": "session.text.ended",
            "data": {"sessionID": "ses_other", "assistantMessageID": "msg_x", "ordinal": 0, "text": "hi"}
        }));
        assert!(m.map_line(&other).is_empty());
    }

    #[test]
    fn idle_ends_a_turn_once_whichever_form_comes_first() {
        let succeeded =
            ev(json!({"type": "session.execution.succeeded", "data": {"sessionID": SID}}));
        let mut m = EventMapper::new(SID, false);
        // Idle without a turn is noise.
        assert!(m.map_line(&idle()).is_empty());
        assert!(m.map_line(&succeeded).is_empty());
        m.map_line(&busy());
        let first = m.map_line(&succeeded);
        assert!(matches!(
            first.as_slice(),
            [HarnessEvent::TurnFinished {
                is_error: false,
                ..
            }]
        ));
        assert!(m.map_line(&idle()).is_empty());
        assert!(m.map_line(&succeeded).is_empty());
        // And a second turn works again.
        m.map_line(&busy());
        assert!(matches!(
            m.map_line(&idle()).as_slice(),
            [HarnessEvent::TurnFinished { .. }]
        ));
    }

    #[test]
    fn session_error_without_session_id_belongs_to_the_active_turn() {
        let err = ev(json!({"type": "session.execution.failed", "data": {
            "error": {"type": "provider.rate-limit", "message": "boom", "status": 429}}}));
        let mut m = EventMapper::new(SID, false);
        assert!(m.map_line(&err).is_empty(), "no turn: not ours");
        m.map_line(&busy());
        let out = m.map_line(&err);
        assert!(matches!(
            out.as_slice(),
            [HarnessEvent::TurnFinished {
                is_error: true,
                error_kind: Some(ErrorKind::RateLimit),
                ..
            }]
        ));
        // Another session's error is never ours.
        m.map_line(&busy());
        let other = ev(json!({"type": "session.execution.failed", "data": {
            "sessionID": "ses_x",
            "error": {"type": "provider.api-error", "message": "x"}}}));
        assert!(m.map_line(&other).is_empty());
    }

    #[test]
    fn framer_handles_arbitrary_chunk_boundaries_and_utf8() {
        let line = "data: {\"t\":\"h\u{e9}llo \u{1f600}\"}\n\n: ping\n\ndata: {\"n\":2}\r\n\r\n";
        let whole: Vec<Frame> = SseFramer::new(1024).feed(line.as_bytes());
        assert_eq!(whole.len(), 3);
        assert_eq!(
            whole[0].data.as_deref(),
            Some("{\"t\":\"h\u{e9}llo \u{1f600}\"}")
        );
        assert_eq!(whole[1].data, None);
        assert_eq!(whole[1].lines, [": ping"]);
        assert_eq!(whole[2].data.as_deref(), Some("{\"n\":2}"));
        // Every split point, including inside the two- and four-byte characters.
        for cut in 0..line.len() {
            let mut f = SseFramer::new(1024);
            let mut got = f.feed(&line.as_bytes()[..cut]);
            got.extend(f.feed(&line.as_bytes()[cut..]));
            assert_eq!(got, whole, "cut at {cut}");
        }
        // One byte at a time.
        let mut f = SseFramer::new(1024);
        let got: Vec<Frame> = line.as_bytes().iter().flat_map(|b| f.feed(&[*b])).collect();
        assert_eq!(got, whole);
    }

    #[test]
    fn framer_joins_multiline_data_and_maps_it() {
        let mut f = SseFramer::new(1024);
        let frames = f.feed(
            format!(
                "data: {{\"type\":\"session.execution.started\",\ndata:  \"data\":{{\"sessionID\":\ndata: \"{SID}\"}}}}\n\n"
            )
            .as_bytes(),
        );
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].lines.len(), 3);
        let mut m = EventMapper::new(SID, false);
        assert_eq!(
            m.map_line(frames[0].data.as_deref().unwrap()),
            vec![HarnessEvent::TurnStarted]
        );
    }

    #[test]
    fn framer_flags_oversized_events() {
        let mut f = SseFramer::new(16);
        // One long line.
        let frames = f.feed(format!("data: {}\n\n", "x".repeat(100)).as_bytes());
        assert_eq!(frames.len(), 1);
        assert!(frames[0].truncated);
        // Many short lines adding up.
        let many: String = (0..10).map(|_| "data: abcdef\n").collect::<String>() + "\n";
        let frames = f.feed(many.as_bytes());
        assert!(frames[0].truncated);
        // The next event is fine again.
        let frames = f.feed(b"data: ok\n\n");
        assert!(!frames[0].truncated && frames[0].data.as_deref() == Some("ok"));
        // A turn open when an oversized event arrives is failed.
        let mut m = EventMapper::new(SID, false);
        m.map_line(&busy());
        assert!(matches!(
            m.on_stream_end("opencode event exceeded 4 MiB").as_slice(),
            [HarnessEvent::TurnFinished { is_error: true, .. }]
        ));
    }
}
