//! Run transcript reading (`GET /api/v1/runs/:id/transcript`).

use std::io::{BufRead, BufReader, Read, Seek, SeekFrom};

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use so_core::Paths;
use so_core::redact::redact;
use so_harness::TranscriptWriter;

/// Longest text of one transcript line.
const MAX_TEXT: usize = 64 * 1024;
/// Longest transcript entry read; a longer one is skipped.
const MAX_LINE: u64 = 1024 * 1024;
/// Most bytes one transcript request reads.
const MAX_BYTES: u64 = 4 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum TranscriptRole {
    User,
    Assistant,
    Tool,
    System,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct TranscriptTool {
    pub name: String,
    pub ok: Option<bool>,
}

/// One normalised, redacted transcript line. Raw harness lines are never served.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct TranscriptLine {
    /// Byte offset of the transcript entry this line came from.
    pub offset: u64,
    pub role: TranscriptRole,
    pub text: String,
    pub tool: Option<TranscriptTool>,
    pub ts: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct TranscriptPage {
    pub lines: Vec<TranscriptLine>,
    /// Where to continue reading; also set at the end, so a poller can pass it back.
    pub next_offset: Option<u64>,
    pub total_bytes: u64,
}

fn clip(text: &str) -> String {
    let mut t = redact(text);
    if t.len() > MAX_TEXT {
        let mut cut = MAX_TEXT;
        while !t.is_char_boundary(cut) {
            cut -= 1;
        }
        t.truncate(cut);
        t.push('…');
    }
    t
}

/// Normalised lines of one transcript entry. `raw` is never read.
fn lines_of(entry: &Value, offset: u64) -> Vec<TranscriptLine> {
    let ts = entry["ts"].as_str().map(str::to_string);
    let events: Vec<&Value> = match &entry["event"] {
        Value::Array(a) => a.iter().collect(),
        Value::Null => Vec::new(),
        one => vec![one],
    };
    let line = |role, text: String, tool| TranscriptLine {
        offset,
        role,
        text,
        tool,
        ts: ts.clone(),
    };
    events
        .into_iter()
        .filter_map(|e| {
            let s = |k: &str| e[k].as_str().unwrap_or_default();
            Some(match e["type"].as_str()? {
                "assistant_message" => line(TranscriptRole::Assistant, clip(s("text")), None),
                "tool_call_started" => line(
                    TranscriptRole::Tool,
                    clip(s("name")),
                    Some(TranscriptTool {
                        name: s("name").to_string(),
                        ok: None,
                    }),
                ),
                "tool_call_finished" => line(
                    TranscriptRole::Tool,
                    clip(s("name")),
                    Some(TranscriptTool {
                        name: s("name").to_string(),
                        ok: e["ok"].as_bool(),
                    }),
                ),
                "turn_finished" => {
                    let text = if e["is_error"].as_bool() == Some(true) {
                        s("error_text")
                    } else {
                        s("result_text")
                    };
                    if text.is_empty() {
                        return None;
                    }
                    line(TranscriptRole::Assistant, clip(text), None)
                }
                "error" => line(TranscriptRole::System, clip(s("message")), None),
                "exited" => line(
                    TranscriptRole::System,
                    format!("harness exited (code {})", e["code"]),
                    None,
                ),
                _ => return None,
            })
        })
        .collect()
}

/// Reads up to `limit` normalised transcript lines starting at byte offset `start`.
pub fn read_transcript(
    paths: &Paths,
    run_id: &str,
    start: u64,
    limit: usize,
) -> std::io::Result<TranscriptPage> {
    let path = TranscriptWriter::path(&paths.run_dir(run_id));
    let Ok(file) = std::fs::File::open(&path) else {
        return Ok(TranscriptPage {
            lines: Vec::new(),
            next_offset: Some(start),
            total_bytes: 0,
        });
    };
    let total = file.metadata()?.len();
    let mut rd = BufReader::new(file);
    rd.seek(SeekFrom::Start(start))?;
    let (mut pos, mut lines, mut buf) = (start, Vec::new(), Vec::new());
    while lines.len() < limit && pos - start < MAX_BYTES {
        buf.clear();
        let n = (&mut rd).take(MAX_LINE + 1).read_until(b'\n', &mut buf)? as u64;
        if n == 0 {
            break;
        }
        if buf.ends_with(b"\n") {
            if n <= MAX_LINE
                && let Ok(entry) = serde_json::from_slice::<Value>(&buf)
            {
                lines.extend(lines_of(&entry, pos));
            }
            pos += n;
        } else if n > MAX_LINE {
            // Too long to hold: skip to the end of the entry.
            let mut skipped = n;
            loop {
                buf.clear();
                let m = (&mut rd).take(MAX_LINE).read_until(b'\n', &mut buf)? as u64;
                skipped += m;
                if m == 0 || buf.ends_with(b"\n") {
                    break;
                }
            }
            if buf.ends_with(b"\n") {
                pos += skipped;
            } else {
                break;
            }
        } else {
            // A line without its newline is still being written.
            break;
        }
    }
    Ok(TranscriptPage {
        lines,
        next_offset: Some(pos),
        total_bytes: total,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn transcript_lines_are_normalised_and_redacted_and_raw_is_dropped() {
        let entry = json!({
            "ts": "2026-01-01T00:00:00Z", "dir": "in", "channel": "stdout",
            "raw": "{\"secret\":\"sk-rawrawrawraw1234\"}",
            "event": [
                {"type": "assistant_message", "text": "key sk-abcdef1234567890 ok"},
                {"type": "tool_call_finished", "name": "bash", "ok": true},
                {"type": "usage", "input_tokens": 1, "output_tokens": 1},
            ],
        });
        let lines = lines_of(&entry, 7);
        assert_eq!(lines.len(), 2);
        assert_eq!(lines[0].text, "key [REDACTED] ok");
        assert_eq!(lines[1].tool.as_ref().unwrap().ok, Some(true));
        assert!(lines.iter().all(|l| l.offset == 7));
        assert!(!serde_json::to_string(&lines).unwrap().contains("rawraw"));
    }
}
