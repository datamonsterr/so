//! `list_runs`: SQL-backed filtered, keyset-paginated run listing with caller visibility.

use std::path::{Component, Path, PathBuf};

use chrono::{DateTime, SecondsFormat, Utc};
use so_core::proto::{INVALID_PARAMS, INVALID_REQUEST, ListRunsParams, ListRunsResult, RunSummary};
use so_store::{RunQuery, RunRow};

use super::{R, RunManager, rpc};
use crate::dispatch::ConnCtx;

const DEFAULT_LIST_LIMIT: u32 = 50;
const MAX_LIST_LIMIT: u32 = 500;
const TITLE_MAX_CHARS: usize = 200;

/// Encodes `(created_at, id)` as an opaque hex cursor (`<rfc3339_micros>|<id>`).
pub(crate) fn encode_cursor(ts: &DateTime<Utc>, id: &str) -> String {
    let raw = format!("{}|{id}", ts.to_rfc3339_opts(SecondsFormat::Micros, true));
    raw.bytes().map(|b| format!("{b:02x}")).collect()
}

/// Decodes an opaque keyset cursor produced by [`encode_cursor`].
pub(crate) fn decode_cursor(cursor: &str) -> R<(DateTime<Utc>, String)> {
    let bad = || rpc(INVALID_PARAMS, "invalid cursor");
    if cursor.is_empty() || !cursor.len().is_multiple_of(2) || !cursor.is_ascii() {
        return Err(bad());
    }
    let bytes: Vec<u8> = (0..cursor.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&cursor[i..i + 2], 16))
        .collect::<Result<_, _>>()
        .map_err(|_| bad())?;
    let raw = String::from_utf8(bytes).map_err(|_| bad())?;
    let (ts, id) = raw.split_once('|').ok_or_else(bad)?;
    if id.is_empty() {
        return Err(bad());
    }
    let ts = DateTime::parse_from_rfc3339(ts)
        .map_err(|_| bad())?
        .with_timezone(&Utc);
    Ok((ts, id.to_string()))
}

fn normalize_lexical(path: &str) -> String {
    let mut out = PathBuf::new();
    for c in Path::new(path).components() {
        match c {
            Component::CurDir => {}
            Component::ParentDir => {
                if !out.pop() {
                    out.push(c);
                }
            }
            other => out.push(other),
        }
    }
    out.to_string_lossy().into_owned()
}

/// Normalises a `repo` filter path lexically and, when reachable on disk, via `canonicalize`.
pub(crate) fn normalize_repo_paths(raw: &str) -> R<Vec<String>> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(rpc(INVALID_PARAMS, "repo must not be empty"));
    }
    let lexical = normalize_lexical(trimmed);
    let mut out = Vec::new();
    if !lexical.is_empty() {
        out.push(lexical.clone());
    }
    if let Ok(canon) = std::fs::canonicalize(&lexical) {
        let s = canon.to_string_lossy().into_owned();
        if !s.is_empty() && !out.contains(&s) {
            out.push(s);
        }
    }
    if out.is_empty() {
        return Err(rpc(INVALID_PARAMS, "repo must not be empty"));
    }
    Ok(out)
}

/// Projects a stored run row into a compact [`RunSummary`] without tokens, results or full prompts.
pub(crate) fn run_summary(row: RunRow) -> RunSummary {
    let title = row
        .prompt
        .as_deref()
        .map(|p| so_core::redact::prompt_excerpt(p, TITLE_MAX_CHARS))
        .filter(|s| !s.is_empty());
    RunSummary {
        id: row.id,
        session_id: row.session_id,
        parent_run: row.parent_run_id,
        depth: u32::try_from(row.depth).unwrap_or(0),
        name: row.name,
        agent: row.agent,
        harness: row.harness,
        account: row.account,
        model: row.model,
        effort: row.effort,
        state: row.state,
        review: row.review,
        branch: row.branch,
        worktree: row.worktree_path,
        cwd: row.cwd,
        repo: row.worktree_repo,
        error_kind: row.error_kind,
        created_at: row.created_at,
        started_at: row.started_at,
        finished_at: row.finished_at,
        title,
    }
}

impl RunManager {
    /// Lists persisted runs matching `p` within the caller's SPEC 20 visibility scope.
    pub async fn list_runs(&self, ctx: &ConnCtx, p: ListRunsParams) -> R<ListRunsResult> {
        let limit = p
            .limit
            .unwrap_or(DEFAULT_LIST_LIMIT)
            .clamp(1, MAX_LIST_LIMIT) as usize;
        let after = p.cursor.as_deref().map(decode_cursor).transpose()?;
        let repo_paths = match p.repo {
            Some(raw) => self.blocking(move || normalize_repo_paths(&raw)).await??,
            None => Vec::new(),
        };
        let (session_id, subtree_root) = if ctx.is_inspect() {
            (p.session, None)
        } else if let Some(caller_session) = &ctx.session_id {
            if let Some(requested_session) = &p.session
                && requested_session != caller_session
            {
                return Ok(ListRunsResult::default());
            }
            (Some(caller_session.clone()), ctx.run_id.clone())
        } else {
            return Err(rpc(INVALID_REQUEST, "hello required"));
        };

        let query = RunQuery {
            states: p.states,
            session_id,
            repo_paths,
            parent_run_id: p.parent_run,
            since: p.since,
            subtree_root,
            after,
            limit: limit + 1,
        };
        let mut rows = self.db(move |s| s.query_runs_page(&query)).await?;
        let next_cursor = if rows.len() > limit {
            rows.truncate(limit);
            rows.last().map(|r| encode_cursor(&r.created_at, &r.id))
        } else {
            None
        };
        let runs = rows.into_iter().map(run_summary).collect();
        Ok(ListRunsResult { runs, next_cursor })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use so_core::{ErrorKind, Harness, Isolation, RunState};

    #[test]
    fn cursor_round_trips_and_rejects_malformed_inputs() {
        let ts = Utc::now();
        let encoded = encode_cursor(&ts, "0194-run-id");
        let (decoded_ts, decoded_id) = decode_cursor(&encoded).unwrap();
        assert_eq!(decoded_id, "0194-run-id");
        assert_eq!(decoded_ts.timestamp_micros(), ts.timestamp_micros());

        let no_id = format!("{}|", ts.to_rfc3339_opts(SecondsFormat::Micros, true))
            .bytes()
            .map(|b| format!("{b:02x}"))
            .collect::<String>();
        for bad in ["", "zz", "abc", "6162", "é", &no_id] {
            assert!(decode_cursor(bad).is_err(), "{bad}");
        }
    }

    #[cfg(unix)]
    #[test]
    fn normalize_repo_paths_cleans_lexical_and_canonical_forms() {
        assert!(normalize_repo_paths("   ").is_err());
        let paths = normalize_repo_paths("/nonexistent/repo/sub/../").unwrap();
        assert_eq!(paths, vec!["/nonexistent/repo"]);
        assert_eq!(normalize_repo_paths("/").unwrap(), vec!["/"]);

        let dir = tempfile::tempdir().unwrap();
        let real = dir.path().join("real");
        let link = dir.path().join("link");
        std::fs::create_dir_all(&real).unwrap();
        std::os::unix::fs::symlink(&real, &link).unwrap();
        let with_slash = format!("{}/sub/..", link.display());
        let paths = normalize_repo_paths(&with_slash).unwrap();
        assert!(paths.contains(&link.to_string_lossy().into_owned()));
        let canon = std::fs::canonicalize(&real)
            .unwrap()
            .to_string_lossy()
            .into_owned();
        assert!(paths.contains(&canon));
    }

    #[test]
    fn run_summary_redacts_and_truncates_title_without_exposing_result() {
        let long_prompt = format!("Bearer secret-tok {} {}", "x".repeat(250), "tail");
        let now = Utc::now();
        let row = RunRow {
            id: "r1".into(),
            session_id: "s1".into(),
            parent_run_id: Some("p1".into()),
            depth: 2,
            name: Some("worker".into()),
            agent: Some("coder".into()),
            choice_id: Some("claude/sonnet".into()),
            harness: Harness::Claude,
            account: Some("acc".into()),
            model: Some("sonnet".into()),
            effort: Some("high".into()),
            cwd: Some("/repo".into()),
            worktree_path: Some("/wt".into()),
            branch: Some("so/b".into()),
            native_session_id: Some("ns".into()),
            state: RunState::Failed,
            review: true,
            output_schema: None,
            result_json: Some("{\"secret\":\"should not appear\"}".into()),
            checkpoints_json: None,
            report_json: None,
            error_kind: Some(ErrorKind::Other),
            prompt: Some(long_prompt),
            created_at: now,
            started_at: Some(now),
            finished_at: Some(now),
            isolation: Isolation::Worktree,
            max_turns: Some(10),
            worktree_base: Some("abc".into()),
            worktree_repo: Some("/repo".into()),
            timeout_ms: None,
        };
        let summary = run_summary(row);
        let title = summary.title.as_deref().unwrap();
        assert!(title.starts_with("Bearer [REDACTED] "));
        assert!(!title.contains("secret-tok"));
        assert!(title.chars().count() <= 200);
        assert_eq!(summary.repo.as_deref(), Some("/repo"));
        assert_eq!(summary.worktree.as_deref(), Some("/wt"));
        let json = serde_json::to_string(&summary).unwrap();
        assert!(!json.contains("should not appear"));
    }
}
