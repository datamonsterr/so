//! Advisor runs (ADR-0018): when a run needs help, a short read-only run on the highest
//! level's model reads the consult packet and answers with a hint for the stuck run.

use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use serde_json::json;
use so_core::proto::SpawnParams;
use so_core::{EventType, Isolation, MessageKind, RunState, new_id};
use so_store::{EventQuery, RunRow};

use super::RunManager;
use super::instructions::MAX_DEPTH;
use super::lifecycle::excerpt;
use super::view::DiffMode;
use crate::dispatch::ConnCtx;

/// Advisor runs are named with this prefix; they may not consult an advisor themselves.
const NAME_PREFIX: &str = "advisor: ";
const BRIEF_CHARS: usize = 6_000;
const ACTIVITY_EVENTS: usize = 30;
const ACTIVITY_CHARS: usize = 300;
const DIFF_CHARS: usize = 40_000;
/// Time an advisor run may spend queued for a slot on top of `advisor.timeout`.
const QUEUE_GRACE: Duration = Duration::from_secs(120);

/// Why a run consults the advisor; recorded as `trigger` in `advisor_requested`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Trigger {
    Stall,
    Checks,
    Rejected,
    Error,
    Asked,
}

impl Trigger {
    fn as_str(self) -> &'static str {
        match self {
            Self::Stall => "stall",
            Self::Checks => "checks",
            Self::Rejected => "rejected",
            Self::Error => "error",
            Self::Asked => "asked",
        }
    }
}

impl RunManager {
    /// Consults the advisor for `run_id` and returns its hint. An error (disabled, no model,
    /// consults used up, the advisor run failed) means the caller keeps its usual behaviour.
    /// Boxed: the advisor run goes through spawn and the pump, which call back in here.
    pub(crate) fn consult<'a>(
        &'a self,
        run_id: &'a str,
        trigger: Trigger,
        detail: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<String, String>> + Send + 'a>> {
        Box::pin(self.consult_inner(run_id, trigger, detail))
    }

    async fn consult_inner(
        &self,
        run_id: &str,
        trigger: Trigger,
        detail: &str,
    ) -> Result<String, String> {
        let cfg = self.config().advisor.clone();
        if !cfg.enabled {
            return Err("the advisor is disabled (advisor.enabled = false)".into());
        }
        let id = run_id.to_string();
        let row = self
            .db(move |s| s.get_run(&id))
            .await
            .map_err(|e| e.message)?
            .ok_or_else(|| format!("run not found: {run_id}"))?;
        if row
            .name
            .as_deref()
            .is_some_and(|n| n.starts_with(NAME_PREFIX))
        {
            return Err("an advisor run cannot consult the advisor".into());
        }
        let models = self.advisor_models();
        if models.is_empty() {
            return Err(
                "no advisor model: list models on the highest level or set advisor.model".into(),
            );
        }
        let requested = so_core::Event {
            id: new_id(),
            session_id: row.session_id.clone(),
            run_id: Some(row.id.clone()),
            ts: chrono::Utc::now(),
            event_type: EventType::AdvisorRequested,
            data: json!({"trigger": trigger.as_str(), "detail": excerpt(detail, ACTIVITY_CHARS)}),
        };
        let max = cfg.max_consults;
        let stored = requested.clone();
        let reserved = self
            .db(move |s| s.append_event_if_fewer(&stored, max))
            .await
            .map_err(|e| e.message)?;
        if reserved.is_none() {
            return Err(format!("advisor consults used up ({max} per run)"));
        }
        self.inner.bus.publish(&requested);

        let outcome = self.run_advisor(&row, &models, trigger, detail).await;
        let (event, data) = match &outcome {
            Ok((advisor, hint)) => (
                EventType::AdvisorAnswered,
                json!({"advisor_run": advisor, "chars": hint.chars().count()}),
            ),
            Err((advisor, reason)) => (
                EventType::AdvisorFailed,
                json!({"advisor_run": advisor, "reason": reason}),
            ),
        };
        self.emit(&row.session_id, Some(&row.id), event, data).await;
        let note = match &outcome {
            Ok((_, hint)) => format!(
                "Run {} consulted the advisor ({}): {}",
                row.id,
                trigger.as_str(),
                excerpt(hint, 200)
            ),
            Err((_, reason)) => format!(
                "Run {} consulted the advisor ({}), which failed: {reason}",
                row.id,
                trigger.as_str()
            ),
        };
        let _ = self
            .store_message(
                &row.session_id,
                Some(&row.id),
                row.parent_run_id.as_deref(),
                MessageKind::Message,
                &note,
                false,
            )
            .await;
        outcome.map(|(_, hint)| hint).map_err(|(_, reason)| reason)
    }

    /// `advisor.model`, or the models of the level with the highest `max`, in order.
    fn advisor_models(&self) -> Vec<String> {
        let cfg = self.config();
        if let Some(m) = &cfg.advisor.model {
            return vec![m.to_string()];
        }
        cfg.router
            .levels
            .iter()
            .max_by_key(|l| l.max)
            .map(|l| l.models.iter().map(ToString::to_string).collect())
            .unwrap_or_default()
    }

    /// Starts the advisor run on the first model that takes it and waits for its answer.
    async fn run_advisor(
        &self,
        row: &RunRow,
        models: &[String],
        trigger: Trigger,
        detail: &str,
    ) -> Result<(String, String), (Option<String>, String)> {
        let timeout = self.config().advisor.timeout;
        let prompt = self.consult_packet(row, trigger, detail).await;
        let cwd = row.worktree_path.clone().or_else(|| row.cwd.clone());
        let mut ctx = ConnCtx::internal(&row.session_id);
        ctx.run_id = Some(row.id.clone());
        ctx.depth = u8::try_from(row.depth).unwrap_or(0).min(MAX_DEPTH - 1);
        let mut last = String::from("no advisor model could start");
        let mut advisor = None;
        for model in models {
            let params = SpawnParams {
                prompt: Some(prompt.clone()),
                model: Some(model.clone()),
                cwd: cwd.clone(),
                isolation: Some(Isolation::None),
                prose_result: true,
                timeout: Some(timeout.to_string()),
                name: Some(format!(
                    "{NAME_PREFIX}{}",
                    row.name.as_deref().unwrap_or(&row.id)
                )),
                ..SpawnParams::default()
            };
            match self.spawn(&ctx, params).await {
                Ok((id, _)) => {
                    advisor = Some(id);
                    break;
                }
                Err(e) => last = e.message,
            }
        }
        let Some(advisor) = advisor else {
            return Err((None, last));
        };
        let deadline = tokio::time::Instant::now() + timeout.as_duration() + QUEUE_GRACE;
        let mut finished = self.inner.finished.subscribe();
        loop {
            let id = advisor.clone();
            let done = self
                .db(move |s| s.get_run(&id))
                .await
                .ok()
                .flatten()
                .filter(|r| r.state.is_terminal());
            if let Some(done) = done {
                let hint = match Self::result_of(&done) {
                    Some(serde_json::Value::String(s)) => s,
                    Some(other) => other.to_string(),
                    None => String::new(),
                };
                return if done.state == RunState::Succeeded && !hint.trim().is_empty() {
                    Ok((advisor, hint.trim().to_string()))
                } else {
                    Err((Some(advisor), format!("advisor run ended {}", done.state)))
                };
            }
            tokio::select! {
                _ = finished.changed() => {}
                () = tokio::time::sleep(Duration::from_millis(250)) => {}
                () = tokio::time::sleep_until(deadline) => {
                    let _ = self.cancel(&advisor).await;
                    return Err((Some(advisor), "advisor run timed out".into()));
                }
            }
        }
    }

    /// The advisor's brief: task, trigger, recent activity and the changes so far.
    async fn consult_packet(&self, row: &RunRow, trigger: Trigger, detail: &str) -> String {
        let id = row.id.clone();
        let q = EventQuery {
            run_id: Some(id),
            newest_first: true,
            limit: 200,
            ..EventQuery::default()
        };
        let mut events = self
            .db(move |s| s.query_events(&q))
            .await
            .unwrap_or_default();
        events.retain(|e| {
            matches!(
                e.event_type,
                EventType::AssistantMessage
                    | EventType::ToolCallFinished
                    | EventType::CheckResult
                    | EventType::ReviewRejected
                    | EventType::Progress
            )
        });
        events.truncate(ACTIVITY_EVENTS);
        events.reverse();
        let activity: String = events
            .iter()
            .map(|e| {
                format!(
                    "- {}: {}\n",
                    e.event_type.as_str(),
                    excerpt(&e.data.to_string(), ACTIVITY_CHARS)
                )
            })
            .collect();
        let diff = match self.run_diff(row, DIFF_CHARS, DiffMode::Full).await {
            Ok(Some(d)) if !d.patch.is_empty() => excerpt(&d.patch, DIFF_CHARS),
            _ => "(no changes)".into(),
        };
        format!(
            "Advisor: run {run} is stuck ({trigger}) and asks a stronger model for a hint.\n\
             You are read-only: do not edit files, commit, spawn agents or run builds. Read \
             the code and the material below, then reply in plain prose (at most 15 lines) \
             with the likely cause and the concrete next step.\n\n\
             ## Task brief\n{brief}\n\n## Why it needs help\n{detail}\n\n\
             ## Recent activity\n{activity}\n## Changes so far\n{diff}\n",
            run = row.id,
            trigger = trigger.as_str(),
            brief = excerpt(row.prompt.as_deref().unwrap_or(""), BRIEF_CHARS),
            detail = excerpt(detail, BRIEF_CHARS),
            activity = if activity.is_empty() {
                "(none)\n".into()
            } else {
                activity
            },
        )
    }
}
