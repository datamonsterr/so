//! Status, dashboard, usage, doctor, harnesses, routing log, config, levels and worktrees.

use axum::Json;
use axum::extract::State;
use chrono::{Duration, Utc};
use serde::Deserialize;
use serde_json::Value;
use so_core::EventType;
use so_core::proto::{AccountView, HarnessesView};
use so_store::EventQuery;
use so_supervisor::doctor::{DoctorReport, run_checks};
use so_supervisor::harnesses_view;
use so_supervisor::services::config::{
    ConfigSnapshot, LevelsSnapshot, get_config, get_levels, patch_config, put_levels,
};
use so_supervisor::services::decider::KeySource;
use so_supervisor::services::insights::load_insights_report;
use so_supervisor::services::worktrees as wt;

use super::{redact_event, runs_view_public};
use crate::error::{ApiError, ApiResult};
use crate::extract::{ApiJson, ApiQuery, OptionalJson};
use crate::page::{clamp_limit, decode_cursor, encode_cursor};
use crate::state::AppState;
use crate::types::{
    Caps, ConfigView, DailyUsage, DashboardView, LevelsView, Page, PruneRequest, PruneResult,
    RouteRecord, SecretOrigin, SecretSource, StatusView, WorktreeView,
};

fn caps(st: &AppState) -> Caps {
    Caps {
        global: st.sup.config.limits.global_cap,
    }
}

async fn status_view(st: &AppState) -> ApiResult<StatusView> {
    Ok(StatusView::new(
        so_supervisor::status_result(&st.sup).await?,
        caps(st),
    ))
}

pub async fn status(State(st): State<AppState>) -> ApiResult<Json<StatusView>> {
    Ok(Json(status_view(&st).await?))
}

async fn accounts_of(st: &AppState) -> ApiResult<Vec<AccountView>> {
    let s = st.clone();
    st.blocking(move || {
        Ok(harnesses_view(&s.sup)
            .map_err(ApiError::unavailable)?
            .accounts)
    })
    .await
}

async fn daily(st: &AppState, days: i64) -> ApiResult<Vec<DailyUsage>> {
    let since = Utc::now() - Duration::days(days);
    let rows = st
        .db(move |s| so_supervisor::services::usage::daily(s, since))
        .await?;
    Ok(rows
        .into_iter()
        .map(|r| DailyUsage {
            day: r.day,
            input_tokens: r.input_tokens,
            output_tokens: r.output_tokens,
            cost: r.cost,
            by_account: r.by_account,
        })
        .collect())
}

#[derive(Debug, Deserialize)]
pub struct DaysQuery {
    days: Option<i64>,
}

pub async fn usage_daily(
    State(st): State<AppState>,
    ApiQuery(q): ApiQuery<DaysQuery>,
) -> ApiResult<Json<Vec<DailyUsage>>> {
    Ok(Json(daily(&st, q.days.unwrap_or(30).clamp(1, 366)).await?))
}

pub async fn dashboard(State(st): State<AppState>) -> ApiResult<Json<DashboardView>> {
    let status = status_view(&st).await?;
    let accounts = accounts_of(&st).await?;
    let rows = st.db(|s| s.list_active_runs(1000)).await?;
    let live_runs = runs_view_public(&st.sup, rows).await?;
    let q = EventQuery {
        event_type: Some(EventType::Escalated),
        newest_first: true,
        limit: 20,
        ..Default::default()
    };
    let mut escalations = st.db(move |s| s.query_events(&q)).await?;
    escalations.iter_mut().for_each(redact_event);
    Ok(Json(DashboardView {
        status,
        accounts,
        live_runs,
        escalations,
        daily: daily(&st, 30).await?,
    }))
}

pub async fn doctor(State(st): State<AppState>) -> ApiResult<Json<DoctorReport>> {
    let s = st.clone();
    st.blocking(move || {
        let host =
            s.sup.host.clone().ok_or_else(|| {
                ApiError::unavailable("the host environment (HOME) is not available")
            })?;
        Ok(Json(run_checks(&s.sup.paths, &host)))
    })
    .await
}

pub async fn harnesses(State(st): State<AppState>) -> ApiResult<Json<HarnessesView>> {
    let s = st.clone();
    st.blocking(move || Ok(Json(harnesses_view(&s.sup).map_err(ApiError::unavailable)?)))
        .await
}

#[derive(Debug, Deserialize)]
pub struct CursorQuery {
    limit: Option<usize>,
    cursor: Option<String>,
}

/// The Route log, newest first, from `route_decision` events.
pub async fn routing_records(
    State(st): State<AppState>,
    ApiQuery(q): ApiQuery<CursorQuery>,
) -> ApiResult<Json<Page<RouteRecord>>> {
    let limit = clamp_limit(q.limit);
    let query = EventQuery {
        event_type: Some(EventType::RouteDecision),
        newest_first: true,
        after: q.cursor.as_deref().map(decode_cursor).transpose()?,
        limit: limit + 1,
        ..Default::default()
    };
    let mut events = st.db(move |s| s.query_events(&query)).await?;
    let next_cursor = (events.len() > limit).then(|| {
        events.truncate(limit);
        events.last().map(|e| encode_cursor(&e.ts, &e.id))
    });
    let ids: Vec<String> = events.iter().filter_map(|e| e.run_id.clone()).collect();
    let prompts = st.db(move |s| s.run_prompts(&ids)).await?;
    let items = events
        .into_iter()
        .filter_map(|e| {
            let mut result = super::runs::route_result_of(&e.data)?;
            result.rationale = so_core::redact::redact(&result.rationale);
            let excerpt = e
                .run_id
                .as_ref()
                .and_then(|id| prompts.get(id))
                .map(String::as_str)
                .or_else(|| e.data["prompt_excerpt"].as_str())
                .unwrap_or_default();
            Some(RouteRecord {
                ts: e.ts,
                run_id: e.run_id,
                prompt_excerpt: so_core::redact::prompt_excerpt(excerpt, 160),
                result,
            })
        })
        .collect();
    Ok(Json(Page {
        items,
        next_cursor: next_cursor.flatten(),
    }))
}

pub async fn routing_insights(
    State(st): State<AppState>,
) -> ApiResult<Json<so_supervisor::services::insights::InsightsReport>> {
    let s = st.clone();
    st.blocking(move || Ok(Json(load_insights_report(&s.sup, Utc::now())?)))
        .await
}

// ------------------------------------------------------------------ config

fn to_config_view(snap: ConfigSnapshot) -> ConfigView {
    let ui_token = SecretSource {
        source: if snap.ui_token_set {
            SecretOrigin::File
        } else {
            SecretOrigin::Unset
        },
        name: None,
    };
    let openrouter_key = SecretSource {
        source: match snap.decider_key.source {
            KeySource::Env => SecretOrigin::Env,
            KeySource::File => SecretOrigin::File,
            KeySource::Unset => SecretOrigin::Unset,
        },
        name: snap.decider_key.name,
    };
    ConfigView {
        config: snap.config,
        ui_token,
        openrouter_key,
        platform: snap.platform.to_string(),
        restart_required: snap.restart_required,
    }
}

pub async fn config_get(State(st): State<AppState>) -> ApiResult<Json<ConfigView>> {
    let s = st.clone();
    st.blocking(move || Ok(Json(to_config_view(get_config(&s.sup)?))))
        .await
}

/// `PATCH /config`: a partial config object; every leaf is a dotted key like `config set`.
pub async fn config_patch(
    State(st): State<AppState>,
    ApiJson(body): ApiJson<Value>,
) -> ApiResult<Json<ConfigView>> {
    if !body.is_object() {
        return Err(ApiError::invalid("expected a JSON object"));
    }
    let s = st.clone();
    st.blocking(move || Ok(Json(to_config_view(patch_config(&s.sup, body)?))))
        .await
}

fn to_levels_view(snap: LevelsSnapshot) -> LevelsView {
    LevelsView {
        restart_required: snap.restart_required,
        levels: snap.levels,
        routing_instruction: snap.routing_instruction,
    }
}

pub async fn levels_get(State(st): State<AppState>) -> ApiResult<Json<LevelsView>> {
    let s = st.clone();
    st.blocking(move || Ok(Json(to_levels_view(get_levels(&s.sup)?))))
        .await
}

#[derive(Debug, Deserialize)]
pub struct LevelsBody {
    levels: Vec<so_core::config::Level>,
    routing_instruction: String,
}

/// Replaces the Levels and the routing instruction. Both keys are validated against the whole
/// file and written with one atomic write, so a rejected body leaves `config.toml` untouched.
/// A rejected body is a 422 whose message names the offending Level or Choice.
pub async fn levels_put(
    State(st): State<AppState>,
    ApiJson(b): ApiJson<LevelsBody>,
) -> ApiResult<Json<LevelsView>> {
    if b.levels.is_empty() {
        // `[]` would leave nothing routable and does not bring back the default tiers.
        return Err(ApiError::invalid("needs at least one level"));
    }
    let s = st.clone();
    st.blocking(move || {
        Ok(Json(to_levels_view(put_levels(
            &s.sup,
            b.levels,
            b.routing_instruction,
        )?)))
    })
    .await
}

// --------------------------------------------------------------- worktrees

pub async fn worktrees_list(State(st): State<AppState>) -> ApiResult<Json<Vec<WorktreeView>>> {
    st.db(|s| {
        Ok(wt::list_worktrees(s)?
            .into_iter()
            .map(|w| WorktreeView {
                path: w.path,
                branch: w.branch,
                run_id: w.run_id,
                orphaned: w.orphaned,
                size_bytes: w.size_bytes,
            })
            .collect())
    })
    .await
    .map(Json)
}

pub async fn worktrees_prune(
    State(st): State<AppState>,
    OptionalJson(b): OptionalJson<PruneRequest>,
) -> ApiResult<Json<PruneResult>> {
    let keep_target_dirs = st.sup.config.worktrees.keep_target_dirs;
    st.db(move |s| {
        let out = wt::prune_worktrees(s, b.ids.as_deref(), b.dry_run, keep_target_dirs)?;
        Ok(PruneResult {
            removed: out.removed,
            skipped: out.skipped,
        })
    })
    .await
    .map(Json)
}
