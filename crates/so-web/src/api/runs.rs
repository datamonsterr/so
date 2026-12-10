//! Runs: detail, events, transcript, route decision, cancel and join.

use std::collections::HashSet;

use axum::Json;
use axum::extract::{Path, State};
use serde::Deserialize;
use serde_json::Value;
use so_core::proto::{
    AcceptParams, AckResult, ForkParams, INVALID_REQUEST, MessageView, RejectParams, RouteResult,
    RpcError, SendMessageParams, SpawnResult,
};
use so_core::redact::redact;
use so_core::{Event, EventType};
use so_store::EventQuery;
use so_supervisor::ConnCtx;
use so_supervisor::services::runs::read_transcript;

use super::{run_view_public, runs_view_public};
use crate::error::{ApiError, ApiResult};
use crate::extract::{ApiJson, ApiQuery, OptionalJson};
use crate::page::clamp_limit;
use crate::state::AppState;
use crate::types::{
    ForkBody, JoinView, Page, RejectBody, RunViewPublic, SendMessageBody, TranscriptPage,
};

#[derive(Debug, Deserialize)]
pub struct ListQuery {
    limit: Option<usize>,
}

const MAX_RUNS_LIST_LIMIT: usize = 500;

/// `GET /api/v1/runs?limit=<n>`: newest runs first, always including every active run.
pub async fn list(
    State(st): State<AppState>,
    ApiQuery(q): ApiQuery<ListQuery>,
) -> ApiResult<Json<Page<RunViewPublic>>> {
    let limit = clamp_limit(q.limit).min(MAX_RUNS_LIST_LIMIT);
    let rows = st
        .db(move |s| {
            let mut recent = s.list_recent_runs(limit)?;
            let active = s.list_active_runs(100_000)?;
            let mut seen: HashSet<String> = recent.iter().map(|r| r.id.clone()).collect();
            for row in active {
                if seen.insert(row.id.clone()) {
                    recent.push(row);
                }
            }
            recent.sort_by(|a, b| {
                b.created_at
                    .cmp(&a.created_at)
                    .then_with(|| b.id.cmp(&a.id))
            });
            Ok(recent)
        })
        .await?;
    let items = runs_view_public(&st.sup, rows).await?;
    Ok(Json(Page {
        items,
        next_cursor: None,
    }))
}

async fn public_view(st: &AppState, id: &str) -> ApiResult<RunViewPublic> {
    let row = st.sup.runs.resolve_run(id).await?;
    run_view_public(&st.sup, row).await
}

pub async fn get(
    State(st): State<AppState>,
    Path(id): Path<String>,
) -> ApiResult<Json<RunViewPublic>> {
    Ok(Json(public_view(&st, &id).await?))
}

pub async fn events(
    State(st): State<AppState>,
    Path(id): Path<String>,
    ApiQuery(params): ApiQuery<super::sessions::EventsQuery>,
) -> ApiResult<Json<Page<Event>>> {
    let row = st.sup.runs.resolve_run(&id).await?;
    let q = EventQuery {
        run_id: Some(row.id),
        ..Default::default()
    };
    Ok(Json(super::sessions::events_page(&st, q, &params).await?))
}

pub async fn cancel(
    State(st): State<AppState>,
    Path(id): Path<String>,
) -> ApiResult<Json<AckResult>> {
    let row = st.sup.runs.resolve_run(&id).await?;
    st.sup.runs.cancel(&row.id).await?;
    Ok(Json(AckResult { ok: true }))
}

/// `POST /runs/:id/join`: records `join_command_issued`; secrets never leave this function.
pub async fn join(State(st): State<AppState>, Path(id): Path<String>) -> ApiResult<Json<JoinView>> {
    let row = st.sup.runs.resolve_run(&id).await?;
    let j = st.sup.runs.join_run(row).await?;
    Ok(Json(JoinView {
        argv: so_supervisor::runs::mask_argv(&j.argv, &j.env),
        cwd: j.cwd,
        env_names: j.env.iter().map(|(k, _)| k.clone()).collect(),
    }))
}

/// A `RouteResult` from a `route_decision` event (the result itself, or under `result`).
pub fn route_result_of(data: &Value) -> Option<RouteResult> {
    serde_json::from_value(data.clone())
        .ok()
        .or_else(|| serde_json::from_value(data.get("result")?.clone()).ok())
}

pub async fn route(
    State(st): State<AppState>,
    Path(id): Path<String>,
) -> ApiResult<Json<RouteResult>> {
    let row = st.sup.runs.resolve_run(&id).await?;
    let q = EventQuery {
        run_id: Some(row.id),
        event_type: Some(EventType::RouteDecision),
        newest_first: true,
        limit: 1,
        ..Default::default()
    };
    let ev = st.db(move |s| s.query_events(&q)).await?.pop();
    let mut result = ev
        .and_then(|e| route_result_of(&e.data))
        .ok_or_else(|| ApiError::not_found("no route decision recorded for this run"))?;
    result.rationale = redact(&result.rationale);
    Ok(Json(result))
}

#[derive(Debug, Deserialize)]
pub struct TranscriptQuery {
    offset: Option<u64>,
    limit: Option<usize>,
}

pub async fn transcript(
    State(st): State<AppState>,
    Path(id): Path<String>,
    ApiQuery(q): ApiQuery<TranscriptQuery>,
) -> ApiResult<Json<TranscriptPage>> {
    let row = st.sup.runs.resolve_run(&id).await?;
    let start = q.offset.unwrap_or(0);
    let limit = clamp_limit(q.limit);
    st.clone()
        .blocking(move || {
            read_transcript(&st.sup.paths, &row.id, start, limit)
                .map(Json)
                .map_err(ApiError::internal)
        })
        .await
}

/// Actions on a run happen in the run's session, as the person at the UI.
fn acting(row: &so_store::RunRow) -> ConnCtx {
    ConnCtx::acting_in(&row.session_id)
}

/// A run in the wrong state is a 409. Everything else keeps its code (a harness that
/// cannot fork is INVALID_PARAMS, so 422).
fn action_error(e: RpcError) -> ApiError {
    if e.code == INVALID_REQUEST {
        ApiError::state_conflict(e.message)
    } else {
        e.into()
    }
}

fn redact_message(mut m: MessageView) -> MessageView {
    m.body = redact(&m.body);
    m
}

pub async fn messages(
    State(st): State<AppState>,
    Path(id): Path<String>,
) -> ApiResult<Json<Vec<MessageView>>> {
    let row = st.sup.runs.resolve_run(&id).await?;
    let list = st.sup.runs.list_messages(&row.id).await?;
    Ok(Json(list.into_iter().map(redact_message).collect()))
}

pub async fn send_message(
    State(st): State<AppState>,
    Path(id): Path<String>,
    ApiJson(b): ApiJson<SendMessageBody>,
) -> ApiResult<Json<AckResult>> {
    let row = st.sup.runs.resolve_run(&id).await?;
    let p = SendMessageParams {
        run: row.id.clone(),
        text: b.text,
        kind: b.kind,
    };
    let ack = st
        .sup
        .runs
        .send_message(&acting(&row), p)
        .await
        .map_err(action_error)?;
    Ok(Json(ack))
}

pub async fn accept(
    State(st): State<AppState>,
    Path(id): Path<String>,
) -> ApiResult<Json<AckResult>> {
    let row = st.sup.runs.resolve_run(&id).await?;
    let p = AcceptParams {
        run: row.id.clone(),
        merge: false,
    };
    st.sup
        .runs
        .accept_run(&acting(&row), p)
        .await
        .map_err(action_error)?;
    Ok(Json(AckResult { ok: true }))
}

pub async fn reject(
    State(st): State<AppState>,
    Path(id): Path<String>,
    ApiJson(b): ApiJson<RejectBody>,
) -> ApiResult<Json<AckResult>> {
    let row = st.sup.runs.resolve_run(&id).await?;
    let p = RejectParams {
        run: row.id.clone(),
        feedback: b.feedback,
    };
    Ok(Json(
        st.sup
            .runs
            .reject_run(&acting(&row), p)
            .await
            .map_err(action_error)?,
    ))
}

pub async fn fork(
    State(st): State<AppState>,
    Path(id): Path<String>,
    OptionalJson(b): OptionalJson<ForkBody>,
) -> ApiResult<(axum::http::StatusCode, Json<SpawnResult>)> {
    let row = st.sup.runs.resolve_run(&id).await?;
    let p = ForkParams {
        run: row.id.clone(),
        prompt: b
            .prompt
            .unwrap_or_else(|| "Continue from here.".to_string()),
    };
    let out = st
        .sup
        .runs
        .fork_run(&acting(&row), p)
        .await
        .map_err(action_error)?;
    Ok((axum::http::StatusCode::ACCEPTED, Json(out)))
}
