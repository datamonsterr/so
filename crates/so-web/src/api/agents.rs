//! Custom agents: the same files and parser as `agent create|list|show|edit|remove`.

use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use so_core::proto::{AckResult, AgentsView};
use so_supervisor::services::agents as svc;

use crate::error::ApiResult;
use crate::extract::ApiJson;
use crate::state::AppState;
use crate::types::{AgentDetail, AgentWriteResult, CreateAgentRequest, UpdateAgentRequest};

pub async fn list(State(st): State<AppState>) -> ApiResult<Json<AgentsView>> {
    st.clone()
        .blocking(move || {
            Ok(Json(so_supervisor::agents_view(
                &st.project_cwd(),
                &st.sup.paths,
            )))
        })
        .await
}

pub async fn get(
    State(st): State<AppState>,
    Path(name): Path<String>,
) -> ApiResult<Json<AgentDetail>> {
    st.clone()
        .blocking(move || {
            let d = svc::get(&st.project_cwd(), &st.sup.paths, &name)?;
            Ok(Json(AgentDetail {
                name: d.name,
                description: d.description,
                path: d.path,
                source: d.source,
                redacted: d.redacted,
                origin: d.origin,
                read_only: d.read_only,
            }))
        })
        .await
}

pub async fn create(
    State(st): State<AppState>,
    ApiJson(b): ApiJson<CreateAgentRequest>,
) -> ApiResult<(StatusCode, Json<AgentWriteResult>)> {
    st.clone()
        .blocking(move || {
            let warnings = svc::create(&st.sup, &b.name, &b.source)?;
            Ok((
                StatusCode::CREATED,
                Json(AgentWriteResult { ok: true, warnings }),
            ))
        })
        .await
}

pub async fn update(
    State(st): State<AppState>,
    Path(name): Path<String>,
    ApiJson(b): ApiJson<UpdateAgentRequest>,
) -> ApiResult<Json<AgentWriteResult>> {
    st.clone()
        .blocking(move || {
            let warnings = svc::update(&st.sup, &st.project_cwd(), &name, &b.source)?;
            Ok(Json(AgentWriteResult { ok: true, warnings }))
        })
        .await
}

pub async fn remove(
    State(st): State<AppState>,
    Path(name): Path<String>,
) -> ApiResult<Json<AckResult>> {
    st.clone()
        .blocking(move || {
            svc::remove(&st.sup, &st.project_cwd(), &name)?;
            Ok(Json(AckResult { ok: true }))
        })
        .await
}
