//! Accounts: the same operations as `account add|import|remove|enable|flag|login`.

use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use chrono::{Duration, Utc};
use serde::Deserialize;
use so_core::proto::{AccountRemoveResult, AccountView, MeshAccountMutation, SignInState};
use so_supervisor::harnesses_view;
use so_supervisor::services::accounts as svc;

use crate::error::{ApiError, ApiResult};
use crate::extract::{ApiJson, ApiQuery, OptionalJson};
use crate::state::AppState;
use crate::stream::publish_account;
use crate::types::{
    AddAccountRequest, FlagRequest, ImportAccountRequest, ImportCandidate, PatchAccountRequest,
    SignInMode, SignInProgress, SignInStart, SignInStatus,
};

/// Pushes a fresh [`AccountView`] to SSE clients and returns it.
fn publish(st: &AppState, view: AccountView) -> AccountView {
    publish_account(&st.hub, &view);
    view
}

pub async fn list(State(st): State<AppState>) -> ApiResult<Json<Vec<AccountView>>> {
    let s = st.clone();
    s.blocking(move || {
        Ok(Json(
            harnesses_view(&st.sup)
                .map_err(ApiError::unavailable)?
                .accounts,
        ))
    })
    .await
}

pub async fn add(
    State(st): State<AppState>,
    ApiJson(b): ApiJson<AddAccountRequest>,
) -> ApiResult<(StatusCode, Json<AccountView>)> {
    let view = svc::edit_view(
        &st.sup,
        MeshAccountMutation::Add {
            harness: b.harness,
            name: Some(b.name),
            count: 1,
            home: b.home,
            cap: None,
            priority: None,
            pools: None,
        },
    )
    .await?;
    Ok((StatusCode::CREATED, Json(publish(&st, view))))
}

pub async fn import(
    State(st): State<AppState>,
    ApiJson(b): ApiJson<ImportAccountRequest>,
) -> ApiResult<(StatusCode, Json<AccountView>)> {
    let view = svc::edit_view(
        &st.sup,
        MeshAccountMutation::Import {
            harness: b.harness,
            name: b.name,
            home: b.home,
        },
    )
    .await?;
    Ok((StatusCode::CREATED, Json(publish(&st, view))))
}

pub async fn scan(State(st): State<AppState>) -> ApiResult<Json<Vec<ImportCandidate>>> {
    let s = st.clone();
    s.blocking(move || {
        let found = svc::scan(&st.sup)?;
        Ok(Json(
            found
                .into_iter()
                .map(|c| ImportCandidate {
                    home: c.home,
                    name: c.name,
                    harness: c.harness,
                })
                .collect(),
        ))
    })
    .await
}

pub async fn patch(
    State(st): State<AppState>,
    Path(name): Path<String>,
    ApiJson(b): ApiJson<PatchAccountRequest>,
) -> ApiResult<Json<AccountView>> {
    let view = svc::edit_view(
        &st.sup,
        MeshAccountMutation::Patch {
            name,
            cap: b.cap,
            priority: b.priority,
            enabled: b.enabled,
            pools: b.pools,
        },
    )
    .await?;
    Ok(Json(publish(&st, view)))
}

#[derive(Debug, Deserialize)]
pub struct RemoveQuery {
    #[serde(default)]
    purge: bool,
}

pub async fn remove(
    State(st): State<AppState>,
    Path(name): Path<String>,
    ApiQuery(q): ApiQuery<RemoveQuery>,
) -> ApiResult<Json<AccountRemoveResult>> {
    let (_, warnings) = svc::edit_with_warnings(
        &st.sup,
        MeshAccountMutation::Remove {
            name,
            purge: q.purge,
        },
    )
    .await?;
    Ok(Json(AccountRemoveResult {
        removed: true,
        warnings,
    }))
}

pub async fn flag(
    State(st): State<AppState>,
    Path(name): Path<String>,
    ApiJson(b): ApiJson<FlagRequest>,
) -> ApiResult<Json<AccountView>> {
    let until = if b.clear {
        None
    } else {
        match (b.until, b.hours) {
            (Some(t), _) => Some(t),
            (None, Some(h)) if h.is_finite() && h > 0.0 && h <= 24.0 * 365.0 => {
                Some(Utc::now() + Duration::seconds((h * 3600.0) as i64))
            }
            _ => {
                return Err(ApiError::invalid(
                    "give `until`, a positive `hours`, or `clear`",
                ));
            }
        }
    };
    let view = svc::edit_view(
        &st.sup,
        MeshAccountMutation::Flag {
            name,
            pool: b.pool,
            until,
            reason: b.reason,
        },
    )
    .await?;
    Ok(Json(publish(&st, view)))
}

/// `POST /accounts/:name/login`: the command to run in a terminal. Every harness uses the
/// manual mode today; `device_auth` is reserved for a supervisor-driven codex flow.
pub async fn login_start(
    State(st): State<AppState>,
    Path(name): Path<String>,
    _body: OptionalJson<serde_json::Value>,
) -> ApiResult<Json<SignInStart>> {
    let s = st.clone();
    s.blocking(move || {
        let plan = svc::login_command(&st.sup, &name)?;
        Ok(Json(SignInStart::Manual {
            command: plan.command,
            cwd: None,
            note: plan.note,
        }))
    })
    .await
}

/// `GET /accounts/:name/login`: sign-in is only an auth-file existence check (SPEC 5.4).
pub async fn login_status(
    State(st): State<AppState>,
    Path(name): Path<String>,
) -> ApiResult<Json<SignInStatus>> {
    let s = st.clone();
    s.blocking(move || {
        let view = svc::view_of(&st.sup, &name)?;
        let (state, message) = match view.signed_in {
            SignInState::SignedIn => (SignInProgress::Done, None),
            SignInState::SignedOut => (SignInProgress::Pending, None),
            SignInState::Unknown => (
                SignInProgress::Pending,
                Some("the sign-in state cannot be detected for this account".to_string()),
            ),
        };
        Ok(Json(SignInStatus {
            signed_in: view.signed_in,
            mode: SignInMode::Manual,
            state,
            message,
        }))
    })
    .await
}
