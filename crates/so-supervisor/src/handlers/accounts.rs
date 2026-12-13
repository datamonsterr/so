//! Account socket methods backed by the same services as the web API and CLI.

use std::sync::Arc;

use chrono::{TimeDelta, Utc};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::Value;
use so_core::proto::{
    AccountAddParams, AccountFlagParams, AccountFlagUntil, AccountLoginRef, AccountNameParams,
    AccountRemoveParams, AccountRemoveResult, EmptyParams, INVALID_PARAMS, METHOD_ACCOUNT_ADD,
    METHOD_ACCOUNT_DISABLE, METHOD_ACCOUNT_ENABLE, METHOD_ACCOUNT_FLAG, METHOD_ACCOUNT_LIST,
    METHOD_ACCOUNT_LOGIN_CANCEL, METHOD_ACCOUNT_LOGIN_POLL, METHOD_ACCOUNT_LOGIN_START,
    METHOD_ACCOUNT_REMOVE, METHOD_NOT_FOUND, MeshAccountMutation, RpcError,
};

use crate::account_login;
use crate::dispatch::internal;
use crate::server::SupervisorState;
use crate::services::accounts;

pub(crate) const OPERATOR_METHODS: &[&str] = &[
    METHOD_ACCOUNT_ADD,
    METHOD_ACCOUNT_ENABLE,
    METHOD_ACCOUNT_DISABLE,
    METHOD_ACCOUNT_FLAG,
    METHOD_ACCOUNT_REMOVE,
    METHOD_ACCOUNT_LOGIN_START,
    METHOD_ACCOUNT_LOGIN_POLL,
    METHOD_ACCOUNT_LOGIN_CANCEL,
];

fn params<T: DeserializeOwned>(value: Value) -> Result<T, RpcError> {
    serde_json::from_value(value)
        .map_err(|e| RpcError::new(INVALID_PARAMS, format!("invalid account params: {e}")))
}

fn json(value: impl Serialize) -> Result<Value, RpcError> {
    serde_json::to_value(value).map_err(internal)
}

pub(crate) async fn handle(
    state: &Arc<SupervisorState>,
    method: &str,
    value: Value,
) -> Result<Value, RpcError> {
    match method {
        METHOD_ACCOUNT_LOGIN_START => {
            let p: AccountNameParams = params(value)?;
            json(account_login::start(state.clone(), p.name).await?)
        }
        METHOD_ACCOUNT_LOGIN_POLL => {
            let p: AccountLoginRef = params(value)?;
            json(state.logins.poll(&p.login_id)?)
        }
        METHOD_ACCOUNT_LOGIN_CANCEL => {
            let p: AccountLoginRef = params(value)?;
            json(state.logins.cancel(&p.login_id).await?)
        }
        METHOD_ACCOUNT_LIST => {
            let _: EmptyParams = if value.is_null() {
                EmptyParams::default()
            } else {
                params(value)?
            };
            let state = state.clone();
            tokio::task::spawn_blocking(move || json(accounts::list(&state)?))
                .await
                .map_err(internal)?
        }
        METHOD_ACCOUNT_ADD => {
            let p: AccountAddParams = params(value)?;
            json(
                accounts::edit_view(
                    state,
                    MeshAccountMutation::Add {
                        harness: p.harness,
                        name: Some(p.name),
                        count: 1,
                        home: p.home,
                        cap: p.cap,
                        priority: p.priority,
                        pools: p.pools,
                    },
                )
                .await?,
            )
        }
        METHOD_ACCOUNT_ENABLE | METHOD_ACCOUNT_DISABLE => {
            let p: AccountNameParams = params(value)?;
            json(
                accounts::edit_view(
                    state,
                    MeshAccountMutation::Patch {
                        name: p.name,
                        enabled: Some(method == METHOD_ACCOUNT_ENABLE),
                        cap: None,
                        priority: None,
                        pools: None,
                    },
                )
                .await?,
            )
        }
        METHOD_ACCOUNT_FLAG => {
            let p: AccountFlagParams = params(value)?;
            let until = match flag_action(p.clear, p.until)? {
                accounts::FlagAction::Clear => None,
                accounts::FlagAction::Until(until) => Some(until),
            };
            json(
                accounts::edit_view(
                    state,
                    MeshAccountMutation::Flag {
                        name: p.name,
                        pool: p.pool,
                        until,
                        reason: p.reason,
                    },
                )
                .await?,
            )
        }
        METHOD_ACCOUNT_REMOVE => {
            let p: AccountRemoveParams = params(value)?;
            let (_, warnings) = accounts::edit_with_warnings(
                state,
                MeshAccountMutation::Remove {
                    name: p.name,
                    purge: p.purge,
                },
            )
            .await?;
            json(AccountRemoveResult {
                removed: true,
                warnings,
            })
        }
        _ => Err(RpcError::new(METHOD_NOT_FOUND, "unknown account method")),
    }
}

fn flag_action(
    clear: bool,
    until: Option<AccountFlagUntil>,
) -> Result<accounts::FlagAction, RpcError> {
    let action = match (clear, until) {
        (true, None) => accounts::FlagAction::Clear,
        (false, Some(AccountFlagUntil::At(at))) => accounts::FlagAction::Until(at),
        (false, Some(AccountFlagUntil::Duration(duration))) => {
            let duration = duration.as_duration();
            let at = TimeDelta::from_std(duration)
                .ok()
                .filter(|_| !duration.is_zero())
                .and_then(|delta| Utc::now().checked_add_signed(delta))
                .ok_or_else(|| {
                    RpcError::new(
                        INVALID_PARAMS,
                        "cooldown duration must be positive and in range",
                    )
                })?;
            accounts::FlagAction::Until(at)
        }
        _ => {
            return Err(RpcError::new(
                INVALID_PARAMS,
                "specify exactly one of until or clear",
            ));
        }
    };
    Ok(action)
}
