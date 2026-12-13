//! Account socket methods backed by the same services as the web API and CLI.

use std::sync::Arc;

use chrono::{TimeDelta, Utc};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::Value;
use so_accounts::manage::AddOptions;
use so_core::proto::{
    AccountAddParams, AccountFlagParams, AccountFlagUntil, AccountImportParams, AccountLoginRef,
    AccountNameParams, AccountRemoveParams, AccountRemoveResult, EmptyParams, INVALID_PARAMS,
    METHOD_ACCOUNT_ADD, METHOD_ACCOUNT_DISABLE, METHOD_ACCOUNT_ENABLE, METHOD_ACCOUNT_FLAG,
    METHOD_ACCOUNT_IMPORT, METHOD_ACCOUNT_LIST, METHOD_ACCOUNT_LOGIN_CANCEL,
    METHOD_ACCOUNT_LOGIN_POLL, METHOD_ACCOUNT_LOGIN_START, METHOD_ACCOUNT_REMOVE,
    METHOD_ACCOUNT_SIGN_IN_REFRESH, METHOD_NOT_FOUND, RpcError,
};

use crate::account_login;
use crate::dispatch::internal;
use crate::server::SupervisorState;
use crate::services::{accounts, config_write_lock};

pub(crate) const OPERATOR_METHODS: &[&str] = &[
    METHOD_ACCOUNT_ADD,
    METHOD_ACCOUNT_IMPORT,
    METHOD_ACCOUNT_ENABLE,
    METHOD_ACCOUNT_DISABLE,
    METHOD_ACCOUNT_FLAG,
    METHOD_ACCOUNT_REMOVE,
    METHOD_ACCOUNT_LOGIN_START,
    METHOD_ACCOUNT_LOGIN_POLL,
    METHOD_ACCOUNT_LOGIN_CANCEL,
    METHOD_ACCOUNT_SIGN_IN_REFRESH,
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
        _ => {
            let (state, method) = (state.clone(), method.to_string());
            tokio::task::spawn_blocking(move || edit(&state, &method, value))
                .await
                .map_err(internal)?
        }
    }
}

fn edit(state: &SupervisorState, method: &str, value: Value) -> Result<Value, RpcError> {
    if method == METHOD_ACCOUNT_LIST {
        let _: EmptyParams = if value.is_null() {
            EmptyParams::default()
        } else {
            params(value)?
        };
        return json(accounts::list(state)?);
    }
    // Serialize file changes and login launch. Once started, a login runs independently.
    let _lock = config_write_lock();
    match method {
        METHOD_ACCOUNT_ADD => {
            let p: AccountAddParams = params(value)?;
            let options = AddOptions {
                home: p.home.as_deref(),
                cap: p.cap,
                priority: p.priority,
                pools: p.pools,
            };
            json(accounts::add_with_options(
                state, p.harness, &p.name, options,
            )?)
        }
        METHOD_ACCOUNT_IMPORT => {
            let p: AccountImportParams = params(value)?;
            json(accounts::import(state, p.harness, &p.name, &p.home)?)
        }
        METHOD_ACCOUNT_SIGN_IN_REFRESH => {
            let p: AccountNameParams = params(value)?;
            accounts::record_sign_in(state, &p.name)?;
            json(accounts::view_of(state, &p.name)?)
        }
        METHOD_ACCOUNT_ENABLE | METHOD_ACCOUNT_DISABLE => {
            let p: AccountNameParams = params(value)?;
            json(accounts::set_enabled(
                state,
                &p.name,
                method == METHOD_ACCOUNT_ENABLE,
            )?)
        }
        METHOD_ACCOUNT_FLAG => {
            let p: AccountFlagParams = params(value)?;
            let action = flag_action(p.clear, p.until)?;
            json(accounts::flag(
                state,
                &p.name,
                p.pool.as_deref(),
                action,
                p.reason.as_deref(),
            )?)
        }
        METHOD_ACCOUNT_REMOVE => {
            let p: AccountRemoveParams = params(value)?;
            state.logins.ensure_idle(&p.name)?;
            accounts::remove(state, &p.name, p.purge)?;
            json(AccountRemoveResult { removed: true })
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
