//! Account operations (`account add|import|remove|enable|flag|login`, `/api/v1/accounts`).

use std::path::Path;

use chrono::{DateTime, Utc};
use so_accounts::{AccountsError, HostEnv, manage};
use so_core::proto::{
    AccountView, AccountsListResult, CAP_EXCEEDED, INTERNAL_ERROR, INVALID_PARAMS, NOT_FOUND,
    RpcError, UNAVAILABLE,
};
use so_core::{AccountFile, Config, Harness, validate_account_name};
use so_store::{FlagRow, Store, StoreError};

use super::{core_err, io_err};
use crate::handlers::harnesses_view;
use crate::runs::display_argv;
use crate::server::SupervisorState;
use crate::services::agents::refresh_skill;

/// A candidate account discovered on disk for import.
#[derive(Debug, Clone)]
pub struct ScanCandidate {
    pub home: String,
    pub name: String,
    pub harness: Harness,
}

/// Partial update for an account's configuration.
#[derive(Debug, Clone, Default)]
pub struct AccountPatch {
    pub cap: Option<u32>,
    pub priority: Option<i32>,
    pub enabled: Option<bool>,
    pub pools: Option<Vec<String>>,
}

/// Shell command and optional note to sign in to an account manually.
#[derive(Debug, Clone)]
pub struct LoginCommand {
    pub command: String,
    pub note: Option<String>,
}

fn account_err(e: AccountsError) -> RpcError {
    match e {
        AccountsError::NotFound(_) => RpcError::new(NOT_FOUND, e.to_string()),
        AccountsError::AlreadyExists(_) => RpcError::new(CAP_EXCEEDED, e.to_string()),
        AccountsError::Core(c) => core_err(c),
        AccountsError::Io { path, source } => io_err(&path, &source),
        AccountsError::AgyMultiAccountUnsupported(_)
        | AccountsError::AgySecondAccount { .. }
        | AccountsError::BinaryNotFound(_)
        | AccountsError::HomeMissing(_)
        | AccountsError::InvalidName(_)
        | AccountsError::OverlappingHome { .. }
        | AccountsError::UnsafePurge { .. }
        | AccountsError::ShadowsCommand { .. }
        | AccountsError::WrapperIsSelf { .. }
        | AccountsError::InvalidJson { .. }
        | AccountsError::CommandFailed { .. }
        | AccountsError::ContextTool { .. } => RpcError::new(INVALID_PARAMS, e.to_string()),
    }
}

fn store_err(e: StoreError) -> RpcError {
    match e {
        StoreError::NotFound { .. } => RpcError::new(NOT_FOUND, e.to_string()),
        StoreError::AmbiguousPrefix { .. } => RpcError::new(INVALID_PARAMS, e.to_string()),
        StoreError::Io(ref source) => io_err(Path::new("state.db"), source),
        other => {
            let m = other.to_string();
            tracing::warn!("internal error: {m}");
            RpcError::new(INTERNAL_ERROR, m.lines().next().unwrap_or_default())
        }
    }
}

pub(crate) fn host(state: &SupervisorState) -> Result<&HostEnv, RpcError> {
    state
        .host
        .as_ref()
        .ok_or_else(|| RpcError::new(UNAVAILABLE, "the host environment (HOME) is not available"))
}

fn valid_name(name: &str) -> Result<(), RpcError> {
    validate_account_name(name).map_err(|e| RpcError::new(INVALID_PARAMS, e.to_string()))
}

pub(crate) fn load_account(state: &SupervisorState, name: &str) -> Result<AccountFile, RpcError> {
    valid_name(name)?;
    let file = state.paths.account_file(name);
    if !file.exists() {
        return Err(RpcError::new(
            NOT_FOUND,
            format!("account `{name}` not found"),
        ));
    }
    AccountFile::load(&file).map_err(|e| {
        RpcError::new(
            INTERNAL_ERROR,
            format!("account `{name}` could not be loaded: {e}"),
        )
    })
}

/// Returns the current [`AccountView`] for `name`.
pub fn view_of(state: &SupervisorState, name: &str) -> Result<AccountView, RpcError> {
    valid_name(name)?;
    list(state)?
        .accounts
        .into_iter()
        .find(|a| a.name == name)
        .ok_or_else(|| RpcError::new(NOT_FOUND, format!("account `{name}` not found")))
}

/// Lists accounts with their current usage, load, cooldowns and sign-in state.
pub fn list(state: &SupervisorState) -> Result<AccountsListResult, RpcError> {
    let view = harnesses_view(state).map_err(|e| RpcError::new(UNAVAILABLE, e))?;
    Ok(AccountsListResult {
        accounts: view.accounts,
    })
}

/// Creates a new account, refreshes the installed skill, and returns its view.
pub fn add(
    state: &SupervisorState,
    harness: Harness,
    name: &str,
    home: Option<&str>,
) -> Result<AccountView, RpcError> {
    add_with_options(
        state,
        harness,
        name,
        manage::AddOptions {
            home,
            ..Default::default()
        },
    )
}

pub(crate) fn add_with_options(
    state: &SupervisorState,
    harness: Harness,
    name: &str,
    options: manage::AddOptions<'_>,
) -> Result<AccountView, RpcError> {
    valid_name(name)?;
    if let Some(pools) = &options.pools {
        validate_pool_names(pools)?;
    }
    let cfg = Config::load(&state.paths).map_err(core_err)?;
    manage::add_with_options(&state.paths, &cfg, host(state)?, harness, name, options)
        .map_err(account_err)?;
    refresh_skill(state);
    view_of(state, name)
}

/// Imports an existing harness home directory as a named account and returns its view.
pub fn import(
    state: &SupervisorState,
    harness: Harness,
    name: &str,
    home: &str,
) -> Result<AccountView, RpcError> {
    valid_name(name)?;
    let cfg = Config::load(&state.paths).map_err(core_err)?;
    let host = host(state)?;
    manage::import(&state.paths, &cfg, host, name, harness, home).map_err(account_err)?;
    refresh_skill(state);
    view_of(state, name)
}

/// Scans the host for unimported account directories.
pub fn scan(state: &SupervisorState) -> Result<Vec<ScanCandidate>, RpcError> {
    let host = host(state)?;
    let found = so_accounts::scan_new(&state.paths, host).map_err(account_err)?;
    Ok(found
        .into_iter()
        .map(|c| ScanCandidate {
            home: host.tildify(&c.home),
            name: c.name,
            harness: c.harness,
        })
        .collect())
}

/// Updates an account's cap, priority, enabled flag, or pools and returns its updated view.
pub fn patch(
    state: &SupervisorState,
    name: &str,
    patch: AccountPatch,
) -> Result<AccountView, RpcError> {
    let mut a = load_account(state, name)?;
    if let Some(cap) = patch.cap {
        a.cap = cap;
    }
    if let Some(p) = patch.priority {
        a.priority = p;
    }
    if let Some(e) = patch.enabled {
        if e && !a.enabled {
            manage::check_single_agy(&state.paths, host(state)?, &a.name, a.harness)
                .map_err(account_err)?;
        }
        a.enabled = e;
    }
    if let Some(pools) = patch.pools {
        validate_pool_names(&pools)?;
        a.pools = pools;
    }
    a.save(&state.paths).map_err(core_err)?;
    refresh_skill(state);
    view_of(state, name)
}

fn validate_pool_names(pools: &[String]) -> Result<(), RpcError> {
    if pools.iter().any(|p| p.trim().is_empty()) {
        return Err(RpcError::new(
            INVALID_PARAMS,
            "pool names must not be empty",
        ));
    }
    Ok(())
}

pub(crate) fn set_enabled(
    state: &SupervisorState,
    name: &str,
    enabled: bool,
) -> Result<AccountView, RpcError> {
    valid_name(name)?;
    manage::set_enabled(&state.paths, host(state)?, name, enabled).map_err(account_err)?;
    refresh_skill(state);
    view_of(state, name)
}

/// Removes an account (and optionally purges its home directory).
pub fn remove(state: &SupervisorState, name: &str, purge: bool) -> Result<(), RpcError> {
    valid_name(name)?;
    let cfg = Config::load(&state.paths).map_err(core_err)?;
    manage::remove(&state.paths, &cfg, host(state)?, name, purge).map_err(account_err)?;
    refresh_skill(state);
    Ok(())
}

/// Validates and applies a cooldown flag action on `name`, returning its updated view.
pub fn flag(
    state: &SupervisorState,
    name: &str,
    pool: Option<&str>,
    action: FlagAction,
    reason: Option<&str>,
) -> Result<AccountView, RpcError> {
    let account = load_account(state, name)?;
    if let Some(p) = pool
        && !account.pools.contains(&p.to_string())
    {
        return Err(RpcError::new(
            INVALID_PARAMS,
            format!("account `{name}` has no pool `{p}`"),
        ));
    }
    let pools = flag_pools(&account, pool);
    apply_flag(&state.store, name, &pools, action, reason).map_err(store_err)?;
    refresh_skill(state);
    view_of(state, name)
}

/// Builds the manual sign-in command for `name`.
pub fn login_command(state: &SupervisorState, name: &str) -> Result<LoginCommand, RpcError> {
    let (_, plan) = login_plan(state, name)?;
    Ok(LoginCommand {
        command: login_display(&plan),
        note: plan.note,
    })
}

pub(crate) fn login_plan(
    state: &SupervisorState,
    name: &str,
) -> Result<(AccountFile, manage::LoginPlan), RpcError> {
    let account = load_account(state, name)?;
    let plan = manage::login_command(&account, host(state)?, false).map_err(account_err)?;
    Ok((account, plan))
}

pub(crate) fn login_display(plan: &manage::LoginPlan) -> String {
    // `env` makes each K=V a regular argument, so quoting the entire assignment
    // preserves both shell safety and environment-assignment semantics.
    let mut argv = Vec::new();
    if !plan.env.is_empty() {
        argv.push("env".to_string());
        argv.extend(plan.env.iter().map(|(k, v)| format!("{k}={v}")));
    }
    argv.extend(plan.argv.iter().cloned());
    display_argv(&argv)
}

/// What to do with the flags of the chosen pools.
#[derive(Debug, Clone, Copy)]
pub enum FlagAction {
    Clear,
    Until(DateTime<Utc>),
}

/// The pools a flag request covers: the named pool, or all pools of the account.
pub fn flag_pools(account: &AccountFile, pool: Option<&str>) -> Vec<String> {
    match pool {
        Some(p) => vec![p.to_string()],
        None => account.pools.clone(),
    }
}

/// Sets (reason `manual` unless given) or clears the cooldown of `pools`.
pub fn apply_flag(
    store: &Store,
    account: &str,
    pools: &[String],
    action: FlagAction,
    reason: Option<&str>,
) -> so_store::Result<()> {
    for p in pools {
        match action {
            FlagAction::Clear => {
                store.clear_flag(account, p)?;
            }
            FlagAction::Until(until) => store.set_flag(&FlagRow {
                account: account.to_string(),
                pool: p.clone(),
                until,
                reason: reason.unwrap_or("manual").to_string(),
            })?,
        }
    }
    Ok(())
}
