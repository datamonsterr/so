use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use so_accounts::{HostEnv, manage};
use so_core::proto::{MeshAccountMutation, MeshAccountResult, RpcError, SignInState};
use so_core::{AccountFile, Config, validate_account_name};

use super::super::account_log::{AccountField, Definition};
use super::super::invalid;
use super::super::invite::contains_secret_bytes;
use super::super::mesh_log::{Body, History, View};
use super::account_projection::{read_local_account, storage};
use super::{Member, Members};
use crate::SupervisorState;
use crate::services::accounts::{AccountPatch, account_err, validate_patch};
use crate::services::config_write_lock;

impl Members {
    fn publish_account(&self, history: &mut History, body: Body) -> Result<(), RpcError> {
        if let Body::AccountSet { field, .. } = &body
            && let Some(reason) = field.invalid_reason()
        {
            return Err(invalid(reason));
        }
        // Only pool names allow person-supplied text here. Cache the relevant
        // environment once as defence in depth against accidental pasting.
        let pools = match &body {
            Body::AccountSet {
                field: AccountField::Definition(definition),
                ..
            } => &definition.pools[..],
            Body::AccountSet {
                field: AccountField::Pools(pools),
                ..
            } => &pools[..],
            Body::AccountSet {
                field: AccountField::Flag { pool, .. },
                ..
            } => std::slice::from_ref(pool),
            _ => &[],
        };
        if !pools.is_empty() && pool_contains_secret(pools) {
            return Err(invalid("mesh_account_secret"));
        }
        history.append(&self.key, body)
    }

    fn account_set(
        &self,
        history: &mut History,
        name: &str,
        field: AccountField,
    ) -> Result<(), RpcError> {
        self.publish_account(
            history,
            Body::AccountSet {
                account: name.to_owned(),
                field,
            },
        )
    }

    fn create_definition(
        &self,
        history: &mut History,
        account: &AccountFile,
        host: &HostEnv,
    ) -> Result<(), RpcError> {
        let definition = AccountField::Definition(Definition {
            harness: account.harness,
            cap: account.cap,
            priority: account.priority,
            enabled: account.enabled,
            pools: account.pools.clone(),
            pass_env: account.pass_env.clone(),
            signed_in: observed_sign_in(account, host),
        });
        if let Some(reason) = definition.invalid_reason() {
            return Err(invalid(reason));
        }
        // Publish nothing if either of the two signed entries does not fit.
        let mut staged = history.clone();
        self.publish_account(
            &mut staged,
            Body::Holder {
                account: account.name.clone(),
                endpoint_id: self.key.public(),
                epoch: 1,
                proof: None,
            },
        )?;
        self.account_set(&mut staged, &account.name, definition)?;
        *history = staged;
        Ok(())
    }

    /// Adopts compatible standalone files independently. A rejected definition
    /// remains local and the rest of Mesh startup or joining can continue.
    pub(super) fn adopt_accounts(&self, history: &mut History, view: &View) -> bool {
        let paths = match self.account_paths() {
            Ok(paths) => paths,
            Err(_) => return false,
        };
        let files = match AccountFile::files(&paths) {
            Ok(files) => files,
            Err(_) => {
                tracing::warn!("could not enumerate local accounts for Mesh adoption");
                return false;
            }
        };
        let host = HostEnv::detect();
        let mut skips = BTreeMap::new();
        let mut adopted = false;
        for path in files {
            let Some(name) = path
                .file_stem()
                .and_then(|stem| stem.to_str())
                .filter(|name| validate_account_name(name).is_ok())
            else {
                continue;
            };
            if view
                .accounts
                .get(name)
                .is_some_and(|state| state.claimed_by(self.key.public()))
            {
                continue;
            }
            let outcome = match read_local_account(&path) {
                Some(account) if account.holder.is_none() => host
                    .as_ref()
                    .map_err(|_| invalid("local HOME could not be resolved"))
                    .and_then(|host| self.create_definition(history, &account, host)),
                Some(_) => continue,
                None => Err(invalid("local account file is invalid or unreadable")),
            };
            match outcome {
                Ok(()) => adopted = true,
                Err(error) => {
                    tracing::warn!(account = name, reason = %error.message, "Mesh account not shared");
                    skips.insert(name.to_owned(), error.message);
                }
            }
        }
        let mut stored = self
            .account_skips
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if *stored != skips {
            // Machine-local diagnostics only: if the join fails after this write, the file
            // still names accounts that are not shared, and the next adoption rewrites it.
            // The memory copy changes only after the write, so a failed write is retried.
            let path = so_core::account::mesh_account_skips_path(&paths);
            let persisted = serde_json::to_vec(&skips)
                .ok()
                .is_some_and(|bytes| so_core::fsutil::write_atomic(&path, &bytes).is_ok());
            if persisted {
                *stored = skips;
            } else {
                tracing::warn!("could not persist local Mesh account warnings");
            }
        }
        adopted
    }

    /// Adopts `name` now if a local edit made it compatible.
    pub async fn readopt_skipped(self: &Arc<Self>, name: String) -> Result<(), RpcError> {
        self.update(move |members, changes| {
            if !members.skipped_accounts().contains_key(&name) {
                return Ok(());
            }
            let _lock = config_write_lock();
            let Some(mut history) = changes.history.clone() else {
                return Ok(());
            };
            let view = history.replay()?;
            if view.members.contains_key(&members.key.public())
                && members.adopt_accounts(&mut history, &view)
            {
                members.install(changes, history)?;
            }
            Ok(())
        })
        .await
    }

    pub(in crate::mesh) fn skipped_accounts(&self) -> BTreeMap<String, String> {
        self.account_skips
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone()
    }

    pub async fn account_mutation(
        self: &Arc<Self>,
        action: MeshAccountMutation,
        local: Member,
        state: Arc<SupervisorState>,
    ) -> Result<Option<MeshAccountResult>, RpcError> {
        self.update(move |members, changes| {
            let _lock = config_write_lock();
            if let MeshAccountMutation::Remove { name, .. } = &action {
                state.logins.ensure_idle(name)?;
            }
            if !changes.pairing {
                return Ok(None);
            }
            let mut history = match &changes.history {
                Some(history)
                    if history
                        .replay()?
                        .members
                        .contains_key(&members.key.public()) =>
                {
                    history.clone()
                }
                Some(_) => return Ok(None),
                None => members.local_history(changes, local)?,
            };
            let view = history.replay()?;
            let paths = members.account_paths()?;
            let cfg = Config::load(&paths).map_err(|_| storage())?;
            let host = crate::services::accounts::host(&state)?;
            if !matches!(
                action,
                MeshAccountMutation::Add { .. } | MeshAccountMutation::Import { .. }
            ) && let Some(name) = action.name()
                && members.skipped_accounts().contains_key(name)
                && paths.account_file(name).exists()
                && !view
                    .accounts
                    .get(name)
                    .is_some_and(|account| account.claimed_by(members.key.public()))
            {
                return Ok(None);
            }
            let mut result = MeshAccountResult {
                created: Vec::new(),
                error: None,
                warnings: Vec::new(),
            };
            let mut annotation = None;
            let mut purge_home = None;
            match action {
                MeshAccountMutation::Add {
                    harness,
                    name,
                    count,
                    home,
                    cap,
                    priority,
                    pools,
                } => match name {
                    Some(name) if count == 1 => {
                        result.created.push(
                            manage::add_with_options(
                                &paths,
                                &cfg,
                                host,
                                harness,
                                &name,
                                manage::AddOptions {
                                    home: home.as_deref(),
                                    cap,
                                    priority,
                                    pools,
                                },
                            )
                            .map_err(account_err)?,
                        );
                    }
                    None if (1..=999).contains(&count)
                        && cap.is_none()
                        && priority.is_none()
                        && pools.is_none() =>
                    {
                        let batch = manage::add_numbered(&paths, &cfg, host, harness, count);
                        result.created = batch.created;
                        result.error = batch.error.map(|error| error.to_string());
                    }
                    _ => return Err(invalid("mesh_account_invalid")),
                },
                MeshAccountMutation::Import {
                    harness,
                    name,
                    home,
                } => {
                    result.created.push(
                        manage::import(&paths, &cfg, host, &name, harness, &home)
                            .map_err(account_err)?,
                    );
                }
                MeshAccountMutation::Patch {
                    name,
                    cap,
                    priority,
                    enabled,
                    pools,
                } => {
                    visible_account(&view, &name)?;
                    let mut account = crate::services::accounts::load_account(&state, &name)?;
                    validate_patch(
                        &paths,
                        host,
                        &mut account,
                        &AccountPatch {
                            cap,
                            priority,
                            enabled,
                            pools: pools.clone(),
                        },
                    )?;
                    for field in [
                        cap.map(AccountField::Cap),
                        priority.map(AccountField::Priority),
                        enabled.map(AccountField::Enabled),
                        pools.map(AccountField::Pools),
                    ]
                    .into_iter()
                    .flatten()
                    {
                        members.account_set(&mut history, &name, field)?;
                    }
                }
                MeshAccountMutation::Flag {
                    name,
                    pool,
                    until,
                    reason,
                } => {
                    visible_account(&view, &name)?;
                    let account =
                        AccountFile::load(&paths.account_file(&name)).map_err(|_| storage())?;
                    let pools =
                        crate::services::accounts::checked_flag_pools(&account, pool.as_deref())?;
                    for pool in &pools {
                        members.account_set(
                            &mut history,
                            &name,
                            AccountField::Flag {
                                pool: pool.clone(),
                                until,
                            },
                        )?;
                    }
                    if let (Some(until), Some(reason)) = (until, reason) {
                        annotation = Some((name, pools, until, so_core::redact::redact(&reason)));
                    }
                }
                MeshAccountMutation::Remove { name, purge } => {
                    visible_account(&view, &name)?;
                    members.publish_account(
                        &mut history,
                        Body::AccountRemoved {
                            account: name.clone(),
                        },
                    )?;
                    if purge {
                        let account = crate::services::accounts::load_account(&state, &name)?;
                        purge_home = manage::prepare_purge(&paths, &cfg, host, &account)
                            .map_err(account_err)?;
                    }
                }
            }
            let pending = std::mem::take(&mut result.created);
            let mut pending = pending.into_iter();
            while let Some(account) = pending.next() {
                if let Err(error) = members.create_definition(&mut history, &account, host) {
                    for uncommitted in std::iter::once(account).chain(pending) {
                        let _ = manage::remove(&paths, &cfg, host, &uncommitted.name, false);
                    }
                    if result.created.is_empty() {
                        return Err(error);
                    }
                    result.error = Some(error.message);
                    break;
                }
                result.created.push(account);
            }
            if let Err(error) = members.install(changes, history) {
                for account in &result.created {
                    let _ = manage::remove(&paths, &cfg, host, &account.name, false);
                }
                return Err(error);
            }
            if let Some(home) = purge_home
                && let Err(error) = manage::purge_home(&home)
            {
                let warning = format!(
                    "account removal committed, but credential directory {} could not be removed",
                    home.display()
                );
                tracing::warn!(%error, "{warning}");
                result.warnings.push(warning);
            }
            if members.account_projection_dirty.load(Ordering::Relaxed) {
                let mut error = storage();
                for warning in &result.warnings {
                    error.message = format!("{}; {warning}", error.message);
                }
                return Err(error);
            }
            if let Some((name, pools, until, reason)) = annotation {
                members
                    .store
                    .annotate_mesh_account_flags(&name, &pools, until, &reason)
                    .map_err(|_| storage())?;
            }
            Ok(Some(result))
        })
        .await
    }

    pub async fn refresh_sign_ins(self: &Arc<Self>) -> Result<(), RpcError> {
        if !self.has_held_accounts.load(Ordering::Relaxed)
            && !self.account_projection_dirty.load(Ordering::Relaxed)
        {
            return Ok(());
        }
        self.update(|members, changes| {
            let Some(history) = changes.history.as_ref() else {
                return Ok(());
            };
            if members.account_projection_dirty.load(Ordering::Relaxed)
                && members.projection_retry_due()
            {
                members.refresh_accounts(&history.replay()?);
            }
            if !members.has_held_accounts.load(Ordering::Relaxed) {
                changes.sign_in_observations.clear();
                return Ok(());
            }

            let paths = members.account_paths()?;
            let host = HostEnv::detect().map_err(|_| storage())?;
            let previous = std::mem::take(&mut changes.sign_in_observations);
            let mut observed = Vec::new();
            for account in AccountFile::files(&paths)
                .map_err(|_| storage())?
                .into_iter()
                .filter_map(|path| read_local_account(&path))
            {
                if account.held_here != Some(true) {
                    continue;
                }
                let state = observed_sign_in(&account, &host);
                if Some(state) != account.mesh_signed_in {
                    // Require two consecutive samples. A transient change writes nothing.
                    if previous.get(&account.name) == Some(&state) {
                        observed.push((account.name, state));
                    } else {
                        changes.sign_in_observations.insert(account.name, state);
                    }
                }
            }
            if !observed.is_empty() {
                let mut history = history.clone();
                for (name, state) in observed {
                    members.account_set(&mut history, &name, AccountField::SignedIn(state))?;
                }
                members.install(changes, history)?;
            }
            Ok(())
        })
        .await
    }
}

fn visible_account(view: &View, name: &str) -> Result<(), RpcError> {
    validate_account_name(name).map_err(|_| invalid("mesh_account_invalid"))?;
    if view.accounts.get(name).is_some_and(|account| {
        account.active() && account.harness().is_some() && account.holder().is_some()
    }) {
        return Ok(());
    }
    Err(RpcError::new(
        so_core::proto::NOT_FOUND,
        "account not found",
    ))
}

fn observed_sign_in(account: &AccountFile, host: &HostEnv) -> SignInState {
    crate::handlers::sign_in_state_of(
        so_accounts::sign_in_state(account, host).unwrap_or(so_accounts::SignIn::Unknown),
    )
}

fn pool_contains_secret(pools: &[String]) -> bool {
    use std::sync::OnceLock;

    static SECRETS: OnceLock<Vec<String>> = OnceLock::new();
    let secrets = SECRETS.get_or_init(|| {
        std::env::vars_os()
            .filter_map(|(name, value)| {
                let name = name.to_string_lossy().to_ascii_uppercase();
                let value = value.into_string().ok()?;
                (value.len() >= 8
                    && [
                        "TOKEN",
                        "SECRET",
                        "API_KEY",
                        "PASSWORD",
                        "PASSWD",
                        "CREDENTIAL",
                    ]
                    .iter()
                    .any(|word| name.contains(word)))
                .then_some(value)
            })
            .collect()
    });
    secrets
        .iter()
        .any(|value| contains_secret_bytes(pools.iter().map(String::as_str), value.as_bytes()))
}
