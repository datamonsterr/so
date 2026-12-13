use std::fs;
use std::io;
use std::sync::atomic::Ordering;

use iroh::SecretKey;
use so_accounts::manage;
use so_core::proto::{CAP_EXCEEDED, NOT_FOUND, RpcError};
use so_core::{AccountFile, Config};

use super::super::accounts::AccountChanges;
use super::super::mesh_log::{Body, History, View};
use super::super::{member_required, unavailable};
use super::{Member, Members};

pub(crate) struct AccountLog<'a> {
    history: History,
    key: &'a SecretKey,
    store: &'a so_store::Store,
}

impl AccountLog<'_> {
    pub(crate) fn ensure_can_create(&self, name: &str) -> Result<(), RpcError> {
        let view = self.history.replay()?;
        if let Some(account) = view.accounts.get(name) {
            if account.present {
                return Err(RpcError::new(
                    CAP_EXCEEDED,
                    format!("account {name} already exists"),
                ));
            }
            if account.holder() != Some(self.key.public()) {
                return Err(RpcError::new(
                    CAP_EXCEEDED,
                    "a removed account can only be re-created by its verified holder",
                ));
            }
        }
        if self
            .store
            .mesh_other_account_claim(name, Some(&self.key.public().to_string()))
            .map_err(|_| unavailable("could not verify account holder"))?
        {
            return Err(RpcError::new(
                CAP_EXCEEDED,
                "account has a previously observed different holder",
            ));
        }
        Ok(())
    }

    pub(crate) fn create(&mut self, name: &str, fields: AccountChanges) -> Result<(), RpcError> {
        self.ensure_can_create(name)?;
        if !self.history.replay()?.accounts.contains_key(name) {
            self.history.append(
                self.key,
                Body::Holder {
                    name: name.to_owned(),
                    endpoint_id: self.key.public(),
                    epoch: 1,
                },
            )?;
        }
        self.history.append(
            self.key,
            Body::AccountSet {
                name: name.to_owned(),
                fields,
            },
        )
    }

    pub(crate) fn set(&mut self, name: &str, fields: AccountChanges) -> Result<(), RpcError> {
        self.ensure_present(name)?;
        self.history.append(
            self.key,
            Body::AccountSet {
                name: name.to_owned(),
                fields,
            },
        )
    }

    pub(crate) fn remove(&mut self, name: &str) -> Result<(), RpcError> {
        self.ensure_present(name)?;
        self.history.append(
            self.key,
            Body::AccountRemoved {
                name: name.to_owned(),
            },
        )
    }

    fn ensure_present(&self, name: &str) -> Result<(), RpcError> {
        if self
            .history
            .replay()?
            .accounts
            .get(name)
            .is_some_and(|account| account.present)
        {
            Ok(())
        } else {
            Err(RpcError::new(
                NOT_FOUND,
                format!("account {name} not found in Mesh history"),
            ))
        }
    }
}

impl Members {
    pub(super) fn refresh_accounts(&self, view: &View) {
        let Some(host) = &self.host else { return };
        let local = self.key.public();
        if !view.members.contains_key(&local) || view.accounts.is_empty() {
            return;
        }
        let Ok(config) = Config::load(&self.paths) else {
            tracing::warn!("could not load configuration for Mesh account projection");
            self.accounts_need_projection.store(true, Ordering::Relaxed);
            return;
        };
        let mut failed = false;
        for (name, account) in &view.accounts {
            let result = (|| {
                if let Some(mut file) = account.project(view, local, name) {
                    if let Some(holder) = account.holder()
                        && self
                            .store
                            .mesh_other_account_claim(name, Some(&holder.to_string()))
                            .map_err(io::Error::other)?
                    {
                        file.holder = None;
                    }
                    if account.holder() != Some(local) {
                        let projected = AccountFile::load(&self.paths.account_file(name)).ok();
                        let default_home = host.expand(&file.home).map_err(io::Error::other)?;
                        // An unenrolled directory could contain a different local login, or
                        // be a symlink. Give the replica a home separate from those files.
                        let previous = projected
                            .filter(|old| old.holder_epoch.is_some() && old.holder == file.holder);
                        if let Some(previous) = previous {
                            file.home = previous.home;
                        } else if fs::symlink_metadata(default_home).is_ok() {
                            let directory =
                                self.paths.config_dir.join("mesh/account-homes").join(name);
                            file.home = directory.to_string_lossy().into_owned();
                        }
                    }
                    manage::project(&self.paths, &config, host, &file).map_err(io::Error::other)?;
                } else if !account.present {
                    // Only remove definitions managed by the Mesh. A tombstone may arrive
                    // before any projection was created here.
                    let file = self.paths.account_file(name);
                    if account.defined_by(local)
                        || AccountFile::load(&file).is_ok_and(|file| file.holder_epoch.is_some())
                    {
                        manage::unproject(&self.paths, &config, host, name)
                            .map_err(io::Error::other)?;
                    }
                }
                account
                    .write_flags(&self.store, name)
                    .map_err(io::Error::other)
            })();
            if result.is_err() {
                tracing::warn!(account = %name, "could not project Mesh account");
                failed = true;
            }
        }
        self.accounts_need_projection
            .store(failed, Ordering::Relaxed);
    }

    fn add_unmeshed_accounts(&self, history: &mut History) -> Result<bool, RpcError> {
        let view = history.replay()?;
        let files = AccountFile::list(&self.paths)
            .map_err(|_| unavailable("could not load local accounts"))?;
        let mut added = false;
        let mut log = AccountLog {
            history: history.clone(),
            key: &self.key,
            store: &self.store,
        };
        for account in files {
            if account.holder_epoch.is_some()
                || account.holder.is_some()
                || view.accounts.contains_key(&account.name)
            {
                continue;
            }
            let fields = self.initial_fields(&account)?;
            log.create(&account.name, fields)?;
            added = true;
        }
        if added {
            *history = log.history;
        }
        Ok(added)
    }

    pub(in crate::mesh) async fn bootstrap_accounts(
        self: &std::sync::Arc<Self>,
        local: Member,
    ) -> Result<(), RpcError> {
        self.update(move |members, changes| {
            let mut history = members.local_history(changes, local)?;
            if members.add_unmeshed_accounts(&mut history)? {
                members.install(changes, history)?;
            }
            Ok(())
        })
        .await
    }

    pub(in crate::mesh) async fn joining_history(
        self: &std::sync::Arc<Self>,
        local: Member,
    ) -> Result<Option<History>, RpcError> {
        self.update(move |members, changes| {
            let mut history = members.local_history(changes, local)?;
            let added = members.add_unmeshed_accounts(&mut history)?;
            if added {
                return history.shareable(&history.replay()?).map(Some);
            }
            members.shareable(changes)
        })
        .await
    }

    pub(in crate::mesh) fn edit_accounts<T>(
        &self,
        local: Member,
        edit: impl FnOnce(&mut AccountLog<'_>) -> Result<T, RpcError>,
    ) -> Result<T, RpcError> {
        let mut changes = self.changes();
        if !changes.pairing {
            return Err(member_required());
        }
        if let Some(history) = &changes.history
            && !history.replay()?.members.contains_key(&self.key.public())
        {
            return Err(member_required());
        }
        let history = self.local_history(&changes, local)?;
        let mut log = AccountLog {
            history,
            key: &self.key,
            store: &self.store,
        };
        let result = edit(&mut log)?;
        self.install(&mut changes, log.history)?;
        Ok(result)
    }

    pub(in crate::mesh) fn refresh_account_sign_ins(&self) -> Result<(), RpcError> {
        let Some(host) = &self.host else {
            return Ok(());
        };
        let mut changes = self.changes();
        let local = self.key.public();
        let Some(history) = changes.history.as_ref().filter(|_| changes.pairing) else {
            return Ok(());
        };
        let view = history.replay()?;
        if !view.members.contains_key(&local) {
            return Ok(());
        }
        let mut log = AccountLog {
            history: history.clone(),
            key: &self.key,
            store: &self.store,
        };
        let mut changed = false;
        for (name, state) in &view.accounts {
            if state.holder() != Some(local)
                || !state.defined_by(local)
                || self
                    .store
                    .mesh_other_account_claim(name, Some(&local.to_string()))
                    .map_err(|_| unavailable("could not verify account holder"))?
            {
                continue;
            }
            let Some(account) = state.project(&view, local, name) else {
                continue;
            };
            let Some(signed_in) = so_accounts::sign_in_state(&account, host)
                .ok()
                .map(crate::handlers::sign_in_state_of)
                .filter(|status| Some(*status) != state.signed_in())
            else {
                continue;
            };
            log.set(
                name,
                AccountChanges {
                    signed_in: Some(signed_in),
                    ..Default::default()
                },
            )?;
            changed = true;
        }
        if changed {
            self.install(&mut changes, log.history)?;
        } else if self.accounts_need_projection.load(Ordering::Relaxed) {
            self.refresh_accounts(&view);
        }
        Ok(())
    }

    fn initial_fields(&self, account: &AccountFile) -> Result<AccountChanges, RpcError> {
        let mut fields = AccountChanges::initial(account, &self.store)?;
        fields.signed_in = self.host.as_ref().map(|host| {
            crate::handlers::sign_in_state_of(
                so_accounts::sign_in_state(account, host).unwrap_or(so_accounts::SignIn::Unknown),
            )
        });
        Ok(fields)
    }
}
