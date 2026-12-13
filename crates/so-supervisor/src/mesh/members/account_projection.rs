use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;

use so_accounts::{HostEnv, manage};
use so_core::proto::RpcError;
use so_core::{AccountFile, Config, Paths};
use so_store::FlagRow;

use super::super::account_log::AccountField;
use super::super::mesh_log::View;
use super::super::unavailable;
use super::Members;

pub(super) fn storage() -> RpcError {
    unavailable("mesh_account_storage_failure")
}

/// Ignore non-files before attempting IO on an account path during Mesh startup.
pub(super) fn read_local_account(path: &Path) -> Option<AccountFile> {
    if !fs::metadata(path).is_ok_and(|metadata| metadata.is_file()) {
        return None;
    }
    AccountFile::load(path).ok()
}

impl Members {
    pub(super) fn account_paths(&self) -> Result<Paths, RpcError> {
        Ok(Paths::from_dir(
            self.dir.parent().ok_or_else(storage)?.to_owned(),
        ))
    }

    pub(super) fn refresh_accounts(&self, view: &View) {
        let own = self.key.public();
        self.has_held_accounts.store(
            view.members.contains_key(&own)
                && view
                    .accounts
                    .values()
                    .any(|state| state.active() && state.holder() == Some(own)),
            Ordering::Relaxed,
        );
        let failed = self.project_accounts(view).is_err();
        self.account_projection_dirty
            .store(failed, Ordering::Relaxed);
        if failed {
            tracing::warn!("could not regenerate account files from Mesh history");
        }
    }

    fn project_accounts(&self, view: &View) -> Result<(), RpcError> {
        let paths = self.account_paths()?;
        let accounts: Vec<_> = AccountFile::files(&paths)
            .map_err(|_| storage())?
            .into_iter()
            .filter_map(|file| read_local_account(&file))
            .collect();
        let skipped = self.skipped_accounts();
        if view.accounts.is_empty() && accounts.iter().all(|account| account.holder.is_none()) {
            return Ok(());
        }
        let host = HostEnv::detect().map_err(|_| storage())?;
        let cfg = Config::load(&paths).map_err(|_| storage())?;
        let self_id = self.key.public();
        let local = view.members.get(&self_id);
        let mut projected = BTreeSet::new();
        let mut flags = Vec::new();
        if let Some(local) = local {
            for (name, state) in view.accounts.iter().filter(|(_, state)| state.active()) {
                if skipped.contains_key(name)
                    && paths.account_file(name).exists()
                    && !state.claimed_by(self_id)
                {
                    continue;
                }
                let (Some(harness), Some(holder)) = (state.harness(), state.holder()) else {
                    continue;
                };
                let old = accounts.iter().find(|account| account.name == *name);
                let default_home = if holder == self_id {
                    format!("~/.{name}")
                } else {
                    paths
                        .config_dir
                        .join("mesh/accounts")
                        .join(name)
                        .to_string_lossy()
                        .into_owned()
                };
                // Home and binary are local overrides for the Holder. A non-Holder
                // always gets a fresh managed home and its local harness binary.
                let local_settings =
                    old.filter(|account| holder == self_id && account.held_here != Some(false));
                let home = local_settings.map_or(default_home.as_str(), |account| &account.home);
                let binary = local_settings.map_or(harness.as_str(), |account| &account.binary);
                let mut account =
                    AccountFile::new(name, harness, home, binary).map_err(|_| storage())?;
                account.held_here = Some(holder == self_id);
                account.holder = Some(
                    view.members
                        .get(&holder)
                        .map_or_else(|| holder.to_string(), |machine| machine.name.clone()),
                );
                // Replay accepts only epoch-1 self-claims until Holder moves ship.
                account.holder_epoch = Some(1);
                account.mesh_conflict = match old {
                    Some(old) if holder != self_id && old.held_here != Some(false) => {
                        let conflict = stash_conflict(&paths, old)?;
                        Some(conflict.to_string_lossy().into_owned())
                    }
                    old => old.and_then(|account| account.mesh_conflict.clone()),
                };
                account.local_machine = Some(local.name.clone());
                for field in state.fields() {
                    field.apply(&mut account);
                    if let AccountField::Flag {
                        pool,
                        until: Some(until),
                    } = field
                    {
                        flags.push(FlagRow {
                            account: name.clone(),
                            pool: pool.clone(),
                            until: *until,
                            reason: "manual".to_owned(),
                        });
                    }
                }
                if old != Some(&account)
                    || !so_accounts::is_managed(
                        &host
                            .expand(&cfg.accounts.wrapper_dir)
                            .map_err(|_| storage())?
                            .join(name),
                    )
                {
                    manage::project(&paths, &cfg, &host, &account).map_err(|_| storage())?;
                }
                projected.insert(name);
            }
        }

        for mut account in accounts {
            if account.holder.is_none() || projected.contains(&account.name) {
                continue;
            }
            if local.is_none() && account.held_here == Some(true) {
                account.holder = None;
                account.holder_epoch = None;
                account.held_here = None;
                account.local_machine = None;
                account.mesh_signed_in = None;
                account.mesh_conflict = None;
                account.save(&paths).map_err(|_| storage())?;
            } else {
                manage::remove(&paths, &cfg, &host, &account.name, false).map_err(|_| storage())?;
            }
        }
        self.store
            .project_mesh_account_flags(&flags)
            .map_err(|_| storage())
    }
}

/// Links the original TOML before replacing its active projection. Repeating the
/// projection after a crash reuses the same file. Credential directories stay in place.
fn stash_conflict(paths: &Paths, account: &AccountFile) -> Result<PathBuf, RpcError> {
    let root = paths.config_dir.join("mesh/conflicts");
    let _root = super::super::private_dir(&root).map_err(|_| storage())?;
    let source = paths.account_file(&account.name);
    for index in 0_u32..=u32::MAX {
        let dir = if index == 0 {
            root.clone()
        } else {
            root.join(index.to_string())
        };
        let _dir = super::super::private_dir(&dir).map_err(|_| storage())?;
        let target = dir.join(&account.name).with_extension("toml");
        match fs::hard_link(&source, &target) {
            Ok(()) => {
                tracing::warn!(account = %account.name, "Mesh account conflict: preserved local definition");
                return Ok(target);
            }
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                if AccountFile::load(&target).is_ok_and(|stored| stored == *account) {
                    return Ok(target);
                }
            }
            Err(_) => return Err(storage()),
        }
    }
    Err(storage())
}
