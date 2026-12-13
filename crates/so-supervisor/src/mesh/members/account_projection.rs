use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;

use so_accounts::{HostEnv, auth_files, manage};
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
pub(in crate::mesh) fn read_local_account(path: &Path) -> Option<AccountFile> {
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
        let mut failures = BTreeSet::new();
        let result = self.project_accounts(view, &mut failures);
        if result.is_err() && failures.is_empty() {
            failures.insert("could not regenerate account files from Mesh history".to_owned());
        }
        let failed = !failures.is_empty();
        self.account_projection_dirty
            .store(failed, Ordering::Relaxed);
        self.projection_retry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .record(failures);
    }

    /// Whether a failed projection is due for another try (a ticker asks once a second).
    pub(in crate::mesh) fn projection_retry_due(&self) -> bool {
        self.projection_retry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .due()
    }

    fn project_accounts(
        &self,
        view: &View,
        failures: &mut BTreeSet<String>,
    ) -> Result<(), RpcError> {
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
        let mut settling = BTreeSet::new();
        if let Some(local) = local {
            for (name, state) in view.accounts.iter().filter(|(_, state)| state.active()) {
                if skipped.contains_key(name)
                    && paths.account_file(name).exists()
                    && !state.claimed_by(self_id)
                {
                    continue;
                }
                let fenced = state.legacy_fence.as_ref();
                let claim = fenced
                    .map(|fence| (fence.holder, fence.epoch))
                    .or_else(|| state.holder_claim());
                let (Some(harness), Some((holder, epoch))) = (state.harness(), claim) else {
                    continue;
                };
                let old = accounts.iter().find(|account| account.name == *name);
                // Fencing (SPEC 22.5): a Machine that held the account and now sees another
                // Holder stops launching it and deletes its login. Fail closed: the account
                // file says `held_here = false` and names the home to clean before any
                // deletion starts, so a failed deletion (or a restart) cannot unlock it.
                // A failure here must not stop the other accounts: it is retried.
                let mut stale_home = old.and_then(|old| old.mesh_stale_home.clone());
                let author = state.holder_author();
                if fenced.is_some() {
                    // Keep a legacy login on disk for recovery, but lock access before
                    // regenerating its wrapper or applying any other projected settings.
                    if let Some(old) = old.filter(|old| old.held_here != Some(false)) {
                        let mut account = old.clone();
                        account.holder = Some(holder.to_string());
                        account.holder_epoch = Some(epoch);
                        account.held_here = Some(false);
                        account.mesh_moving = None;
                        account.save(&paths).map_err(|_| storage())?;
                    }
                } else if holder != self_id {
                    if let Some(old) = old.filter(|old| old.held_here == Some(true)) {
                        let mut fenced = old.clone();
                        fenced.held_here = Some(false);
                        fenced.mesh_moving = None;
                        fenced.mesh_stale_home = Some(old.home.clone());
                        if fenced.save(&paths).is_err() {
                            failures.insert(format!("{name}: could not record the fence"));
                        }
                        stale_home = Some(old.home.clone());
                    }
                    if let Some(path) = stale_home.clone() {
                        let removed = host
                            .expand(&path)
                            .and_then(|home| auth_files::remove(&home, harness));
                        if removed.is_ok() {
                            stale_home = None;
                        } else {
                            failures.insert(format!("{name}: could not delete a stale login"));
                        }
                    }
                    if super::super::account_move::drop_unclaimed_copy(
                        &paths, &host, name, harness, epoch,
                    )
                    .is_err()
                    {
                        failures
                            .insert(format!("{name}: could not delete an unclaimed login copy"));
                    }
                } else {
                    // A copy a move delivered is the login only if the Holder that sent it
                    // wrote the claim. An unrelated copy is discarded.
                    stale_home = None;
                    if super::super::account_move::finish_incoming(
                        &paths, &host, name, harness, epoch, author,
                    )
                    .is_err()
                    {
                        // Not the Holder's login yet: the account stays locked until the
                        // copy is settled, so a copy that should go is never launched.
                        failures.insert(format!("{name}: could not settle a delivered login"));
                        settling.insert(name.clone());
                    }
                }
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
                let local_settings = old.filter(|account| {
                    fenced.is_some() || (holder == self_id && account.held_here != Some(false))
                });
                let home = local_settings.map_or(default_home.as_str(), |account| &account.home);
                let binary = local_settings.map_or(harness.as_str(), |account| &account.binary);
                let mut account =
                    AccountFile::new(name, harness, home, binary).map_err(|_| storage())?;
                account.held_here =
                    Some(fenced.is_none() && holder == self_id && !settling.contains(name));
                account.holder = Some(
                    view.members
                        .get(&holder)
                        .map_or_else(|| holder.to_string(), |machine| machine.name.clone()),
                );
                account.holder_epoch = Some(epoch);
                account.mesh_stale_home = stale_home;
                // A move in progress keeps its marker while this Machine stays the Holder.
                account.mesh_moving = old
                    .filter(|old| {
                        fenced.is_none() && holder == self_id && old.held_here == Some(true)
                    })
                    .and_then(|old| old.mesh_moving);
                account.mesh_conflict = match old {
                    Some(old)
                        if fenced.is_none()
                            && holder != self_id
                            && old.held_here != Some(false) =>
                    {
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
            .map_err(|_| storage())?;
        if !failures.is_empty() {
            return Err(storage());
        }
        Ok(())
    }
}

/// Backs a failing projection off to 30 s and logs a failure only when it is new, so a
/// permanent one does not fill the log.
#[derive(Default)]
pub(in crate::mesh) struct ProjectionRetry {
    failures: BTreeSet<String>,
    attempts: u32,
    not_before: Option<std::time::Instant>,
}

impl ProjectionRetry {
    const MAX_DELAY: std::time::Duration = std::time::Duration::from_secs(30);

    fn record(&mut self, failures: BTreeSet<String>) {
        for failure in failures.difference(&self.failures) {
            tracing::warn!("{failure}; will retry");
        }
        if failures.is_empty() {
            *self = Self::default();
            return;
        }
        self.attempts = self.attempts.saturating_add(1);
        let delay = std::time::Duration::from_secs(1 << self.attempts.min(5)).min(Self::MAX_DELAY);
        self.not_before = Some(std::time::Instant::now() + delay);
        self.failures = failures;
    }

    fn due(&self) -> bool {
        self.not_before
            .is_none_or(|at| std::time::Instant::now() >= at)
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
