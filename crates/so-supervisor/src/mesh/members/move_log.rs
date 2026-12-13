//! Log and account-file steps of moving an account's Holder (SPEC 22.5). Every step runs
//! on the blocking worker under the membership lock, so it cannot interleave with a
//! projection of the same account.

use std::collections::BTreeMap;
use std::sync::Arc;

use iroh::EndpointId;
use so_core::proto::{NOT_FOUND, RpcError};
use so_core::{AccountFile, Harness};

use super::super::mesh_log::Body;
use super::account_projection::{read_local_account, storage};
use super::{Members, MembershipChanges};
use crate::services::config_write_lock;

/// The Holder state of one account as the log shows it now.
pub(in crate::mesh) struct AccountSnapshot {
    pub holder: EndpointId,
    pub epoch: u64,
    pub harness: Harness,
    pub names: BTreeMap<EndpointId, String>,
}

fn not_found() -> RpcError {
    RpcError::new(NOT_FOUND, "account not found")
}

impl Members {
    fn snapshot(
        &self,
        changes: &MembershipChanges,
        name: &str,
    ) -> Result<AccountSnapshot, RpcError> {
        let history = changes.history.as_ref().ok_or_else(not_found)?;
        let view = history.replay()?;
        if !view.members.contains_key(&self.key.public()) {
            return Err(super::super::member_required());
        }
        let state = view.accounts.get(name).ok_or_else(not_found)?;
        if state.legacy_fence.is_some() {
            return Err(super::super::account_move::fencing_required());
        }
        let (Some(harness), Some((holder, epoch))) = (state.harness(), state.holder_claim()) else {
            return Err(not_found());
        };
        Ok(AccountSnapshot {
            holder,
            epoch,
            harness,
            names: view
                .members
                .iter()
                .map(|(id, machine)| (*id, machine.name.clone()))
                .collect(),
        })
    }

    pub(in crate::mesh) async fn account_snapshot(
        self: &Arc<Self>,
        name: String,
    ) -> Result<AccountSnapshot, RpcError> {
        self.update(move |members, changes| members.snapshot(changes, &name))
            .await
    }

    /// Locks the account on this Machine against launches and logins, then runs `idle`.
    /// A failed check leaves the account unlocked. Returns the account as stored.
    pub(in crate::mesh) async fn begin_move(
        self: &Arc<Self>,
        name: String,
        idle: impl FnOnce() -> Result<(), RpcError> + Send + 'static,
    ) -> Result<AccountFile, RpcError> {
        self.update(move |members, _| {
            let _lock = config_write_lock();
            let paths = members.account_paths()?;
            let mut account =
                read_local_account(&paths.account_file(&name)).ok_or_else(not_found)?;
            if account.held_here != Some(true) {
                return Err(super::super::account_move::not_holder());
            }
            if account.mesh_moving == Some(true) {
                return Err(super::super::account_move::move_in_progress());
            }
            account.mesh_moving = Some(true);
            account.save(&paths).map_err(|_| storage())?;
            // Locked first, checked second: a launch that slipped in before the lock has
            // recorded its run or session by now, and any later one is refused.
            if let Err(error) = idle() {
                account.mesh_moving = None;
                if account.save(&paths).is_err() {
                    // Still locked: refusing launches is the safe side. A restart unlocks
                    // it.
                    tracing::warn!(account = %name, "could not unlock an account after a refused move");
                }
                return Err(error);
            }
            Ok(account)
        })
        .await
    }

    /// Runs `work`, which installs a delivered login, unless a stale login of the same
    /// account is still waiting to be deleted: the deletion could otherwise remove the
    /// new copy. Runs under the membership lock, like the projection.
    pub(in crate::mesh) async fn deliver(
        self: &Arc<Self>,
        name: String,
        work: impl FnOnce() -> Result<(), RpcError> + Send + 'static,
    ) -> Result<(), RpcError> {
        self.update(move |members, _| {
            let _lock = config_write_lock();
            let paths = members.account_paths()?;
            if read_local_account(&paths.account_file(&name))
                .is_some_and(|account| account.mesh_stale_home.is_some())
            {
                return Err(super::super::account_move::fence_pending());
            }
            work()
        })
        .await
    }

    /// Unlocks the account after a move that did not complete.
    pub(in crate::mesh) async fn end_move(self: &Arc<Self>, name: String) {
        let result = self
            .update(move |members, _| {
                let _lock = config_write_lock();
                let paths = members.account_paths()?;
                if let Some(mut account) = read_local_account(&paths.account_file(&name))
                    && account.mesh_moving.is_some()
                {
                    account.mesh_moving = None;
                    account.save(&paths).map_err(|_| storage())?;
                }
                Ok(())
            })
            .await;
        if result.is_err() {
            tracing::warn!("could not unlock an account after a failed move");
        }
    }

    /// Appends the claim that hands the account to `to`, if this Machine still holds it at
    /// `epoch` and `idle` still passes, and installs it: this Machine's projection then
    /// deletes its own copy of the login. Returns the new epoch.
    pub(in crate::mesh) async fn append_claim(
        self: &Arc<Self>,
        name: String,
        epoch: u64,
        to: EndpointId,
        idle: impl FnOnce() -> Result<(), RpcError> + Send + 'static,
    ) -> Result<u64, RpcError> {
        self.update(move |members, changes| {
            let _lock = config_write_lock();
            let snapshot = members.snapshot(changes, &name)?;
            if snapshot.holder != members.key.public() {
                return Err(super::super::account_move::not_holder());
            }
            if snapshot.epoch != epoch {
                return Err(super::super::account_move::stale_epoch());
            }
            if !snapshot.names.contains_key(&to) {
                return Err(super::super::account_move::machine_not_found());
            }
            idle()?;
            let mut history = changes.history.clone().ok_or_else(not_found)?;
            let epoch = snapshot.epoch + 1;
            history.append(
                &members.key,
                Body::Holder {
                    account: name,
                    endpoint_id: to,
                    epoch,
                    proof: None,
                },
            )?;
            members.install(changes, history)?;
            Ok(epoch)
        })
        .await
    }
}
