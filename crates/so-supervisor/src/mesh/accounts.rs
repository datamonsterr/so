//! Account definitions and initial leases in the signed Mesh history.

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Utc};
use iroh::EndpointId;
use serde::{Deserialize, Serialize};
use so_core::proto::{RpcError, SignInState};
use so_core::{AccountFile, Config, Harness, Paths};
use so_store::{FlagRow, Store};

use super::identity;
use super::mesh_log::{History, View};
use super::unavailable;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(crate) struct AccountChanges {
    /// The initial definition is supplied by the Machine that claims epoch 1.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) definition: Option<Definition>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cap: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub priority: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pools: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub flags: BTreeMap<String, Option<Cooldown>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signed_in: Option<SignInState>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Definition {
    harness: Harness,
    home: String,
    binary: String,
    pass_env: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Cooldown {
    pub until: DateTime<Utc>,
    pub reason: String,
}

impl AccountChanges {
    pub(crate) fn initial(account: &AccountFile, store: &Store) -> Result<Self, RpcError> {
        let mut flags = BTreeMap::new();
        for pool in &account.pools {
            if let Some(flag) = store
                .get_flag(&account.name, pool)
                .map_err(|_| unavailable("could not load account cooldowns"))?
            {
                flags.insert(
                    pool.clone(),
                    Some(Cooldown {
                        until: flag.until,
                        reason: flag.reason,
                    }),
                );
            }
        }
        Ok(Self {
            definition: Some(Definition {
                harness: account.harness,
                home: account.home.clone(),
                binary: account.binary.clone(),
                pass_env: account.pass_env.clone(),
            }),
            cap: Some(account.cap),
            priority: Some(account.priority),
            enabled: Some(account.enabled),
            pools: Some(account.pools.clone()),
            flags,
            signed_in: None,
        })
    }

    pub(super) fn valid(&self) -> bool {
        self.cap != Some(0)
            && self.pools.as_ref().is_none_or(|pools| {
                !pools.is_empty() && pools.iter().all(|pool| !pool.trim().is_empty())
            })
            && self.definition.as_ref().is_none_or(|def| {
                !def.home.contains('\0')
                    && !def.binary.contains('\0')
                    && def
                        .pass_env
                        .iter()
                        .all(|name| so_core::child_env::valid_name(name))
            })
    }
}

#[derive(Default)]
pub(super) struct AccountState {
    definitions: BTreeMap<EndpointId, Definition>,
    // Independent epoch-1 claims after a partition or a Mesh merge conflict.
    claimants: BTreeSet<EndpointId>,
    pub present: bool,
    cap: Option<u32>,
    priority: Option<i32>,
    enabled: Option<bool>,
    pools: Option<Vec<String>>,
    flags: BTreeMap<String, Option<Cooldown>>,
    sign_in: Option<(EndpointId, SignInState)>,
}

impl AccountState {
    pub fn set(&mut self, author: EndpointId, fields: &AccountChanges) {
        self.present = true;
        if let Some(definition) = &fields.definition {
            self.definitions.insert(author, definition.clone());
        }
        self.cap = fields.cap.or(self.cap);
        self.priority = fields.priority.or(self.priority);
        self.enabled = fields.enabled.or(self.enabled);
        if let Some(pools) = &fields.pools {
            self.pools = Some(pools.clone());
        }
        self.flags.extend(fields.flags.clone());
        if let Some(signed_in) = fields.signed_in
            && self.holder() == Some(author)
        {
            self.sign_in = Some((author, signed_in));
        }
    }

    pub fn claim(&mut self, id: EndpointId) {
        self.claimants.insert(id);
    }

    pub fn claimants(&self) -> impl Iterator<Item = EndpointId> + '_ {
        self.claimants.iter().copied()
    }

    pub fn remove(&mut self) {
        self.present = false;
        self.flags.values_mut().for_each(|flag| *flag = None);
        self.sign_in = None;
    }

    pub fn holder(&self) -> Option<EndpointId> {
        (self.claimants.len() == 1)
            .then(|| self.claimants.first().copied())
            .flatten()
    }

    pub fn signed_in(&self) -> Option<SignInState> {
        let (author, state) = self.sign_in?;
        (self.present && self.holder() == Some(author)).then_some(state)
    }

    pub fn defined_by(&self, id: EndpointId) -> bool {
        self.definitions.contains_key(&id)
    }

    fn definition(&self) -> Option<(&EndpointId, &Definition)> {
        self.holder()
            .and_then(|id| self.definitions.get_key_value(&id))
            .or_else(|| self.definitions.first_key_value())
    }

    pub fn project(&self, view: &View, local: EndpointId, name: &str) -> Option<AccountFile> {
        if !self.present {
            return None;
        }
        let (author, def) = self.definition()?;
        let holder = self.holder();
        let local_home = *author == local && holder == Some(local);
        let home = format!("~/.{name}");
        let mut file = AccountFile::new(
            name,
            def.harness,
            if local_home { &def.home } else { &home },
            if local_home {
                &def.binary
            } else {
                def.harness.as_str()
            },
        )
        .ok()?;
        file.cap = self.cap.unwrap_or(file.cap);
        file.priority = self.priority.unwrap_or(file.priority);
        file.enabled = self.enabled.unwrap_or(file.enabled);
        if let Some(pools) = &self.pools {
            file.pools.clone_from(pools);
        }
        file.pass_env.clone_from(&def.pass_env);
        file.holder = holder
            .and_then(|id| view.members.get(&id))
            .map(|member| member.name.clone());
        // A conflicted or revoked projection still needs a marker to fence it on detach.
        file.holder_epoch = Some(u64::from(!self.claimants.is_empty()));
        file.mesh_signed_in = self.signed_in();
        Some(file)
    }

    pub fn write_flags(&self, store: &Store, name: &str) -> so_store::Result<()> {
        for (pool, flag) in &self.flags {
            match flag {
                Some(flag) if self.present => store.set_flag(&FlagRow {
                    account: name.to_owned(),
                    pool: pool.to_owned(),
                    until: flag.until,
                    reason: flag.reason.clone(),
                })?,
                _ => {
                    store.clear_flag(name, pool)?;
                }
            }
        }
        Ok(())
    }
}

pub(crate) fn mesh_managed(paths: &Paths) -> Result<bool, RpcError> {
    Config::load(paths)
        .map(|config| config.mesh.enabled)
        .map_err(|_| unavailable("could not verify account holder: invalid Mesh configuration"))
}

fn state_from_disk(store: &Store) -> Result<Option<View>, RpcError> {
    let unverifiable = || unavailable("could not verify account holder: Mesh history unavailable");
    store
        .mesh_history()
        .map_err(|_| unverifiable())?
        .map(|raw| {
            serde_json::from_str::<History>(&raw)
                .map_err(|_| unverifiable())?
                .verified_view()
                .map_err(|_| unverifiable())
        })
        .transpose()
}

pub(crate) fn authorize_launch(
    paths: &Paths,
    store: Option<&Store>,
    account: &AccountFile,
) -> Result<(), RpcError> {
    let unverifiable = || unavailable("could not verify account holder");
    let managed =
        mesh_managed(paths)? || account.holder_epoch.is_some() || account.holder.is_some();
    let mesh_dir = paths.config_dir.join("mesh");
    // An unmeshed install has no key or lease projection. A detached install can still
    // have a durable claim even if the projected TOML was edited or lost.
    if !managed && !mesh_dir.try_exists().map_err(|_| unverifiable())? {
        return Ok(());
    }
    let opened;
    let store = match store {
        Some(store) => store,
        None => {
            opened = Store::open(paths.state_db()).map_err(|_| unverifiable())?;
            &opened
        }
    };
    let view = state_from_disk(store)?;
    if !managed
        && view
            .as_ref()
            .is_none_or(|view| !view.accounts.contains_key(&account.name))
        && !store
            .mesh_other_account_claim(&account.name, None)
            .map_err(|_| unverifiable())?
    {
        return Ok(());
    }
    let view = view.ok_or_else(unverifiable)?;
    let local = identity::read_key(&paths.config_dir)
        .map_err(|_| unverifiable())?
        .public();
    let this_machine = view.members.get(&local).ok_or_else(unverifiable)?;
    let state = view
        .accounts
        .get(&account.name)
        .filter(|state| state.present)
        .ok_or_else(unverifiable)?;
    let holder = state.holder().ok_or_else(unverifiable)?;
    let holder_name = &view.members.get(&holder).ok_or_else(unverifiable)?.name;
    if holder != local {
        return Err(unavailable(&format!(
            "account {} is held by {holder_name}; run: so account move {} {}",
            account.name, account.name, this_machine.name
        )));
    }
    if !state.defined_by(local)
        || store
            .mesh_other_account_claim(&account.name, Some(&local.to_string()))
            .map_err(|_| unverifiable())?
        || state.project(&view, local, &account.name).as_ref() != Some(account)
    {
        return Err(unverifiable());
    }
    Ok(())
}
