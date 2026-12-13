use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use iroh::EndpointId;
use serde::{Deserialize, Serialize};
use so_core::account::valid_pool_name;
use so_core::proto::SignInState;
use so_core::{AccountFile, Harness};

type Order = (u64, EndpointId, [u8; 32]);

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "field",
    content = "value",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub(super) enum AccountField {
    Definition(Definition),
    Harness(Harness),
    Cap(u32),
    Priority(i32),
    Enabled(bool),
    Pools(Vec<String>),
    PassEnv(Vec<String>),
    SignedIn(SignInState),
    Flag {
        pool: String,
        until: Option<DateTime<Utc>>,
    },
}

/// Complete initial values share one signature and one place in the replay order.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Definition {
    pub harness: Harness,
    pub cap: u32,
    pub priority: i32,
    pub enabled: bool,
    pub pools: Vec<String>,
    pub pass_env: Vec<String>,
    pub signed_in: SignInState,
}

impl Definition {
    fn fields(&self) -> [AccountField; 7] {
        [
            AccountField::Harness(self.harness),
            AccountField::Cap(self.cap),
            AccountField::Priority(self.priority),
            AccountField::Enabled(self.enabled),
            AccountField::Pools(self.pools.clone()),
            AccountField::PassEnv(self.pass_env.clone()),
            AccountField::SignedIn(self.signed_in),
        ]
    }
}

impl AccountField {
    pub fn key(&self) -> (&'static str, &str) {
        match self {
            Self::Definition(_) => ("definition", ""),
            Self::Harness(_) => ("harness", ""),
            Self::Cap(_) => ("cap", ""),
            Self::Priority(_) => ("priority", ""),
            Self::Enabled(_) => ("enabled", ""),
            Self::Pools(_) => ("pools", ""),
            Self::PassEnv(_) => ("pass_env", ""),
            Self::SignedIn(_) => ("signed_in", ""),
            Self::Flag { pool, .. } => ("flag", pool),
        }
    }

    pub fn valid(&self) -> bool {
        self.invalid_reason().is_none()
    }

    /// Wire-only rules. A standalone account may use its existing local formats.
    pub fn invalid_reason(&self) -> Option<&'static str> {
        match self {
            Self::Definition(definition) => definition.fields().iter().find_map(|field| {
                if matches!(field, Self::Harness(_)) {
                    None
                } else {
                    field.invalid_reason()
                }
            }),
            Self::Harness(_) => Some("harness can only be set in a complete account definition"),
            Self::Cap(cap) if *cap == 0 => Some("cap must be at least 1"),
            Self::Pools(pools) if pools.is_empty() || pools.len() > 16 => {
                Some("pools must contain 1 to 16 names")
            }
            Self::Pools(pools) if pools.iter().any(|p| !valid_pool_name(p)) => Some(
                "pools must use names of 1–128 ASCII letters, digits, dots, underscores or hyphens",
            ),
            Self::PassEnv(names) if names.len() > 32 => {
                Some("pass_env may contain at most 32 names")
            }
            Self::PassEnv(names)
                if names.iter().any(|name| {
                    name.len() > 128
                        || !so_core::child_env::valid_name(name)
                        || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
                }) =>
            {
                Some("pass_env names must use 1–128 ASCII letters, digits or underscores")
            }
            Self::Flag { pool, .. } if !valid_pool_name(pool) => {
                Some("pool must use 1–128 ASCII letters, digits, dots, underscores or hyphens")
            }
            _ => None,
        }
    }

    pub fn apply(&self, account: &mut AccountFile) {
        match self {
            Self::Harness(v) => account.harness = *v,
            Self::Cap(v) => account.cap = *v,
            Self::Priority(v) => account.priority = *v,
            Self::Enabled(v) => account.enabled = *v,
            Self::Pools(v) => account.pools.clone_from(v),
            Self::PassEnv(v) => account.pass_env.clone_from(v),
            Self::SignedIn(v) => account.mesh_signed_in = Some(*v),
            Self::Flag { .. } | Self::Definition(_) => {}
        }
    }
}

#[derive(Debug, Default, PartialEq)]
pub(super) struct AccountState {
    pub fields: BTreeMap<(&'static str, String), (Order, AccountField)>,
    removed: Option<Order>,
    definitions: BTreeMap<EndpointId, (Order, Definition)>,
    /// Every claim as `(order, endpoint, epoch)`.
    holders: Vec<(Order, EndpointId, u64)>,
}

impl AccountState {
    pub fn set(&mut self, order: Order, field: &AccountField) {
        if let AccountField::Definition(definition) = field {
            if self
                .definitions
                .get(&order.1)
                .is_none_or(|(previous, _)| *previous < order)
            {
                self.definitions
                    .insert(order.1, (order, definition.clone()));
            }
            return;
        }
        let (kind, subkey) = field.key();
        let key = (kind, subkey.to_owned());
        if self
            .fields
            .get(&key)
            .is_none_or(|(previous, _)| *previous < order)
        {
            self.fields.insert(key, (order, field.clone()));
        }
    }

    pub fn remove(&mut self, order: Order) {
        self.removed = self.removed.max(Some(order));
    }

    pub fn claim(&mut self, order: Order, endpoint: EndpointId, epoch: u64) {
        self.holders.push((order, endpoint, epoch));
    }

    /// Resolves the winning creation as a unit, then applies later live edits per field.
    pub fn resolve(&mut self) {
        self.fields
            .retain(|_, (order, _)| Some(*order) > self.removed);
        let Some((created, definition)) = self
            .creator()
            .and_then(|holder| self.definitions.get(&holder))
            .filter(|(created, _)| Some(*created) > self.removed)
        else {
            return;
        };
        let created = *created;
        let fields = definition.fields();
        self.fields.retain(|_, (order, _)| *order > created);
        for field in &fields {
            self.set(created, field);
        }
    }

    pub fn active(&self) -> bool {
        self.harness().is_some()
    }

    pub fn claimed_by(&self, author: EndpointId) -> bool {
        self.holders
            .iter()
            .any(|(order, endpoint, _)| *endpoint == author && Some(*order) > self.removed)
    }

    /// The first epoch-1 claimant in replay order. Its complete definition creates the
    /// account, however often the Holder moves later.
    fn creator(&self) -> Option<EndpointId> {
        self.holders
            .iter()
            .filter(|(order, _, epoch)| *epoch == 1 && Some(*order) > self.removed)
            .map(|(order, id, _)| (*order, *id))
            .min()
            .map(|(_, id)| id)
    }

    /// The Holder and its epoch: the highest epoch wins, and equal epochs go to the claim
    /// first in replay order. A claim with a lower epoch can never win, whenever it arrives.
    pub fn holder_claim(&self) -> Option<(EndpointId, u64)> {
        self.holders
            .iter()
            .filter(|(order, _, _)| Some(*order) > self.removed)
            .map(|(order, id, epoch)| (std::cmp::Reverse(*epoch), *order, *id))
            .min()
            .map(|(epoch, _, id)| (id, epoch.0))
    }

    /// The Machine that wrote the winning claim.
    pub fn holder_author(&self) -> Option<EndpointId> {
        self.holders
            .iter()
            .filter(|(order, _, _)| Some(*order) > self.removed)
            .map(|(order, _, epoch)| (std::cmp::Reverse(*epoch), *order))
            .min()
            .map(|(_, order)| order.1)
    }

    pub fn holder(&self) -> Option<EndpointId> {
        self.holder_claim().map(|(id, _)| id)
    }

    pub fn harness(&self) -> Option<Harness> {
        match self.fields.get(&("harness", String::new())) {
            Some((order, AccountField::Harness(harness))) if Some(*order) > self.removed => {
                Some(*harness)
            }
            _ => None,
        }
    }

    pub fn fields(&self) -> impl Iterator<Item = &AccountField> {
        self.fields
            .values()
            .filter_map(|(order, field)| (Some(*order) > self.removed).then_some(field))
    }
}
