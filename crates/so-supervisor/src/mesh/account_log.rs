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

/// The previous projection of a legacy log that lacks the signed handoff chain.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(super) struct LegacyFence {
    creation: Option<Order>,
    claim: Order,
    pub holder: EndpointId,
    pub epoch: u64,
}

#[derive(Debug, PartialEq)]
pub(super) struct Claim {
    pub order: Order,
    pub holder: EndpointId,
    pub epoch: u64,
    pub has_proof: bool,
}

#[derive(Debug, Default, PartialEq)]
pub(super) struct AccountState {
    pub legacy_fence: Option<LegacyFence>,
    pub fields: BTreeMap<(&'static str, String), (Order, AccountField)>,
    removed: Option<Order>,
    definitions: BTreeMap<EndpointId, (Order, Definition)>,
    holders: Vec<Claim>,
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

    pub fn claim(&mut self, order: Order, holder: EndpointId, epoch: u64, has_proof: bool) {
        self.holders.push(Claim {
            order,
            holder,
            epoch,
            has_proof,
        });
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
            .any(|claim| claim.holder == author && Some(claim.order) > self.removed)
    }

    /// The first epoch-1 claimant selects the definition, however often the Holder moves.
    fn creation(&self) -> Option<&Claim> {
        self.holders
            .iter()
            .filter(|claim| claim.epoch == 1 && Some(claim.order) > self.removed)
            .min_by_key(|claim| claim.order)
    }

    fn creator(&self) -> Option<EndpointId> {
        self.creation().map(|claim| claim.holder)
    }

    fn winning_claim(&self) -> Option<&Claim> {
        self.holders
            .iter()
            .filter(|claim| Some(claim.order) > self.removed)
            .min_by_key(|claim| (std::cmp::Reverse(claim.epoch), claim.order))
    }

    pub fn winning_fence(&self) -> Option<LegacyFence> {
        self.winning_claim().map(|claim| LegacyFence {
            creation: self.creation().map(|creation| creation.order),
            claim: claim.order,
            holder: claim.holder,
            epoch: claim.epoch,
        })
    }

    pub fn apply_legacy_fence(&mut self, fence: &LegacyFence) {
        let same_creation = self.creation().map(|claim| claim.order) == fence.creation;
        let verified = self.holders.iter().any(|claim| claim.order == fence.claim);
        if !same_creation || !verified {
            self.legacy_fence = Some(fence.clone());
        }
    }

    /// Only the authoritative chain can authorize launches or a handoff.
    pub fn handoff_authority(&self) -> Option<&Claim> {
        self.legacy_fence
            .is_none()
            .then(|| self.winning_claim())
            .flatten()
    }

    pub fn holder_claim(&self) -> Option<(EndpointId, u64)> {
        self.handoff_authority()
            .map(|claim| (claim.holder, claim.epoch))
    }

    pub fn holder_author(&self) -> Option<EndpointId> {
        self.winning_claim().map(|claim| claim.order.1)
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
