//! Signed Machine state. Invite promotion is the only place that vouches for a foreign history.
use std::collections::{BTreeMap, BTreeSet};

use iroh::{EndpointId, SecretKey, Signature};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use so_core::config::valid_machine_name;
use so_core::proto::RpcError;
use so_core::validate_account_name;

use super::accounts::{AccountChanges, AccountState};
use super::{Address, invalid, unavailable};

pub(super) const MAX_LOG_BYTES: usize = 512 * 1024;
const MAX_ENTRIES: usize = 512;
/// Entries other than `Left` stop being accepted here so a full log can still revoke.
const SOFT_ENTRIES: usize = MAX_ENTRIES - 64;
const SOFT_BYTES: usize = MAX_LOG_BYTES - 64 * 1024;
const MAX_ENTRY_BYTES: usize = 4096;
/// A `Left` lists the revoked author's known entries, so it may be larger.
const MAX_LEFT_BYTES: usize = 8192;
const MAX_KNOWN: usize = 120;
/// Lamport timestamps above this are rejected; appends saturate here instead of failing.
pub(super) const MAX_LAMPORT: u64 = 1 << 48;
/// One author's `Left` entries may take this many bytes of the log.
const MAX_LEFT_TOTAL_BYTES: usize = 32 * 1024;

/// Active members a Mesh holds; later `Joined` entries are rejected on every replica.
pub(super) const MAX_MEMBERS: usize = 64;
const MAX_VOUCHED_IDS: usize = 64;
const MAX_ADDRESSES: usize = 8;
type Id = [u8; 32];

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct History {
    pub root: EndpointId,
    pub entries: Vec<Signed>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct Signed {
    #[serde(flatten)]
    data: Entry,
    sig: Signature,
    /// The id is a hash of the canonical entry, which replay asks for repeatedly.
    #[serde(skip)]
    cached_id: std::sync::OnceLock<Id>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Entry {
    author: EndpointId,
    lamport: u64,
    #[serde(flatten)]
    body: Body,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", content = "body", rename_all = "snake_case")]
pub(super) enum Body {
    Joined {
        address: Address,
        name: String,
        version: String,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        legacy: bool,
    },
    /// Revokes `endpoint_id`. `known` lists the ids of that member's entries the revoker
    /// had seen; any other entry the member signed is rejected whatever its Lamport.
    Left {
        endpoint_id: EndpointId,
        #[serde(default)]
        known: Vec<String>,
    },
    MachineSet {
        endpoint_id: EndpointId,
        field: Field,
    },
    AccountSet {
        name: String,
        fields: AccountChanges,
    },
    AccountRemoved {
        name: String,
    },
    Holder {
        name: String,
        endpoint_id: EndpointId,
        epoch: u64,
    },
    Merge {
        entries: Vec<String>,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "field", content = "value", rename_all = "snake_case")]
pub(super) enum Field {
    Cap(u32),
    Priority(i32),
    Enabled(bool),
    Description(String),
    Name(String),
}

impl Field {
    pub fn name(&self) -> &'static str {
        match self {
            Self::Cap(_) => "cap",
            Self::Priority(_) => "priority",
            Self::Enabled(_) => "enabled",
            Self::Description(_) => "description",
            Self::Name(_) => "name",
        }
    }
}

#[derive(Clone)]
pub(super) struct Machine {
    pub address: Address,
    pub name: String,
    pub version: String,
}

#[derive(Default)]
pub(super) struct View {
    pub members: BTreeMap<EndpointId, Machine>,
    pub fields: BTreeMap<(EndpointId, &'static str), Field>,
    pub accounts: BTreeMap<String, AccountState>,
    pub name_clashes: Vec<(EndpointId, String)>,
    /// Rejected entries, with the reason replay gave. They stay in the log: every replica
    /// holds the union of the verified entries and derives the same view from it.
    rejected: BTreeMap<Id, &'static str>,
    /// Entries barred by a revocation snapshot: stored nowhere, since the revoked author
    /// may not sign anything the revoker had not seen.
    barred: BTreeSet<Id>,
    #[cfg(test)]
    pub passes: usize,
}

impl Signed {
    fn new(key: &SecretKey, lamport: u64, body: Body) -> Result<Self, RpcError> {
        let data = Entry {
            author: key.public(),
            lamport,
            body,
        };
        let sig = key.sign(&data.canonical()?);
        Ok(Self {
            data,
            sig,
            cached_id: std::sync::OnceLock::new(),
        })
    }

    fn id(&self) -> Result<Id, RpcError> {
        if let Some(id) = self.cached_id.get() {
            return Ok(*id);
        }
        let bytes = self.data.canonical()?;
        let mut hash = Sha256::new();
        hash.update(&bytes);
        hash.update(self.sig.to_bytes());
        let id: Id = hash.finalize().into();
        Ok(*self.cached_id.get_or_init(|| id))
    }

    #[cfg(test)]
    pub fn removes(&self, id: EndpointId) -> bool {
        matches!(self.data.body, Body::Left { endpoint_id, .. } if endpoint_id == id)
    }

    /// Signs an arbitrary entry, for tests that need forged or hostile input.
    #[cfg(test)]
    pub(super) fn signed_by(key: &SecretKey, lamport: u64, body: Body) -> Result<Self, RpcError> {
        Self::new(key, lamport, body)
    }

    /// Replaces the body after signing, which invalidates the signature.
    #[cfg(test)]
    pub(super) fn with_body(mut self, body: Body) -> Self {
        self.data.body = body;
        self.cached_id = std::sync::OnceLock::new();
        self
    }

    fn is_left(&self) -> bool {
        matches!(self.data.body, Body::Left { .. })
    }

    fn verify(&self) -> Result<(), RpcError> {
        let bytes = self.data.canonical()?;
        let limit = if self.is_left() {
            MAX_LEFT_BYTES
        } else {
            MAX_ENTRY_BYTES
        };
        if self.data.lamport == 0 || bytes.len() + 128 > limit {
            return Err(reject("entry_size"));
        }
        // Only a `Left` may sit at the very top, so it always sorts after its target's entries.
        let cap = if self.is_left() {
            MAX_LAMPORT
        } else {
            MAX_LAMPORT - 1
        };
        if self.data.lamport > cap {
            return Err(reject("lamport_bound"));
        }
        self.data
            .author
            .verify(&bytes, &self.sig)
            .map_err(|_| reject("signature"))?;
        let valid = match &self.data.body {
            Body::Joined {
                address,
                name,
                version,
                ..
            } => {
                valid_machine_name(name)
                    && address.direct_addrs.len() <= MAX_ADDRESSES
                    && address.relay_url.as_ref().is_none_or(|url| {
                        url.as_str().len() <= 256
                            && url.username().is_empty()
                            && url.password().is_none()
                    })
                    && !version.is_empty()
                    && version.len() <= 64
                    && version.bytes().all(|byte| {
                        byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-' | b'+')
                    })
            }
            Body::MachineSet {
                field: Field::Name(name),
                ..
            } => valid_machine_name(name),
            Body::MachineSet {
                field: Field::Description(description),
                ..
            } => description.len() <= 1024,
            Body::AccountSet { name, fields } => {
                validate_account_name(name).is_ok() && fields.valid()
            }
            Body::AccountRemoved { name } => validate_account_name(name).is_ok(),
            Body::Holder {
                name,
                endpoint_id,
                epoch,
            } => {
                // US-04 only establishes the first lease. Reassignment needs a fenced handoff.
                validate_account_name(name).is_ok()
                    && *endpoint_id == self.data.author
                    && *epoch == 1
            }
            Body::Left { known, .. } => {
                known.len() <= MAX_KNOWN && known.iter().all(|id| decode_id(id).is_some())
            }
            Body::Merge { entries } => {
                !entries.is_empty()
                    && entries.len() <= MAX_VOUCHED_IDS
                    && entries.iter().all(|id| decode_id(id).is_some())
            }
            _ => true,
        };
        if !valid {
            return Err(reject("entry_body"));
        }
        Ok(())
    }
}

impl Body {
    fn vouched_kind(&self) -> bool {
        matches!(
            self,
            Self::Joined { .. }
                | Self::MachineSet { .. }
                | Self::AccountSet { .. }
                | Self::AccountRemoved { .. }
                | Self::Holder { .. }
        )
    }
}

impl Entry {
    fn canonical(&self) -> Result<Vec<u8>, RpcError> {
        serde_json::to_value(self)
            .and_then(|mut value| {
                value.sort_all_objects();
                serde_json::to_vec(&value)
            })
            .map_err(|_| invalid("mesh_log_invalid"))
    }
}

fn decode_id(id: &str) -> Option<Id> {
    data_encoding::BASE32_NOPAD
        .decode(id.as_bytes())
        .ok()?
        .try_into()
        .ok()
}

fn reject(reason: &'static str) -> RpcError {
    tracing::warn!(reason, "Mesh log entry rejected");
    invalid("mesh_log_invalid")
}

impl History {
    pub fn migrated(&self, author: EndpointId, peer: EndpointId) -> bool {
        self.entries.iter().any(|entry| {
            entry.data.author == author
                && matches!(&entry.data.body, Body::Joined { address, legacy: true, .. }
                if address.endpoint_id == peer)
        })
    }

    pub fn new(root: EndpointId) -> Self {
        Self {
            root,
            entries: Vec::new(),
        }
    }

    fn next_lamport(&self, left: bool) -> u64 {
        let top = if left { MAX_LAMPORT } else { MAX_LAMPORT - 1 };
        self.entries
            .iter()
            .map(|entry| entry.data.lamport)
            .max()
            .unwrap_or(0)
            .saturating_add(1)
            .min(top)
    }

    pub fn append(&mut self, key: &SecretKey, body: Body) -> Result<(), RpcError> {
        let view = self.replay()?;
        let left = matches!(body, Body::Left { .. });
        let body = match body {
            Body::Left { endpoint_id, .. } => {
                if !view.members.contains_key(&endpoint_id) {
                    return Err(invalid("mesh_log_invalid"));
                }
                Body::Left {
                    endpoint_id,
                    known: self.known_by(endpoint_id, &view)?,
                }
            }
            body => {
                if self.soft_full()? {
                    return Err(unavailable("mesh_log_full"));
                }
                match &body {
                    Body::Joined { address, .. }
                        if view.members.len() >= MAX_MEMBERS
                            && !view.members.contains_key(&address.endpoint_id) =>
                    {
                        return Err(invalid("mesh_full"));
                    }
                    Body::MachineSet { endpoint_id, field } => {
                        // At the Lamport cap a newer own entry could not outrank the older one.
                        let next = self.next_lamport(false);
                        let author = key.public();
                        if self.entries.iter().any(|entry| {
                            entry.data.author == author
                                && entry.data.lamport >= next
                                && matches!(&entry.data.body, Body::MachineSet { endpoint_id: target, field: other }
                                    if target == endpoint_id && other.name() == field.name())
                        }) {
                            return Err(unavailable("mesh_log_full"));
                        }
                    }
                    _ => {}
                }
                body
            }
        };
        let entry = Signed::new(key, self.next_lamport(left), body)?;
        if !left
            && self.entries.iter().any(|old| {
                old.data.lamport >= entry.data.lamport
                    && matches!(
                        entry.data.body,
                        Body::AccountSet { .. } | Body::AccountRemoved { .. } | Body::Holder { .. }
                    )
            })
        {
            return Err(unavailable("mesh_log_full"));
        }
        let id = entry.id()?;
        let mut staged = self.clone();
        let (_, view) = staged.merge_view(vec![entry])?;
        if view.rejected.contains_key(&id) || !staged.ids()?.contains(&id) {
            return Err(invalid("mesh_log_invalid"));
        }
        *self = staged;
        Ok(())
    }

    /// Freezes derived `-2` suffixes as signed names. Replay would derive them anyway, but
    /// only relative to the current join order: without a signed name, a later `Left` of
    /// the earlier holder would silently rename a running Machine back to the plain name.
    pub fn record_name_clashes(&mut self, key: &SecretKey) -> Result<(), RpcError> {
        for (endpoint_id, name) in self.replay()?.name_clashes {
            self.append(
                key,
                Body::MachineSet {
                    endpoint_id,
                    field: Field::Name(name),
                },
            )?;
        }
        Ok(())
    }

    /// Ids of `author`'s accepted entries, structural kinds first, for a revocation.
    fn known_by(&self, author: EndpointId, view: &View) -> Result<Vec<String>, RpcError> {
        let rejected = &view.rejected;
        let mut mine = Vec::new();
        for entry in &self.entries {
            let id = entry.id()?;
            if entry.data.author == author && !rejected.contains_key(&id) {
                let priority = match entry.data.body {
                    Body::Joined { .. } | Body::Merge { .. } | Body::Left { .. } => 0,
                    Body::Holder { .. } => 1,
                    _ => 2,
                };
                mine.push((priority, std::cmp::Reverse(entry.data.lamport), id));
            }
        }
        mine.sort_unstable();
        mine.truncate(MAX_KNOWN);
        let mut ids = mine.into_iter().map(|(_, _, id)| id).collect::<Vec<_>>();
        ids.sort_unstable();
        Ok(ids
            .iter()
            .map(|id| data_encoding::BASE32_NOPAD.encode(id))
            .collect())
    }

    fn soft_full(&self) -> Result<bool, RpcError> {
        Ok(self.entries.len() >= SOFT_ENTRIES || self.encoded_len()? >= SOFT_BYTES)
    }

    fn encoded_len(&self) -> Result<usize, RpcError> {
        Ok(serde_json::to_vec(self)
            .map_err(|_| invalid("mesh_log_invalid"))?
            .len())
    }

    /// Establishing a Mesh merge vouches for the other Mesh's membership: its `Joined`
    /// entries and the `MachineSet` entries of its current members. Members are equal
    /// administrators, so this adds no authority (ADR-0022). Its `Left` entries are not
    /// imported: a vouched `Left` could revoke the member that vouched for it, so members
    /// the other Mesh had removed are left out instead.
    pub fn vouch(&mut self, key: &SecretKey, foreign: History) -> Result<(), RpcError> {
        for entry in &foreign.entries {
            entry.verify()?;
        }
        let view = foreign.replay()?;
        let already_present = self.ids()?;
        let mut missing = BTreeMap::new();
        for entry in foreign.entries {
            let id = entry.id()?;
            let current = match &entry.data.body {
                Body::Joined { address, .. } => view.members.contains_key(&address.endpoint_id),
                Body::MachineSet { endpoint_id, .. } => view.members.contains_key(endpoint_id),
                body => body.vouched_kind(),
            };
            if current && !view.rejected.contains_key(&id) && !already_present.contains(&id) {
                missing.insert(id, entry);
            }
        }
        let missing = missing.into_iter().collect::<Vec<_>>();
        let merges = missing.len().div_ceil(MAX_VOUCHED_IDS);
        if self.entries.len() + missing.len() + merges > SOFT_ENTRIES {
            return Err(unavailable("mesh_log_full"));
        }
        let mut lamport = self
            .next_lamport(false)
            .max(
                missing
                    .iter()
                    .map(|(_, entry)| entry.data.lamport)
                    .max()
                    .unwrap_or(0)
                    .saturating_add(1),
            )
            .min(MAX_LAMPORT - 1);
        // Work on a copy so a failed merge leaves this history untouched.
        let mut staged = self.clone();
        for chunk in missing.chunks(MAX_VOUCHED_IDS) {
            let entries = chunk
                .iter()
                .map(|(id, _)| data_encoding::BASE32_NOPAD.encode(id))
                .collect();
            staged
                .entries
                .push(Signed::new(key, lamport, Body::Merge { entries })?);
            lamport = lamport.saturating_add(1).min(MAX_LAMPORT - 1);
        }
        staged.merge(missing.into_iter().map(|(_, entry)| entry).collect())?;
        *self = staged;
        Ok(())
    }

    fn ids(&self) -> Result<BTreeSet<Id>, RpcError> {
        self.entries.iter().map(Signed::id).collect()
    }

    pub fn entry_ids(&self) -> Result<Vec<String>, RpcError> {
        Ok(self
            .ids()?
            .into_iter()
            .map(|id| data_encoding::BASE32_NOPAD.encode(&id))
            .collect())
    }

    pub fn missing_from(&self, present: &[String]) -> Result<Vec<Signed>, RpcError> {
        if present.len() > MAX_ENTRIES {
            return Err(reject("batch_size"));
        }
        let present: BTreeSet<_> = present
            .iter()
            .map(|id| decode_id(id).ok_or_else(|| reject("entry_id")))
            .collect::<Result<_, _>>()?;
        let mut missing = Vec::new();
        for entry in &self.entries {
            if !present.contains(&entry.id()?) {
                missing.push(entry.clone());
            }
        }
        Ok(missing)
    }

    pub fn digest(&self) -> Result<(usize, String), RpcError> {
        let mut hash = Sha256::new();
        for id in self.ids()? {
            hash.update(id);
        }
        Ok((
            self.entries.len(),
            data_encoding::BASE32_NOPAD.encode(&hash.finalize()),
        ))
    }

    /// Who may have entries stored: the root, a Machine with a `Joined` entry signed by an
    /// already reached author or vouched for by a `Merge` of one, and the entries such a
    /// `Merge` vouches for, whether or not replay accepts them. Linear in the entries and
    /// the ids they list: each entry is looked at once its author is reached.
    fn reachable(entries: &[Signed], root: EndpointId) -> Result<Reach, RpcError> {
        let mut joined: BTreeMap<Id, EndpointId> = BTreeMap::new();
        let mut by_author: BTreeMap<EndpointId, Vec<&Signed>> = BTreeMap::new();
        for entry in entries {
            if let Body::Joined { address, .. } = &entry.data.body {
                joined.insert(entry.id()?, address.endpoint_id);
            }
            by_author.entry(entry.data.author).or_default().push(entry);
        }
        let mut reach = Reach {
            authors: BTreeSet::new(),
            vouched: BTreeSet::new(),
        };
        let mut queue = vec![root];
        while let Some(author) = queue.pop() {
            if !reach.authors.insert(author) {
                continue;
            }
            for entry in by_author.get(&author).into_iter().flatten() {
                match &entry.data.body {
                    Body::Joined { address, .. } => queue.push(address.endpoint_id),
                    Body::Merge { entries } => {
                        for id in entries.iter().filter_map(|id| decode_id(id)) {
                            reach.vouched.insert(id);
                            queue.extend(joined.get(&id).copied());
                        }
                    }
                    _ => {}
                }
            }
        }
        Ok(reach)
    }

    pub fn merge(&mut self, incoming: Vec<Signed>) -> Result<bool, RpcError> {
        self.merge_view(incoming).map(|(changed, _)| changed)
    }

    /// Stores the union of the verified entries and replays it once. An entry that replay
    /// rejects is kept (and logged once), so that every replica holds the same set and the
    /// accepted state follows from it, with two exceptions that are dropped from storage:
    /// entries by Machines that no stored author introduced, and entries barred by a
    /// revocation snapshot (a removed member's later entries). Both are decided over the
    /// whole candidate set until nothing more drops, so a barred `Joined` takes the
    /// Machines it alone introduced with it. Below the soft limits the stored set is the
    /// union of what was received; over them, which entries fit may depend on arrival order.
    fn merge_view(&mut self, incoming: Vec<Signed>) -> Result<(bool, View), RpcError> {
        if incoming.len() > MAX_ENTRIES {
            return Err(reject("batch_size"));
        }
        let before = self.ids()?;
        let mut known = before.clone();
        let mut fresh = Vec::new();
        for entry in incoming {
            if known.insert(entry.id()?) {
                entry.verify()?;
                fresh.push(entry);
            }
        }
        let mut candidate = History {
            root: self.root,
            entries: self.entries.iter().cloned().chain(fresh).collect(),
        };
        loop {
            let reach = Self::reachable(&candidate.entries, self.root)?;
            let mut changed = false;
            let mut kept = Vec::with_capacity(candidate.entries.len());
            for entry in std::mem::take(&mut candidate.entries) {
                let ok = reach.authors.contains(&entry.data.author)
                    || entry.id().is_ok_and(|id| reach.vouched.contains(&id));
                if !ok {
                    changed = true;
                    if !before.contains(&entry.id()?) {
                        tracing::warn!(reason = "non_member_author", "Mesh log entry rejected");
                    }
                    continue;
                }
                kept.push(entry);
            }
            candidate.entries = kept;
            let view = candidate.replay_set()?;
            if !view.barred.is_empty() {
                changed = true;
                let mut kept = Vec::with_capacity(candidate.entries.len());
                for entry in std::mem::take(&mut candidate.entries) {
                    let id = entry.id()?;
                    if view.barred.contains(&id) {
                        if !before.contains(&id) {
                            tracing::warn!(reason = "revoked", "Mesh log entry rejected");
                        }
                    } else {
                        kept.push(entry);
                    }
                }
                candidate.entries = kept;
            }
            if !changed {
                break;
            }
        }
        // What was stored stays; new entries fit the budget, revocations first so that
        // only they may use the headroom the other entries leave.
        let mut merged = History::new(self.root);
        let mut fresh = Vec::new();
        for entry in candidate.entries {
            if before.contains(&entry.id()?) {
                merged.entries.push(entry);
            } else {
                fresh.push(entry);
            }
        }
        fresh.sort_by_key(|entry| !entry.is_left());
        let mut bytes = merged.encoded_len()?;
        for entry in fresh {
            let size = serde_json::to_vec(&entry).map_or(usize::MAX, |bytes| bytes.len() + 1);
            let (max_entries, max_bytes) = if entry.is_left() {
                (MAX_ENTRIES, MAX_LOG_BYTES)
            } else {
                (SOFT_ENTRIES, SOFT_BYTES)
            };
            if merged.entries.len() >= max_entries || bytes.saturating_add(size) > max_bytes {
                tracing::warn!("Mesh log is full; entry dropped");
                continue;
            }
            bytes = bytes.saturating_add(size);
            merged.entries.push(entry);
        }
        merged.compact()?;
        let view = merged.replay()?;
        for entry in &merged.entries {
            let id = entry.id()?;
            if !before.contains(&id)
                && let Some(reason) = view.rejected.get(&id)
            {
                tracing::warn!(reason, "Mesh log entry rejected");
            }
        }
        let changed = merged.ids()? != before;
        *self = merged;
        Ok((changed, view))
    }

    /// Drops a `MachineSet` that the same author superseded for the same machine and field,
    /// whether or not replay accepts either. Every replica applies this to the stored set,
    /// so the survivor never depends on arrival order and honest churn cannot fill the log.
    fn compact(&mut self) -> Result<(), RpcError> {
        let mut newest: BTreeMap<(EndpointId, EndpointId, &'static str), (u64, Id)> =
            BTreeMap::new();
        for entry in &self.entries {
            if let Body::MachineSet { endpoint_id, field } = &entry.data.body {
                let key = (entry.data.author, *endpoint_id, field.name());
                let rank = (entry.data.lamport, entry.id()?);
                let slot = newest.entry(key).or_insert(rank);
                *slot = (*slot).max(rank);
            }
        }
        let mut keep = Vec::with_capacity(self.entries.len());
        for entry in std::mem::take(&mut self.entries) {
            let superseded = match &entry.data.body {
                Body::MachineSet { endpoint_id, field } => {
                    let rank = (entry.data.lamport, entry.id()?);
                    newest
                        .get(&(entry.data.author, *endpoint_id, field.name()))
                        .is_some_and(|newest| *newest != rank)
                }
                _ => false,
            };
            if !superseded {
                keep.push(entry);
            }
        }
        self.entries = keep;
        Ok(())
    }

    pub fn checked(self, endpoint_id: EndpointId) -> Result<Self, RpcError> {
        self.check_budget()?;
        for entry in &self.entries {
            entry.verify()?;
        }
        let view = self.replay()?;
        if self.ids()?.len() != self.entries.len()
            || !view.rejected.is_empty()
            || !view.members.contains_key(&endpoint_id)
        {
            return Err(reject("invite_history"));
        }
        Ok(self)
    }

    pub fn shareable(&self, view: &View) -> Result<Self, RpcError> {
        let mut history = Self::new(self.root);
        for entry in &self.entries {
            if !view.rejected.contains_key(&entry.id()?) {
                history.entries.push(entry.clone());
            }
        }
        Ok(history)
    }

    fn check_budget(&self) -> Result<(), RpcError> {
        if self.entries.len() > MAX_ENTRIES
            || serde_json::to_vec(self)
                .map_err(|_| invalid("mesh_log_invalid"))?
                .len()
                > MAX_LOG_BYTES
        {
            return Err(reject("log_size"));
        }
        Ok(())
    }

    /// Replays the log. The result is a pure function of the set of entries and never
    /// fails on hostile content. Within a run rejection is monotone: an entry rejected in
    /// a pass stays rejected, so the passes stop after at most one per entry plus one. A
    /// `Left` that bars others and is then barred itself is banned and the run restarts.
    pub fn replay(&self) -> Result<View, RpcError> {
        self.check_budget()?;
        self.replay_set()
    }

    /// Files on disk are projections. Verify every signed entry before using local storage
    /// to authorize a launch, including after a supervisor restart.
    pub fn verified_view(&self) -> Result<View, RpcError> {
        self.check_budget()?;
        for entry in &self.entries {
            entry.verify()?;
        }
        self.replay_set()
    }

    /// `replay` without the size check, for a candidate set that is trimmed afterwards.
    fn replay_set(&self) -> Result<View, RpcError> {
        let mut stamps: BTreeMap<Id, (u64, EndpointId, bool)> = BTreeMap::new();
        let mut ids = Vec::with_capacity(self.entries.len());
        for entry in &self.entries {
            let id = entry.id()?;
            stamps.insert(id, (entry.data.lamport, entry.data.author, entry.is_left()));
            ids.push(id);
        }
        let mut items = Vec::with_capacity(self.entries.len());
        for (entry, id) in self.entries.iter().zip(ids) {
            let (listed, size) = match &entry.data.body {
                Body::Left { known, .. } => (
                    known
                        .iter()
                        .filter_map(|id| decode_id(id))
                        .collect::<Vec<_>>(),
                    entry.data.canonical()?.len(),
                ),
                Body::Merge { entries } => {
                    (entries.iter().filter_map(|id| decode_id(id)).collect(), 0)
                }
                _ => (Vec::new(), 0),
            };
            // A `Left` takes effect after every entry of its target that it lists, and
            // after any other entry at the same Lamport, whatever the Lamport values. One
            // that lists another `Left` was signed after seeing it and sorts after it.
            let mut effective = entry.data.lamport;
            let mut rank = u8::from(entry.is_left());
            if let Body::Left { endpoint_id, .. } = &entry.data.body {
                for known in &listed {
                    if let Some((lamport, by, other_left)) = stamps.get(known)
                        && by == endpoint_id
                    {
                        effective = effective.max(*lamport);
                        rank = rank.max(1 + u8::from(*other_left));
                    }
                }
            }
            let own_exit = matches!(&entry.data.body, Body::Left { endpoint_id, .. }
                if *endpoint_id == entry.data.author);
            items.push(Item {
                key: (effective, rank, entry.data.author, id),
                own_exit,
                lamport: entry.data.lamport,
                body: &entry.data.body,
                size,
                listed,
            });
        }
        items.sort_unstable_by_key(|item| item.key);
        let index_of: BTreeMap<Id, usize> = items
            .iter()
            .enumerate()
            .map(|(index, item)| (item.key.3, index))
            .collect();
        let mut by_author: BTreeMap<EndpointId, Vec<usize>> = BTreeMap::new();
        for (index, item) in items.iter().enumerate() {
            by_author.entry(item.key.2).or_default().push(index);
        }
        // The passes below only add to what they exclude, so a `Left` that barred others
        // in one pass and is barred itself in the last (by the snapshot of a `Left` accepted
        // there) is banned, and the passes start over without it. Its victims, which it
        // barred and which are rejected only because of that, count again after the
        // restart. A `Left` rejected for another reason, such as a puppet whose
        // introduction got barred, is not banned here: a raw replay keeps what it barred,
        // and `merge_view` prunes the introduction and then the puppet. Each restart bans
        // at least one more `Left`, so there are at most as many restarts as there are
        // `Left` entries (bounded by the per-author byte caps, typically one or two), each
        // of at most one pass per entry plus one.
        let mut banned: BTreeSet<Id> = BTreeSet::new();
        #[cfg(test)]
        let mut passes = 0;
        loop {
            let mut excluded: BTreeSet<Id> = banned.clone();
            let mut reasons: BTreeMap<Id, &'static str> =
                banned.iter().map(|id| (*id, "revoked")).collect();
            let mut ever_accepted: BTreeSet<Id> = BTreeSet::new();
            let (active, fields, accepted, barred) = loop {
                #[cfg(test)]
                {
                    passes += 1;
                }
                let mut run = Run::new(self.root, &items, &index_of, &excluded);
                run.replay();
                // A `Left` bars every entry its target signed that it does not list.
                let mut revoked: BTreeMap<EndpointId, BTreeSet<Id>> = BTreeMap::new();
                let mut accepted: BTreeSet<Id> = BTreeSet::new();
                for &index in &run.lefts {
                    accepted.insert(items[index].key.3);
                    if let Body::Left { endpoint_id, .. } = items[index].body {
                        revoked
                            .entry(*endpoint_id)
                            .or_default()
                            .extend(items[index].listed.iter().copied());
                    }
                }
                let mut barred: BTreeSet<Id> = BTreeSet::new();
                for (author, known) in &revoked {
                    for &index in by_author.get(author).into_iter().flatten() {
                        let item = &items[index];
                        if !item.own_exit && !known.contains(&item.key.3) {
                            barred.insert(item.key.3);
                            run.rejected.entry(item.key.3).or_insert("revoked");
                        }
                    }
                }
                ever_accepted.extend(accepted.iter().copied());
                let Run {
                    active,
                    fields,
                    rejected,
                    ..
                } = run;
                let before = excluded.len();
                for (id, reason) in rejected {
                    if excluded.insert(id) {
                        reasons.insert(id, reason);
                    }
                }
                if excluded.len() == before {
                    break (active, fields, accepted, barred);
                }
            };
            let culprits: Vec<Id> = ever_accepted
                .iter()
                .filter(|id| !accepted.contains(*id) && barred.contains(*id))
                .copied()
                .collect();
            if culprits.is_empty() {
                let mut accounts = BTreeMap::<String, AccountState>::new();
                for item in &items {
                    let (_, _, author, id) = item.key;
                    if reasons.contains_key(&id) {
                        continue;
                    }
                    match item.body {
                        Body::AccountSet { name, fields } => {
                            accounts
                                .entry(name.clone())
                                .or_default()
                                .set(author, fields);
                        }
                        Body::AccountRemoved { name } => {
                            accounts.entry(name.clone()).or_default().remove();
                        }
                        Body::Holder {
                            name, endpoint_id, ..
                        } => {
                            accounts
                                .entry(name.clone())
                                .or_default()
                                .claim(*endpoint_id);
                        }
                        _ => {}
                    }
                }
                return Ok(Self::finish(
                    active,
                    fields,
                    accounts,
                    reasons,
                    barred,
                    #[cfg(test)]
                    passes,
                ));
            }
            banned.extend(culprits);
        }
    }

    fn finish(
        active: BTreeMap<EndpointId, ((u64, EndpointId, Id), Machine)>,
        fields: BTreeMap<(EndpointId, &'static str), Field>,
        accounts: BTreeMap<String, AccountState>,
        rejected: BTreeMap<Id, &'static str>,
        barred: BTreeSet<Id>,
        #[cfg(test)] passes: usize,
    ) -> View {
        let mut names = BTreeSet::new();
        let mut ordered_members = active.into_iter().collect::<Vec<_>>();
        ordered_members.sort_unstable_by_key(|(_, (order, _))| *order);
        let mut name_clashes = Vec::new();
        let members = ordered_members
            .into_iter()
            .map(|(id, (_, mut machine))| {
                if let Some(Field::Name(name)) = fields.get(&(id, "name")) {
                    machine.name.clone_from(name);
                }
                if !names.insert(machine.name.clone()) {
                    for suffix in 2.. {
                        let suffix = format!("-{suffix}");
                        let candidate = format!(
                            "{}{suffix}",
                            &machine.name[..machine.name.len().min(32 - suffix.len())]
                        );
                        if names.insert(candidate.clone()) {
                            name_clashes.push((id, candidate.clone()));
                            machine.name = candidate;
                            break;
                        }
                    }
                }
                (id, machine)
            })
            .collect();
        View {
            members,
            fields,
            accounts,
            name_clashes,
            rejected,
            barred,
            #[cfg(test)]
            passes,
        }
    }
}

/// Who may have entries stored.
struct Reach {
    authors: BTreeSet<EndpointId>,
    vouched: BTreeSet<Id>,
}

/// An entry prepared for replay.
struct Item<'a> {
    /// Effective Lamport, then non-`Left`, `Left`, `Left` that saw another `Left`, then
    /// author and id.
    key: (u64, u8, EndpointId, Id),
    lamport: u64,
    body: &'a Body,
    /// Encoded size of a `Left`, for the per-author budget.
    size: usize,
    /// A `Left` that its own author signs for itself, which a revocation never bars.
    own_exit: bool,
    /// Decoded `known` ids of a `Left` or vouched ids of a `Merge`.
    listed: Vec<Id>,
}

/// One pass over the entries in total order, skipping the ones already rejected.
struct Run<'a> {
    root: EndpointId,
    items: &'a [Item<'a>],
    index_of: &'a BTreeMap<Id, usize>,
    excluded: &'a BTreeSet<Id>,
    active: BTreeMap<EndpointId, ((u64, EndpointId, Id), Machine)>,
    fields: BTreeMap<(EndpointId, &'static str), Field>,
    rejected: BTreeMap<Id, &'static str>,
    /// Accepted `Left` entries, as indexes into `items`.
    lefts: Vec<usize>,
    removed: BTreeSet<EndpointId>,
    left_pairs: BTreeSet<(EndpointId, EndpointId)>,
    left_bytes: BTreeMap<EndpointId, usize>,
    /// Entries by non-members that a later `Merge` of a member may still vouch for.
    pending: BTreeSet<usize>,
    vouched: BTreeSet<Id>,
}

impl<'a> Run<'a> {
    fn new(
        root: EndpointId,
        items: &'a [Item<'a>],
        index_of: &'a BTreeMap<Id, usize>,
        excluded: &'a BTreeSet<Id>,
    ) -> Self {
        Self {
            root,
            items,
            index_of,
            excluded,
            active: BTreeMap::new(),
            fields: BTreeMap::new(),
            rejected: BTreeMap::new(),
            lefts: Vec::new(),
            removed: BTreeSet::new(),
            left_pairs: BTreeSet::new(),
            left_bytes: BTreeMap::new(),
            pending: BTreeSet::new(),
            vouched: BTreeSet::new(),
        }
    }

    fn replay(&mut self) {
        let mut rooted = false;
        for index in 0..self.items.len() {
            let item = &self.items[index];
            let (_, _, author, id) = item.key;
            if self.excluded.contains(&id) {
                continue;
            }
            let cap = if matches!(item.body, Body::Left { .. }) {
                MAX_LAMPORT
            } else {
                MAX_LAMPORT - 1
            };
            let genesis = !rooted
                && author == self.root
                && item.lamport == 1
                && matches!(item.body, Body::Joined { address, .. } if address.endpoint_id == author);
            let member = genesis || self.active.contains_key(&author);
            if item.lamport > cap {
                self.rejected.insert(id, "lamport");
            } else if !member && !self.vouched.contains(&id) {
                if item.body.vouched_kind() {
                    self.pending.insert(index);
                } else {
                    self.rejected.insert(id, "non_member_author");
                }
            } else {
                match self.apply(index) {
                    Ok(()) => rooted |= genesis,
                    Err(reason) => {
                        self.rejected.insert(id, reason);
                    }
                }
            }
        }
        for index in std::mem::take(&mut self.pending) {
            self.rejected
                .insert(self.items[index].key.3, "non_member_author");
        }
    }

    /// Applies an accepted entry, or says why it is rejected.
    fn apply(&mut self, index: usize) -> Result<(), &'static str> {
        let item = &self.items[index];
        let (_, _, author, id) = item.key;
        match item.body {
            Body::Joined {
                address,
                name,
                version,
                ..
            } => {
                if !self.active.contains_key(&address.endpoint_id)
                    && self.active.len() >= MAX_MEMBERS
                {
                    return Err("member_cap");
                }
                self.active.entry(address.endpoint_id).or_insert((
                    (item.lamport, author, id),
                    Machine {
                        address: address.clone(),
                        name: name.clone(),
                        version: version.clone(),
                    },
                ));
            }
            Body::Left { endpoint_id, .. } => {
                // Only a member, or one already revoked (so a second revoker's list still
                // counts), can be targeted: once per author, within a budget.
                let spent = self.left_bytes.entry(author).or_default();
                if !(self.active.contains_key(endpoint_id) || self.removed.contains(endpoint_id))
                    || self.left_pairs.contains(&(author, *endpoint_id))
                    || *spent + item.size > MAX_LEFT_TOTAL_BYTES
                {
                    return Err("left_target_or_budget");
                }
                *spent += item.size;
                self.left_pairs.insert((author, *endpoint_id));
                self.active.remove(endpoint_id);
                self.removed.insert(*endpoint_id);
                self.fields.retain(|(id, _), _| id != endpoint_id);
                self.lefts.push(index);
            }
            Body::MachineSet { endpoint_id, field } => {
                if self.active.contains_key(endpoint_id) {
                    self.fields
                        .insert((*endpoint_id, field.name()), field.clone());
                }
            }
            // Accounts replay after membership and revocation have established the accepted set.
            Body::AccountSet { .. } | Body::AccountRemoved { .. } | Body::Holder { .. } => {}
            Body::Merge { .. } => {
                // Only a member's `Merge` vouches, and only for what has not been applied.
                self.vouched.extend(item.listed.iter().copied());
                let listed: BTreeSet<usize> = item
                    .listed
                    .iter()
                    .filter_map(|id| self.index_of.get(id).copied())
                    .filter(|index| self.pending.remove(index))
                    .collect();
                for vouched in listed {
                    if let Err(reason) = self.apply(vouched) {
                        self.rejected.insert(self.items[vouched].key.3, reason);
                    }
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "mesh_log_tests.rs"]
mod tests;
