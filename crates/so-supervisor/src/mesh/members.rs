use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
#[cfg(test)]
use std::sync::atomic::AtomicI64;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use iroh::endpoint::{Connection, WeakConnectionHandle};
use iroh::{EndpointId, SecretKey};
use serde::{Deserialize, Serialize};
use so_core::config::valid_machine_name;
use so_core::proto::RpcError;
use tokio::sync::{Notify, watch};

use super::invite::{Invites, SecretCode, already_member, used};
use super::mesh_log::{Body, History, Signed, View};
use super::status::{RateLimit, Status};
use super::{Address, member_required, private_dir, unavailable};

mod account_mutation;
mod account_projection;
mod move_log;
pub(in crate::mesh) use account_projection::read_local_account;
mod projection;
mod status_store;

const FIRST_RETRY: Duration = Duration::from_secs(1);
const MAX_RETRY: Duration = Duration::from_secs(30);

/// Code of the error for a Peer hello that meets a live channel.
const CHANNEL_OPEN: i64 = -32040;

fn channel_open() -> RpcError {
    RpcError::new(CHANNEL_OPEN, "Peer channel is already open")
}

pub(super) fn is_channel_open(err: &RpcError) -> bool {
    err.code == CHANNEL_OPEN
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct Member {
    pub name: String,
    pub address: Address,
    pub version: String,
    /// The inviter owns reconnects after the joiner's initial dial.
    pub dial: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accepted_invite: Option<String>,
}

#[derive(Debug)]
struct Entry {
    incoming: bool,
    member: Member,
    pending: bool,
    connection: Option<WeakConnectionHandle>,
    dialing: bool,
    next_dial: Instant,
    retry: Duration,
}

impl Entry {
    fn new(member: Member, pending: bool) -> Self {
        Self {
            incoming: false,
            member,
            pending,
            connection: None,
            dialing: false,
            next_dial: Instant::now(),
            retry: FIRST_RETRY,
        }
    }
}

#[derive(Debug)]
struct MembershipChanges {
    invites: Invites,
    pairing: bool,
    history: Option<History>,
    sign_in_observations: BTreeMap<String, so_core::proto::SignInState>,
}

#[cfg(test)]
#[derive(Debug)]
pub(super) struct BlockingGate {
    entered: tokio::sync::watch::Sender<bool>,
    state: Mutex<bool>,
    proceed: std::sync::Condvar,
}

#[cfg(test)]
impl BlockingGate {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            entered: tokio::sync::watch::channel(false).0,
            state: Mutex::new(false),
            proceed: std::sync::Condvar::new(),
        })
    }

    pub fn pause(&self) {
        self.entered.send_replace(true);
        let mut ready = self.state.lock().unwrap_or_else(|e| e.into_inner());
        while !*ready {
            ready = self.proceed.wait(ready).unwrap_or_else(|e| e.into_inner());
        }
    }

    pub async fn wait_entered(&self) {
        let mut rx = self.entered.subscribe();
        tokio::time::timeout(so_testkit::WAIT_TIMEOUT, rx.wait_for(|entered| *entered))
            .await
            .expect("timed out waiting for BlockingGate entry")
            .expect("BlockingGate channel closed");
    }

    pub fn release(&self) {
        let mut ready = self.state.lock().unwrap_or_else(|e| e.into_inner());
        *ready = true;
        self.proceed.notify_all();
    }
}

pub(super) struct Members {
    dir: PathBuf,
    key: SecretKey,
    store: so_store::Store,
    entries: Mutex<BTreeMap<EndpointId, Entry>>,
    /// Serializes durable admission, promotion and revocation on blocking workers.
    changes: Mutex<MembershipChanges>,
    pairing: AtomicBool,
    account_projection_dirty: AtomicBool,
    projection_retry: Mutex<account_projection::ProjectionRetry>,
    has_held_accounts: AtomicBool,
    account_skips: Mutex<BTreeMap<String, String>>,
    changed: Notify,
    name: Mutex<Option<String>>,
    pub revision: watch::Sender<u64>,
    statuses: Mutex<BTreeMap<EndpointId, (Status, i64)>>,
    status_limit: RateLimit,
    #[cfg(any(test, feature = "test-support"))]
    clock_file: Option<PathBuf>,
    #[cfg(test)]
    test_time: AtomicI64,
    #[cfg(test)]
    pub remove_gate: Mutex<Option<Arc<BlockingGate>>>,
}

impl Members {
    pub fn load(
        config_dir: &Path,
        clock_file: Option<PathBuf>,
        seal_key: [u8; 32],
        key: SecretKey,
        store: so_store::Store,
    ) -> io::Result<Self> {
        #[cfg(not(any(test, feature = "test-support")))]
        let _ = clock_file;
        let dir = config_dir.join("machines");
        private_dir(&dir)?;
        let invites = Invites::load(config_dir.join("mesh/invites.toml"), seal_key)?;
        if let Some((digest, endpoint)) = store.staged_mesh_history().map_err(io::Error::other)? {
            let committed = endpoint
                .parse()
                .ok()
                .is_some_and(|endpoint| invites.used_by(&digest, endpoint));
            store
                .finish_mesh_promotion(committed)
                .map_err(io::Error::other)?;
        }
        let (history, upgraded) = match store.mesh_history().map_err(io::Error::other)? {
            Some(data) => {
                let (history, upgraded) = History::decode_stored(&data)
                    .map_err(|error| io::Error::other(error.message))?;
                (Some(history), upgraded)
            }
            None => (None, false),
        };
        let mut entries = BTreeMap::new();
        for file in fs::read_dir(&dir)? {
            let path = file?.path();
            if path.extension().and_then(|s| s.to_str()) != Some("toml") {
                continue;
            }
            if history.is_some() {
                // Projections are never a source of membership after migration.
                continue;
            }
            let parse_error =
                |_| io::Error::new(io::ErrorKind::InvalidData, "invalid Machine file");
            let data: toml::Table =
                toml::from_str(&super::identity::read_regular_file(&path)?).map_err(parse_error)?;
            // A prepared row from the previous pairing protocol is not membership.
            if data.contains_key("pending_join") {
                continue;
            }
            let member: Member = data.try_into().map_err(parse_error)?;
            if !valid_machine_name(&member.name)
                || path.file_stem().and_then(|s| s.to_str()) != Some(&member.name)
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "invalid Machine membership",
                ));
            }
            if member
                .accepted_invite
                .as_ref()
                .is_some_and(|digest| !invites.used_by(digest, member.address.endpoint_id))
            {
                // The supervisor stopped before the corresponding Invite commit.
                continue;
            }
            if entries
                .insert(member.address.endpoint_id, Entry::new(member, false))
                .is_some()
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "duplicate Machine key",
                ));
            }
        }
        for (_, member) in invites.pending() {
            entries
                .entry(member.address.endpoint_id)
                .or_insert_with(|| Entry::new(member.clone(), true));
        }
        let members = Self {
            dir,
            key,
            store,
            entries: Mutex::new(entries),
            changes: Mutex::new(MembershipChanges {
                invites,
                pairing: true,
                history,
                sign_in_observations: BTreeMap::new(),
            }),
            pairing: AtomicBool::new(true),
            account_projection_dirty: AtomicBool::new(false),
            projection_retry: Mutex::default(),
            has_held_accounts: AtomicBool::new(false),
            account_skips: Mutex::new(so_core::account::mesh_account_skips(
                &so_core::Paths::from_dir(config_dir.to_owned()),
            )),
            changed: Notify::new(),
            name: Mutex::new(None),
            revision: watch::channel(0).0,
            statuses: Mutex::new(BTreeMap::new()),
            status_limit: RateLimit::default(),
            #[cfg(any(test, feature = "test-support"))]
            clock_file,
            #[cfg(test)]
            test_time: AtomicI64::new(0),
            #[cfg(test)]
            remove_gate: Mutex::default(),
        };
        let paths = so_core::Paths::from_dir(config_dir.to_owned());
        {
            let mut changes = members.changes();
            if let Some(mut history) = changes.history.clone() {
                // Upgrade histories written before account tombstones reclaimed their entries.
                let before = history.entries.len();
                history
                    .compact()
                    .map_err(|error| io::Error::other(error.message))?;
                let compacted = before != history.entries.len();
                let view = history
                    .replay()
                    .map_err(|error| io::Error::other(error.message))?;
                let local = members.key.public();
                let is_member = view.members.contains_key(&local);
                super::account_move::recover(&paths, |account| {
                    is_member
                        && account.holder_epoch.is_some_and(|epoch| {
                            view.accounts
                                .get(&account.name)
                                .and_then(|state| state.holder_claim())
                                == Some((local, epoch))
                        })
                });
                let adopted = is_member && members.adopt_accounts(&mut history, &view);
                if upgraded || compacted || adopted {
                    members
                        .install(&mut changes, history)
                        .map_err(|error| io::Error::other(error.message))?;
                } else {
                    members.refresh_projection(&view);
                    members.refresh_accounts(&view);
                    members.apply_view(view);
                }
            } else {
                super::account_move::recover(&paths, |_| false);
            }
        }
        for (id, status, received_at) in members.store.mesh_statuses().map_err(io::Error::other)? {
            if let (Ok(id), Ok(status)) = (id.parse(), serde_json::from_str(&status))
                && members.is_member(id)
            {
                members.statuses().insert(id, (status, received_at));
            }
        }
        members
            .expire_pending_blocking(&mut members.changes())
            .map_err(|err| io::Error::other(err.message))?;
        Ok(members)
    }

    pub fn now(&self) -> i64 {
        #[cfg(test)]
        {
            let now = self.test_time.load(Ordering::Relaxed);
            if now != 0 {
                return now;
            }
        }
        #[cfg(any(test, feature = "test-support"))]
        if let Some(now) = self
            .clock_file
            .as_ref()
            .and_then(|file| fs::read_to_string(file).ok())
            .and_then(|time| time.trim().parse().ok())
        {
            return now;
        }
        chrono::Utc::now().timestamp()
    }

    #[cfg(test)]
    pub fn set_test_time(&self, now: i64) {
        self.test_time.store(now, Ordering::Relaxed);
    }

    fn entries(&self) -> MutexGuard<'_, BTreeMap<EndpointId, Entry>> {
        self.entries.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn changes(&self) -> MutexGuard<'_, MembershipChanges> {
        self.changes.lock().unwrap_or_else(|e| e.into_inner())
    }

    async fn update<T: Send + 'static>(
        self: &Arc<Self>,
        work: impl FnOnce(&Members, &mut MembershipChanges) -> Result<T, RpcError> + Send + 'static,
    ) -> Result<T, RpcError> {
        let members = Arc::clone(self);
        // Tests capture logs per thread, so the blocking worker inherits the caller's.
        #[cfg(test)]
        let dispatch = tracing::dispatcher::get_default(Clone::clone);
        tokio::task::spawn_blocking(move || {
            #[cfg(test)]
            let _log = tracing::dispatcher::set_default(&dispatch);
            work(&members, &mut members.changes())
        })
        .await
        .map_err(|_| unavailable("Mesh storage operation failed"))?
    }

    pub async fn issue_with_code(
        self: &Arc<Self>,
        digest: String,
        ttl: i64,
    ) -> Result<(i64, String), RpcError> {
        self.update(move |members, changes| {
            if !changes.pairing {
                return Err(member_required());
            }
            let now = members.now();
            let expires = now.saturating_add(ttl);
            let code = changes.invites.issue_with_code(digest, expires, now)?;
            Ok((expires, code))
        })
        .await
    }

    pub async fn advertised_digits(self: &Arc<Self>) -> BTreeSet<u8> {
        self.update(|members, changes| Ok(changes.invites.advertised_digits(members.now())))
            .await
            .unwrap_or_default()
    }

    pub async fn owns_code(self: &Arc<Self>, code: &str) -> bool {
        let code = code.to_owned();
        self.update(move |members, changes| Ok(changes.invites.owns_code(&code, members.now())))
            .await
            .unwrap_or(false)
    }

    pub async fn begin_code_attempt(
        self: &Arc<Self>,
        digit: u8,
        joiner_id: EndpointId,
    ) -> Result<(String, SecretCode), RpcError> {
        self.update(move |members, changes| {
            if !changes.pairing {
                return Err(member_required());
            }
            members.expire_pending_blocking(changes)?;
            let result = changes
                .invites
                .begin_code_attempt(digit, joiner_id, members.now());
            if result.is_err() {
                members.prune_pending(&changes.invites);
            }
            result
        })
        .await
    }

    pub async fn finish_code_attempt(
        self: &Arc<Self>,
        digest: &str,
        matched: bool,
    ) -> Result<(), RpcError> {
        let digest = digest.to_owned();
        self.update(move |members, changes| {
            let result = changes.invites.finish_code_attempt(&digest, matched);
            if !matched {
                members.prune_pending(&changes.invites);
            }
            result
        })
        .await
    }

    pub async fn claim(
        self: &Arc<Self>,
        digest: String,
        id: EndpointId,
        member: Option<Member>,
        _local_name: String,
    ) -> Result<(), RpcError> {
        self.update(move |members, changes| {
            if !changes.pairing {
                return Err(member_required());
            }
            changes.invites.check_claim(&digest, id, members.now())?;
            // Incompatible identities may receive the inviter's version but cannot reserve a key.
            let Some(mut member) = member else {
                return Ok(());
            };
            members.expire_pending_blocking(changes)?;
            members.check_slot(&member, Some(&digest))?;
            member.accepted_invite = Some(digest.clone());
            changes.invites.claim(&digest, member.clone())?;
            members.entries().insert(id, Entry::new(member, true));
            members.changed.notify_waiters();
            Ok(())
        })
        .await
    }

    pub async fn add_member(
        self: &Arc<Self>,
        member: Member,
        _local_name: String,
    ) -> Result<(), RpcError> {
        self.update(move |members, changes| {
            if !changes.pairing {
                return Err(member_required());
            }
            members.expire_pending_blocking(changes)?;
            members.check_slot(&member, None)?;
            // Reserve admission locally before asking the inviter to promote us.
            // Check the projection destination without replacing a coincident name.
            members.check_projection_slot(&member.name)?;
            members
                .entries()
                .insert(member.address.endpoint_id, Entry::new(member, false));
            Ok(())
        })
        .await
    }

    fn check_slot(&self, member: &Member, invite: Option<&str>) -> Result<(), RpcError> {
        let id = member.address.endpoint_id;
        let entries = self.entries();
        if let Some(entry) = entries.get(&id) {
            let same_pending = entry.pending
                && invite.is_some()
                && entry.member.accepted_invite.as_deref() == invite;
            let interrupted_join = !entry.pending
                && invite.is_none()
                && entry.member.accepted_invite.is_none()
                && !entry.member.dial
                && live_connection(entry).is_none();
            if !same_pending && !interrupted_join {
                return Err(if !entry.pending && invite.is_some() {
                    already_member()
                } else {
                    used()
                });
            }
            if interrupted_join && entry.member.name != member.name {
                return Err(used());
            }
        }
        Ok(())
    }

    pub async fn accept_hello(
        self: &Arc<Self>,
        conn: Connection,
        name: String,
        version: String,
        local: Member,
        remote: Option<History>,
        joining: bool,
    ) -> Result<Option<History>, RpcError> {
        self.update(move |members, changes| {
            let id = conn.remote_id();
            let pending = members
                .entries()
                .get(&id)
                .ok_or_else(member_required)?
                .pending;
            if !pending {
                members.set_connection(&conn, &version, true)?;
                return if joining {
                    members.shareable(changes)
                } else {
                    Ok(None)
                };
            }
            let mut member = members
                .entries()
                .get(&id)
                .ok_or_else(member_required)?
                .member
                .clone();
            if !changes.pairing || member.name != name {
                return Err(member_required());
            }
            let digest = member.accepted_invite.take().ok_or_else(member_required)?;
            changes.invites.check_claim(&digest, id, members.now())?;
            member.version = version;
            let mut history = members.local_history(changes, local)?;
            if let Some(remote) = remote {
                let remote = remote.checked(id)?;
                history.vouch(&members.key, remote)?;
            }
            if !history.replay()?.members.contains_key(&id) {
                history.append(&members.key, member.into_joined(false))?;
            }
            history.record_name_clashes(&members.key)?;
            let view = history.replay()?;
            members
                .check_projection_slot(&view.members.get(&id).ok_or_else(member_required)?.name)?;
            let encoded = members.encode_history(&history)?;
            members
                .store
                .write_mesh_history(&encoded, Some((&digest, &id.to_string())))
                .map_err(|_| unavailable("mesh_log_storage_failure"))?;
            if let Err(err) = changes.invites.confirm(&digest) {
                let _ = members.store.finish_mesh_promotion(false);
                return Err(err);
            }
            // The staged row is recoverable once the Invite is marked used.
            if members.store.finish_mesh_promotion(true).is_err() {
                tracing::warn!("could not finalize Mesh promotion journal");
            }
            members.refresh_projection(&view);
            members.refresh_accounts(&view);
            members.apply_view(view);
            changes.history = Some(history);
            members.set_connection(&conn, "", true)?;
            members.shareable(changes)
        })
        .await
    }

    fn local_history(
        &self,
        changes: &MembershipChanges,
        local: Member,
    ) -> Result<History, RpcError> {
        if let Some(history) = &changes.history
            && history.replay()?.members.contains_key(&self.key.public())
        {
            return Ok(history.clone());
        }
        let mut history = History::new(self.key.public());
        history.append(&self.key, local.into_joined(false))?;
        for (member, _) in self.list() {
            history.append(&self.key, member.into_joined(true))?;
        }
        let view = history.replay()?;
        self.adopt_accounts(&mut history, &view);
        Ok(history)
    }

    pub(super) async fn set_machine(
        self: &Arc<Self>,
        name: String,
        field: super::mesh_log::Field,
    ) -> Result<(), RpcError> {
        self.update(move |members, changes| {
            let mut history = changes.history.clone().ok_or_else(member_required)?;
            let view = history.replay()?;
            if !view.members.contains_key(&members.key.public()) {
                return Err(member_required());
            }
            let endpoint_id = view
                .members
                .iter()
                .find_map(|(id, m)| (m.name == name).then_some(*id))
                .ok_or_else(super::account_move::machine_not_found)?;
            history.append(&members.key, Body::MachineSet { endpoint_id, field })?;
            members.install(changes, history)
        })
        .await
    }

    pub async fn bootstrap(self: &Arc<Self>, local: Member) -> Result<(), RpcError> {
        self.update(move |members, changes| {
            if changes.history.is_none() && !members.list().is_empty() {
                let history = members.local_history(changes, local)?;
                members.install(changes, history)?;
            }
            Ok(())
        })
        .await
    }

    fn shareable(&self, changes: &MembershipChanges) -> Result<Option<History>, RpcError> {
        let Some(history) = &changes.history else {
            return Ok(None);
        };
        let view = history.replay()?;
        view.members
            .contains_key(&self.key.public())
            .then(|| history.shareable(&view))
            .transpose()
    }

    /// The whole stored log, rejected entries included, for syncing with a member: replicas
    /// converge by union, and each derives the accepted state from the same set.
    pub async fn full_history(self: &Arc<Self>) -> Result<Option<History>, RpcError> {
        self.update(|members, changes| {
            Ok(changes.history.clone().filter(|history| {
                history
                    .replay()
                    .is_ok_and(|view| view.members.contains_key(&members.key.public()))
            }))
        })
        .await
    }

    pub async fn history(self: &Arc<Self>) -> Result<Option<History>, RpcError> {
        self.update(|members, changes| members.shareable(changes))
            .await
    }

    pub async fn complete_join(
        self: &Arc<Self>,
        id: EndpointId,
        history: History,
    ) -> Result<(), RpcError> {
        self.update(move |members, changes| {
            let mut history = history.checked(id)?;
            history.compact()?;
            if !history
                .replay()?
                .members
                .contains_key(&members.key.public())
            {
                return Err(member_required());
            }
            if let Some(original) = &changes.history
                && original
                    .replay()?
                    .members
                    .contains_key(&members.key.public())
            {
                // Keep the original root for other Machines of this Mesh. Vouch for
                // the inviter's history so those Machines can verify it independently.
                let mut merged = original.clone();
                if original.root == history.root {
                    merged.merge(history.entries)?;
                } else {
                    merged.vouch(&members.key, history)?;
                }
                merged.record_name_clashes(&members.key)?;
                history = merged;
            }
            let view = history.replay()?;
            members.adopt_accounts(&mut history, &view);
            members.install(changes, history)
        })
        .await
    }

    pub async fn sync_legacy(
        self: &Arc<Self>,
        id: EndpointId,
        remote: History,
    ) -> Result<(), RpcError> {
        self.update(move |members, changes| {
            let local = members.key.public();
            let Some(mut history) = changes.history.clone() else {
                return Err(member_required());
            };
            if !members.is_member(id)
                || remote.root != id
                || !history.migrated(local, id)
                || !remote.migrated(id, local)
            {
                return Err(member_required());
            }
            let remote = remote.checked(id)?;
            if remote.missing_from(&history.entry_ids()?)?.is_empty() {
                return Ok(());
            }
            history.vouch(&members.key, remote)?;
            members.install(changes, history)
        })
        .await
    }

    pub async fn sync(
        self: &Arc<Self>,
        id: EndpointId,
        entries: Vec<Signed>,
    ) -> Result<(), RpcError> {
        self.update(move |members, changes| {
            if !members.is_member(id) {
                return Err(member_required());
            }
            let Some(mut history) = changes.history.clone() else {
                return Err(member_required());
            };
            if history.merge(entries)? {
                members.install(changes, history)?;
            }
            Ok(())
        })
        .await
    }

    pub async fn leave(self: &Arc<Self>, id: EndpointId) -> Result<Option<History>, RpcError> {
        self.update(move |members, changes| {
            let Some(mut history) = changes.history.clone() else {
                return Ok(None);
            };
            if !history.replay()?.members.contains_key(&id) {
                return Ok(None);
            }
            history.append(
                &members.key,
                Body::Left {
                    endpoint_id: id,
                    known: Vec::new(),
                },
            )?;
            let snapshot = history.shareable(&history.replay()?)?;
            members.install(changes, history)?;
            Ok(Some(snapshot))
        })
        .await
    }

    fn encode_history(&self, history: &History) -> Result<String, RpcError> {
        history.encode_stored()
    }

    fn install(&self, changes: &mut MembershipChanges, history: History) -> Result<(), RpcError> {
        let view = history.replay()?;
        let encoded = self.encode_history(&history)?;
        self.store
            .write_mesh_history(&encoded, None)
            .map_err(|_| unavailable("mesh_log_storage_failure"))?;
        self.refresh_projection(&view);
        self.refresh_accounts(&view);
        self.apply_view(view);
        changes.history = Some(history);
        Ok(())
    }

    fn apply_view(&self, mut view: View) {
        let local = self.key.public();
        let local_machine = view.members.remove(&local);
        let active = local_machine.is_some();
        if let Some(machine) = local_machine {
            *self.name.lock().unwrap_or_else(|err| err.into_inner()) = Some(machine.name);
        }
        let mut entries = self.entries();
        entries.retain(|id, entry| entry.pending || (active && view.members.contains_key(id)));
        if active {
            for (id, machine) in view.members {
                let entry = entries.entry(id).or_insert_with(|| {
                    Entry::new(
                        Member {
                            name: machine.name.clone(),
                            address: machine.address.clone(),
                            version: machine.version.clone(),
                            dial: true,
                            accepted_invite: None,
                        },
                        false,
                    )
                });
                entry.pending = false;
                entry.member.name = machine.name;
                // Preserve authenticated addresses and versions learned over a live channel.
                if live_connection(entry).is_none() {
                    entry.member.address = machine.address;
                    entry.member.version = machine.version;
                }
                entry.member.dial = true;
            }
        }
        let mut removed_statuses = Vec::new();
        self.statuses().retain(|id, _| {
            let retain = entries.get(id).is_some_and(|entry| !entry.pending);
            if !retain {
                removed_statuses.push(*id);
            }
            retain
        });
        self.status_limit.retain(|id| entries.contains_key(id));
        drop(entries);
        for id in removed_statuses {
            let _ = self.store.remove_mesh_status(&id.to_string());
        }
        self.changed.notify_waiters();
        self.revision
            .send_modify(|revision| *revision = revision.wrapping_add(1));
    }

    pub fn local_name(&self) -> Option<String> {
        self.name
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .clone()
    }

    pub async fn stop_pairing(self: &Arc<Self>) -> Result<(), RpcError> {
        self.update(|members, changes| {
            changes.invites.clear_pending(None, None)?;
            changes.pairing = false;
            members.pairing.store(false, Ordering::Release);
            members.entries().retain(|_, entry| !entry.pending);
            members.changed.notify_waiters();
            Ok(())
        })
        .await
    }

    pub fn is_pairing(&self) -> bool {
        self.pairing.load(Ordering::Acquire)
    }

    pub fn is_pending(&self, id: EndpointId) -> bool {
        self.entries().get(&id).is_some_and(|entry| entry.pending)
    }

    pub fn has_pending(&self) -> bool {
        self.entries().values().any(|entry| entry.pending)
    }

    #[cfg(test)]
    pub async fn wait_pending(&self, id: EndpointId) {
        tokio::time::timeout(so_testkit::WAIT_TIMEOUT, async {
            loop {
                let changed = self.changed.notified();
                if self.is_pending(id) {
                    return;
                }
                changed.await;
            }
        })
        .await
        .expect("timed out waiting for pending invite claim");
    }

    pub async fn expire_pending(self: &Arc<Self>) -> Result<(), RpcError> {
        if !self.entries().values().any(|entry| entry.pending) {
            return Ok(());
        }
        self.update(Self::expire_pending_blocking).await
    }

    fn expire_pending_blocking(&self, changes: &mut MembershipChanges) -> Result<(), RpcError> {
        changes.invites.clear_pending(None, Some(self.now()))?;
        self.prune_pending(&changes.invites);
        Ok(())
    }

    fn prune_pending(&self, invites: &Invites) {
        self.entries().retain(|_, entry| {
            !entry.pending || invites.has_pending(entry.member.accepted_invite.as_deref())
        });
    }

    pub fn allows_hello(&self, id: EndpointId) -> bool {
        self.entries().contains_key(&id)
    }

    pub fn is_member(&self, id: EndpointId) -> bool {
        self.entries().get(&id).is_some_and(|entry| !entry.pending)
    }

    pub fn list(&self) -> Vec<(Member, Option<Connection>)> {
        self.entries()
            .values()
            .filter(|entry| !entry.pending)
            .map(|entry| (entry.member.clone(), live_connection(entry)))
            .collect()
    }

    pub fn member_named(&self, name: &str) -> Option<Member> {
        self.entries()
            .values()
            .filter(|entry| entry.member.name == name)
            .min_by_key(|entry| entry.pending)
            .map(|entry| entry.member.clone())
    }

    #[cfg(test)]
    pub fn connection(&self, id: EndpointId) -> Option<Connection> {
        live_connection(self.entries().get(&id)?)
    }

    pub async fn wait_connection(&self, id: EndpointId) -> Result<Connection, RpcError> {
        loop {
            let changed = self.changed.notified();
            {
                let entries = self.entries();
                let entry = entries
                    .get(&id)
                    .filter(|entry| !entry.pending)
                    .ok_or_else(member_required)?;
                if let Some(conn) = live_connection(entry) {
                    return Ok(conn);
                }
            }
            changed.await;
        }
    }

    pub fn set_connection(
        &self,
        conn: &Connection,
        version: &str,
        incoming: bool,
    ) -> Result<(), RpcError> {
        let mut entries = self.entries();
        let entry = entries
            .get_mut(&conn.remote_id())
            .filter(|entry| !entry.pending)
            .ok_or_else(member_required)?;
        if let Some(current) = live_connection(entry) {
            let prefer_incoming = conn.remote_id() < self.key.public();
            if (incoming == entry.incoming && !incoming)
                || (incoming != entry.incoming && incoming != prefer_incoming)
            {
                return Err(channel_open());
            }
            // An inviter that restarted can reconnect before QUIC notices its old socket died.
            current.close(1u32.into(), b"Peer channel replaced by inviter");
        }
        entry.connection = Some(conn.weak_handle());
        entry.incoming = incoming;
        if !version.is_empty() {
            entry.member.version = version.into();
        }
        entry.retry = FIRST_RETRY;
        self.changed.notify_waiters();
        Ok(())
    }

    pub fn lost_connection(&self, conn: &Connection) {
        if let Some(entry) = self.entries().get_mut(&conn.remote_id())
            && entry
                .connection
                .as_ref()
                .and_then(WeakConnectionHandle::upgrade)
                .is_some_and(|current| current.stable_id() == conn.stable_id())
        {
            entry.connection = None;
            entry.next_dial = Instant::now() + FIRST_RETRY;
        }
    }

    pub fn take_due_dials(&self) -> Vec<Address> {
        let now = Instant::now();
        self.entries()
            .values_mut()
            .filter_map(|entry| {
                if entry.connection.is_some() && live_connection(entry).is_none() {
                    entry.connection = None;
                    entry.next_dial = now + FIRST_RETRY;
                }
                if !entry.pending
                    && entry.member.dial
                    && !entry.dialing
                    && entry.connection.is_none()
                    && entry.next_dial <= now
                {
                    entry.dialing = true;
                    Some(entry.member.address.clone())
                } else {
                    None
                }
            })
            .collect()
    }

    pub fn finish_dial(&self, id: EndpointId) {
        if let Some(entry) = self.entries().get_mut(&id) {
            entry.dialing = false;
            if live_connection(entry).is_none() {
                entry.next_dial = Instant::now() + entry.retry;
                entry.retry = (entry.retry * 2).min(MAX_RETRY);
            }
        }
    }

    pub async fn remove(self: &Arc<Self>, id: EndpointId) -> Result<Option<Connection>, RpcError> {
        self.update(move |members, changes| {
            #[cfg(test)]
            {
                let gate = members
                    .remove_gate
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .take();
                if let Some(gate) = gate {
                    gate.pause();
                }
            }
            // This path only rolls back pending or outgoing admission. Committed
            // membership is revoked by signing a tombstone through leave().
            if changes
                .history
                .as_ref()
                .map(History::replay)
                .transpose()?
                .is_some_and(|view| view.members.contains_key(&id))
            {
                return Ok(None);
            }
            if members.is_pending(id) {
                changes.invites.clear_pending(Some(id), None)?;
            }
            let removed = members
                .entries()
                .remove(&id)
                .and_then(|entry| entry.connection?.upgrade());
            members.changed.notify_waiters();
            Ok(removed)
        })
        .await
    }
}

impl Member {
    fn into_joined(mut self, legacy: bool) -> Body {
        self.address.direct_addrs.truncate(8);
        Body::Joined {
            address: self.address,
            name: self.name,
            version: self.version,
            legacy,
        }
    }
}

fn live_connection(entry: &Entry) -> Option<Connection> {
    entry
        .connection
        .as_ref()
        .and_then(WeakConnectionHandle::upgrade)
        .filter(|conn| conn.close_reason().is_none())
}
