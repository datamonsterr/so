use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
#[cfg(test)]
use std::sync::atomic::AtomicI64;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use iroh::EndpointId;
use iroh::endpoint::{Connection, WeakConnectionHandle};
use serde::{Deserialize, Serialize};
use so_core::config::valid_machine_name;
use so_core::fsutil::write_atomic;
use so_core::proto::RpcError;
use tokio::sync::Notify;

use super::invite::{Invites, SecretCode, already_member, name_in_use, used};
use super::{Address, invalid, member_required, private_dir, unavailable};

const FIRST_RETRY: Duration = Duration::from_secs(1);
const MAX_RETRY: Duration = Duration::from_secs(30);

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

#[derive(Debug)]
pub(super) struct Members {
    dir: PathBuf,
    entries: Mutex<BTreeMap<EndpointId, Entry>>,
    /// Serializes durable admission, promotion and revocation on blocking workers.
    changes: Mutex<MembershipChanges>,
    pairing: AtomicBool,
    changed: Notify,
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
    ) -> io::Result<Self> {
        #[cfg(not(any(test, feature = "test-support")))]
        let _ = clock_file;
        let dir = config_dir.join("machines");
        private_dir(&dir)?;
        let invites = Invites::load(config_dir.join("mesh/invites.toml"), seal_key)?;
        let mut entries = BTreeMap::new();
        for file in fs::read_dir(&dir)? {
            let path = file?.path();
            if path.extension().and_then(|s| s.to_str()) != Some("toml") {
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
            entries: Mutex::new(entries),
            changes: Mutex::new(MembershipChanges {
                invites,
                pairing: true,
            }),
            pairing: AtomicBool::new(true),
            changed: Notify::new(),
            #[cfg(any(test, feature = "test-support"))]
            clock_file,
            #[cfg(test)]
            test_time: AtomicI64::new(0),
            #[cfg(test)]
            remove_gate: Mutex::default(),
        };
        members
            .expire_pending_blocking(&mut members.changes())
            .map_err(|err| io::Error::other(err.message))?;
        Ok(members)
    }

    fn now(&self) -> i64 {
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
        tokio::task::spawn_blocking(move || work(&members, &mut members.changes()))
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
        local_name: String,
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
            members.check_slot(&member, &local_name, Some(&digest))?;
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
        local_name: String,
    ) -> Result<(), RpcError> {
        self.update(move |members, changes| {
            if !changes.pairing {
                return Err(member_required());
            }
            members.expire_pending_blocking(changes)?;
            members.check_slot(&member, &local_name, None)?;
            members.write_member(&member)?;
            members
                .entries()
                .insert(member.address.endpoint_id, Entry::new(member, false));
            Ok(())
        })
        .await
    }

    fn check_slot(
        &self,
        member: &Member,
        local_name: &str,
        invite: Option<&str>,
    ) -> Result<(), RpcError> {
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
        if member.name == local_name
            || entries
                .iter()
                .any(|(key, entry)| *key != id && entry.member.name == member.name)
        {
            return Err(name_in_use());
        }
        Ok(())
    }

    pub async fn accept_hello(
        self: &Arc<Self>,
        conn: Connection,
        name: String,
        version: String,
        local_name: String,
    ) -> Result<(), RpcError> {
        self.update(move |members, changes| {
            let id = conn.remote_id();
            let pending = members
                .entries()
                .get(&id)
                .ok_or_else(member_required)
                .map(|entry| entry.pending.then(|| entry.member.clone()))?;
            if let Some(member) = pending {
                if !changes.pairing || member.name != name {
                    return Err(member_required());
                }
                if member.name == local_name {
                    return Err(name_in_use());
                }
                let digest = member
                    .accepted_invite
                    .as_deref()
                    .ok_or_else(member_required)?;
                changes.invites.check_claim(digest, id, members.now())?;
                // The Invite's used marker commits the member file. Startup ignores
                // a member file whose promotion stopped before that marker was durable.
                members.write_member(&member)?;
                if let Err(err) = changes.invites.confirm(digest) {
                    let _ = fs::remove_file(members.dir.join(&member.name).with_extension("toml"));
                    return Err(err);
                }
                let mut entries = members.entries();
                let entry = entries.get_mut(&id).ok_or_else(member_required)?;
                entry.pending = false;
                entry.connection = Some(conn.weak_handle());
                entry.member.version = version;
                entry.retry = FIRST_RETRY;
                members.changed.notify_waiters();
                return Ok(());
            }
            members.set_connection(&conn, &version, true)
        })
        .await
    }

    fn write_member(&self, member: &Member) -> Result<(), RpcError> {
        let file = self.dir.join(&member.name).with_extension("toml");
        let data = toml::to_string(member)
            .map_err(|_| unavailable("could not encode Machine membership"))?;
        write_atomic(&file, data.as_bytes())
            .map_err(|_| unavailable("could not persist Machine membership"))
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
            .find(|entry| entry.member.name == name)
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
            if !incoming || entry.member.dial {
                return Err(invalid("Peer channel is already open"));
            }
            // An inviter that restarted can reconnect before QUIC notices its old socket died.
            current.close(1u32.into(), b"Peer channel replaced by inviter");
        }
        entry.connection = Some(conn.weak_handle());
        entry.member.version = version.into();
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
            let stored = members
                .entries()
                .get(&id)
                .map(|entry| (entry.member.name.clone(), entry.pending));
            let Some((name, pending)) = stored else {
                return Ok(None);
            };
            if pending {
                changes.invites.clear_pending(Some(id), None)?;
            }
            let file = members.dir.join(&name).with_extension("toml");
            match fs::remove_file(file) {
                Ok(()) => {
                    if let Ok(dir) = fs::File::open(&members.dir) {
                        let _ = dir.sync_all();
                    }
                }
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(_) => return Err(unavailable("could not remove Machine membership")),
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

fn live_connection(entry: &Entry) -> Option<Connection> {
    entry
        .connection
        .as_ref()
        .and_then(WeakConnectionHandle::upgrade)
        .filter(|conn| conn.close_reason().is_none())
}
