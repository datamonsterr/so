use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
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

use super::invite::{Claim, Invites};
use super::{Address, invalid, member_required, private_dir, unavailable};

const FIRST_RETRY: Duration = Duration::from_secs(1);
const MAX_RETRY: Duration = Duration::from_secs(30);

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct Member {
    pub name: String,
    pub address: Address,
    pub version: String,
    /// The inviter dials so both Machines can share one bidirectional connection.
    pub dial: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accepted_invite: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_join: Option<PendingJoin>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct PendingJoin {
    pub digest: String,
    pub expires: i64,
    pub local_name: String,
}

#[derive(Debug)]
struct Entry {
    member: Member,
    committed: bool,
    reserved: bool,
    connection: Option<WeakConnectionHandle>,
    dialing: bool,
    next_dial: Instant,
    retry: Duration,
}

impl Entry {
    fn new(member: Member, committed: bool) -> Self {
        Self {
            member,
            committed,
            reserved: false,
            connection: None,
            dialing: false,
            next_dial: Instant::now(),
            retry: FIRST_RETRY,
        }
    }
}

#[derive(Debug)]
pub(super) struct Members {
    dir: PathBuf,
    entries: Mutex<BTreeMap<EndpointId, Entry>>,
    changes: Mutex<()>,
    pairing: AtomicBool,
    changed: Notify,
}

impl Members {
    pub fn load(config_dir: &Path, invites: &Invites) -> io::Result<Self> {
        let dir = config_dir.join("machines");
        private_dir(&dir)?;
        let mut entries = BTreeMap::new();
        for file in fs::read_dir(&dir)? {
            let file = file?;
            let path = file.path();
            if path.extension().and_then(|s| s.to_str()) != Some("toml") {
                continue;
            }
            let member: Member = toml::from_str(&fs::read_to_string(&path)?)
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid Machine file"))?;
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
                // The membership write preceded the Invite commit. A retry may overwrite it.
                continue;
            }
            let committed = member.pending_join.is_none();
            if entries
                .insert(member.address.endpoint_id, Entry::new(member, committed))
                .is_some()
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "duplicate Machine key",
                ));
            }
        }
        Ok(Self {
            dir,
            entries: Mutex::new(entries),
            changes: Mutex::new(()),
            pairing: AtomicBool::new(true),
            changed: Notify::new(),
        })
    }

    fn entries(&self) -> MutexGuard<'_, BTreeMap<EndpointId, Entry>> {
        self.entries.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// A live Invite opens the Peer hello gate for exactly one authenticated endpoint.
    pub fn reserve(
        self: &Arc<Self>,
        member: Member,
        local_name: &str,
        resume: Option<&str>,
    ) -> Result<Reservation, RpcError> {
        let id = member.address.endpoint_id;
        let mut entries = self.entries();
        if !self.pairing() {
            return Err(unavailable("Mesh pairing is stopped"));
        }
        entries.retain(|_, entry| {
            entry.committed
                || entry.reserved
                || entry
                    .member
                    .pending_join
                    .as_ref()
                    .is_some_and(|pending| pending.expires > chrono::Utc::now().timestamp())
        });
        if let Some(entry) = entries.get_mut(&id) {
            let may_resume = !entry.committed
                && !entry.reserved
                && entry.member.name == member.name
                && entry
                    .member
                    .pending_join
                    .as_ref()
                    .is_some_and(|old| Some(old.digest.as_str()) == resume);
            if !may_resume {
                return Err(invalid("Machine is already a member or joining"));
            }
            entry.member.address = member.address;
            entry.member.version = member.version;
            entry.reserved = true;
            return Ok(Reservation {
                members: Arc::clone(self),
                id,
            });
        }
        if member.name == local_name
            || entries
                .values()
                .any(|entry| entry.member.name == member.name)
        {
            return Err(invalid("Machine name is already in use"));
        }
        let mut entry = Entry::new(member, false);
        entry.reserved = true;
        entries.insert(id, entry);
        Ok(Reservation {
            members: Arc::clone(self),
            id,
        })
    }

    pub fn allows_hello(&self, id: EndpointId) -> bool {
        self.entries()
            .get(&id)
            .is_some_and(|entry| entry.committed || (entry.reserved && self.pairing()))
    }

    pub fn pairing(&self) -> bool {
        self.pairing.load(Ordering::Acquire)
    }

    pub async fn stop_pairing(self: &Arc<Self>) -> Result<(), RpcError> {
        let members = Arc::clone(self);
        tokio::task::spawn_blocking(move || {
            let _guard = members.changes.lock().unwrap_or_else(|e| e.into_inner());
            members.pairing.store(false, Ordering::Release);
        })
        .await
        .map_err(|_| unavailable("could not stop Mesh pairing"))
    }

    pub fn pending_join(&self, id: EndpointId, digest: &str) -> Option<PendingJoin> {
        self.entries()
            .get(&id)
            .and_then(|entry| entry.member.pending_join.as_ref())
            .filter(|pending| {
                pending.digest == digest && pending.expires > chrono::Utc::now().timestamp()
            })
            .cloned()
    }

    pub fn accepted_invite(&self, id: EndpointId, digest: &str) -> bool {
        self.entries().get(&id).is_some_and(|entry| {
            entry.committed && entry.member.accepted_invite.as_deref() == Some(digest)
        })
    }

    pub fn is_member(&self, id: EndpointId) -> bool {
        self.entries().get(&id).is_some_and(|entry| entry.committed)
    }

    pub fn list(&self) -> Vec<(Member, Option<Connection>)> {
        self.entries()
            .values()
            .filter(|entry| entry.committed)
            .map(|entry| (entry.member.clone(), live_connection(entry)))
            .collect()
    }

    pub fn member_named(&self, name: &str) -> Option<Member> {
        self.entries()
            .values()
            .find(|entry| entry.committed && entry.member.name == name)
            .map(|entry| entry.member.clone())
    }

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
                    .filter(|entry| entry.committed)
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
                if entry.committed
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
        let members = Arc::clone(self);
        tokio::task::spawn_blocking(move || members.remove_blocking(id))
            .await
            .map_err(|_| unavailable("could not remove Machine membership"))?
    }

    fn remove_blocking(&self, id: EndpointId) -> Result<Option<Connection>, RpcError> {
        let _guard = self.changes.lock().unwrap_or_else(|e| e.into_inner());
        let Some(member) = self
            .entries()
            .get(&id)
            .filter(|entry| entry.committed || entry.member.pending_join.is_some())
            .map(|entry| entry.member.clone())
        else {
            return Ok(None);
        };
        {
            let path = self.dir.join(&member.name).with_extension("toml");
            match fs::remove_file(path) {
                Ok(()) => {}
                Err(err) if err.kind() == io::ErrorKind::NotFound => {}
                Err(_) => return Err(unavailable("could not remove Machine membership")),
            }
            if let Ok(dir) = fs::File::open(&self.dir) {
                let _ = dir.sync_all();
            }
        }
        let removed = self
            .entries()
            .remove(&id)
            .and_then(|entry| entry.connection?.upgrade());
        self.changed.notify_waiters();
        Ok(removed)
    }
}

fn live_connection(entry: &Entry) -> Option<Connection> {
    entry
        .connection
        .as_ref()
        .and_then(WeakConnectionHandle::upgrade)
        .filter(|conn| conn.close_reason().is_none())
}

pub(super) struct Reservation {
    members: Arc<Members>,
    id: EndpointId,
}

impl Reservation {
    pub async fn prepare(self, pending: PendingJoin) -> Result<Self, RpcError> {
        tokio::task::spawn_blocking(move || {
            self.write(Some(pending), None)?;
            Ok(self)
        })
        .await
        .map_err(|_| unavailable("could not persist Machine membership"))?
    }

    pub async fn commit(self, claim: Option<Claim>) -> Result<(), RpcError> {
        tokio::task::spawn_blocking(move || self.write(None, claim))
            .await
            .map_err(|_| unavailable("could not persist Machine membership"))?
    }

    fn write(&self, pending: Option<PendingJoin>, claim: Option<Claim>) -> Result<(), RpcError> {
        let _guard = self
            .members
            .changes
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if !self.members.pairing() {
            return Err(unavailable("Mesh pairing is stopped"));
        }
        if let Some(claim) = &claim {
            claim.check_expiry()?;
        }
        let mut member = self
            .members
            .entries()
            .get(&self.id)
            .filter(|entry| entry.reserved)
            .ok_or_else(member_required)?
            .member
            .clone();
        member.pending_join = pending;
        let file = self.members.dir.join(&member.name).with_extension("toml");
        let data = toml::to_string(&member)
            .map_err(|_| unavailable("could not encode Machine membership"))?;
        write_atomic(&file, data.as_bytes())
            .map_err(|_| unavailable("could not persist Machine membership"))?;
        if let Some(claim) = claim {
            // The Invite record is the commit marker for the membership file. Until
            // it is durable, both the in-memory gate and startup treat the file as pending.
            claim.mark_used()?;
        }
        let mut entries = self.members.entries();
        let entry = entries.get_mut(&self.id).ok_or_else(member_required)?;
        entry.committed = member.pending_join.is_none();
        entry.member = member;
        self.members.changed.notify_waiters();
        Ok(())
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        let mut entries = self.members.entries();
        if let Some(entry) = entries.get_mut(&self.id) {
            entry.reserved = false;
            if !entry.committed {
                if let Some(conn) = entry.connection.take().and_then(|conn| conn.upgrade()) {
                    conn.close(1u32.into(), b"join cancelled");
                }
                if entry.member.pending_join.is_none() {
                    entries.remove(&self.id);
                }
            }
        }
    }
}
