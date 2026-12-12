use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use iroh::EndpointId;
use iroh::endpoint::{Connection, WeakConnectionHandle};
use serde::{Deserialize, Serialize};
use so_core::config::valid_machine_name;
use so_core::fsutil::write_atomic;
use so_core::proto::RpcError;
use tokio::sync::Notify;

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
}

#[derive(Debug)]
struct Entry {
    member: Member,
    committed: bool,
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
    changed: Notify,
}

impl Members {
    pub fn load(config_dir: &Path) -> io::Result<Self> {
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
                || entries
                    .insert(member.address.endpoint_id, Entry::new(member, true))
                    .is_some()
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "invalid Machine membership",
                ));
            }
        }
        Ok(Self {
            dir,
            entries: Mutex::new(entries),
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
    ) -> Result<Reservation, RpcError> {
        let id = member.address.endpoint_id;
        let mut entries = self.entries();
        if entries.contains_key(&id) {
            return Err(invalid("Machine is already a member or joining"));
        }
        if member.name == local_name
            || entries
                .values()
                .any(|entry| entry.member.name == member.name)
        {
            return Err(invalid("Machine name is already in use"));
        }
        entries.insert(id, Entry::new(member, false));
        Ok(Reservation {
            members: Arc::clone(self),
            id,
        })
    }

    pub fn allows_hello(&self, id: EndpointId) -> bool {
        self.entries().contains_key(&id)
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

    pub fn remove(&self, id: EndpointId) -> Result<Option<Connection>, RpcError> {
        let mut entries = self.entries();
        let Some(entry) = entries.get(&id) else {
            return Ok(None);
        };
        if entry.committed {
            let path = self.dir.join(&entry.member.name).with_extension("toml");
            match fs::remove_file(path) {
                Ok(()) => {}
                Err(err) if err.kind() == io::ErrorKind::NotFound => {}
                Err(_) => return Err(unavailable("could not remove Machine membership")),
            }
            if let Ok(dir) = fs::File::open(&self.dir) {
                let _ = dir.sync_all();
            }
        }
        let removed = entries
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
    pub fn commit(self) -> Result<(), RpcError> {
        let mut entries = self.members.entries();
        let entry = entries.get_mut(&self.id).ok_or_else(member_required)?;
        let file = self
            .members
            .dir
            .join(&entry.member.name)
            .with_extension("toml");
        let data = toml::to_string(&entry.member)
            .map_err(|_| unavailable("could not encode Machine membership"))?;
        write_atomic(&file, data.as_bytes())
            .map_err(|_| unavailable("could not persist Machine membership"))?;
        entry.committed = true;
        Ok(())
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        let mut entries = self.members.entries();
        if entries.get(&self.id).is_some_and(|entry| !entry.committed)
            && let Some(conn) = entries
                .remove(&self.id)
                .and_then(|entry| entry.connection?.upgrade())
        {
            conn.close(1u32.into(), b"join cancelled");
        }
    }
}
