use std::collections::BTreeMap;
use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::Utc;
use data_encoding::{BASE32_NOPAD, HEXLOWER};
use iroh::EndpointId;
use iroh::endpoint::Connection;
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};
use so_core::fsutil::write_atomic;
use so_core::proto::{MeshInviteResult, RpcError};
use tokio::io::AsyncReadExt;
use tokio::time::sleep;

use crate::SupervisorState;

use super::local::enable;
use super::members::{Member, PendingJoin};
use super::peer::{HANDSHAKE_BYTES, Hello, Wire};
use super::{Address, Mesh, invalid, unavailable, unreachable};

pub(super) const INVITE_ALPN: &[u8] = b"so/invite/1";
const PREFIX: &str = "so://join/";
const VALID_SECONDS: i64 = 600;
const BAD_PROOF_DELAY: Duration = Duration::from_millis(250);
const EXPIRED: i64 = -32100;
const USED: i64 = -32101;

fn expired() -> RpcError {
    RpcError::new(EXPIRED, "invite_expired")
}

fn used() -> RpcError {
    RpcError::new(USED, "invite_used")
}

fn remote_error(error: RpcError) -> RpcError {
    match error.code {
        EXPIRED => expired(),
        USED => used(),
        _ => unreachable(),
    }
}

#[derive(Serialize, Deserialize)]
pub(super) struct Ticket {
    #[serde(flatten)]
    address: Address,
    secret: [u8; 16],
    expires: i64,
}

impl Ticket {
    pub fn parse(link: &str) -> Result<Self, RpcError> {
        let invalid_link = || invalid("invalid Invite link");
        let ticket = link
            .strip_prefix(PREFIX)
            .filter(|ticket| ticket.len() <= HANDSHAKE_BYTES)
            .ok_or_else(invalid_link)?;
        let bytes = BASE32_NOPAD
            .decode(ticket.as_bytes())
            .map_err(|_| invalid_link())?;
        let ticket: Self = serde_json::from_slice(&bytes).map_err(|_| invalid_link())?;
        if ticket.expires <= Utc::now().timestamp() {
            return Err(expired());
        }
        Ok(ticket)
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct Record {
    expires: i64,
    used: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    endpoint: Option<EndpointId>,
    #[serde(skip)]
    claimed: Arc<AtomicBool>,
}

pub(super) struct Invites {
    file: PathBuf,
    records: BTreeMap<String, Record>,
}

pub(super) fn digest(secret: &[u8; 16]) -> String {
    BASE32_NOPAD.encode(&Sha256::digest(secret))
}

impl Invites {
    pub fn load(file: PathBuf) -> io::Result<Self> {
        let records = match std::fs::read_to_string(&file) {
            Ok(text) => toml::from_str(&text).map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidData, "invalid Invite records")
            })?,
            Err(err) if err.kind() == io::ErrorKind::NotFound => BTreeMap::new(),
            Err(err) => return Err(err),
        };
        Ok(Self { file, records })
    }

    pub fn used_by(&self, digest: &str, id: EndpointId) -> bool {
        self.records
            .get(digest)
            .is_some_and(|r| r.used && r.endpoint == Some(id))
    }

    pub fn cancel(&mut self) -> Result<(), RpcError> {
        let previous = std::mem::take(&mut self.records);
        self.records = previous
            .iter()
            .filter(|(_, r)| r.used)
            .map(|(id, r)| (id.clone(), r.clone()))
            .collect();
        if let Err(error) = self.save() {
            self.records = previous;
            return Err(error);
        }
        Ok(())
    }

    fn save(&self) -> Result<(), RpcError> {
        let error = || unavailable("could not persist Invite state");
        let data = toml::to_string(&self.records).map_err(|_| error())?;
        write_atomic(&self.file, data.as_bytes()).map_err(|_| error())
    }

    fn issue(&mut self, id: String, expires: i64) -> Result<(), RpcError> {
        self.records.retain(|_, record| {
            record.used
                || record.expires > Utc::now().timestamp()
                || record.claimed.load(Ordering::Acquire)
        });
        self.records.insert(
            id.clone(),
            Record {
                expires,
                used: false,
                endpoint: None,
                claimed: Arc::default(),
            },
        );
        if let Err(err) = self.save() {
            self.records.remove(&id);
            return Err(err);
        }
        Ok(())
    }
}

/// A redemption binds to its TLS endpoint until it commits or expires.
pub(super) struct Claim {
    invites: Arc<Mutex<Invites>>,
    id: String,
    claimed: Arc<AtomicBool>,
}

enum Redemption {
    Pending(Claim),
    Complete,
}

impl Claim {
    async fn take(
        invites: Arc<Mutex<Invites>>,
        id: String,
        endpoint: EndpointId,
        resume: bool,
    ) -> Result<Redemption, RpcError> {
        tokio::task::spawn_blocking(move || {
            let claimed = {
                let mut state = invites.lock().unwrap_or_else(|e| e.into_inner());
                let record = state.records.get_mut(&id).ok_or_else(unreachable)?;
                if record.expires <= Utc::now().timestamp() {
                    return Err(expired());
                }
                if record.used {
                    return if resume && record.endpoint == Some(endpoint) {
                        Ok(Redemption::Complete)
                    } else {
                        Err(used())
                    };
                }
                if record.endpoint.is_some_and(|bound| bound != endpoint)
                    || record.claimed.swap(true, Ordering::AcqRel)
                {
                    return Err(used());
                }
                let bind = record.endpoint.is_none();
                record.endpoint = Some(endpoint);
                let claimed = Arc::clone(&record.claimed);
                if bind && let Err(error) = state.save() {
                    if let Some(record) = state.records.get_mut(&id) {
                        record.endpoint = None;
                        record.claimed.store(false, Ordering::Release);
                    }
                    return Err(error);
                }
                claimed
            };
            Ok(Redemption::Pending(Self {
                invites,
                id,
                claimed,
            }))
        })
        .await
        .map_err(|_| unreachable())?
    }

    pub fn check_expiry(&self) -> Result<(), RpcError> {
        let state = self.invites.lock().unwrap_or_else(|e| e.into_inner());
        let record = state.records.get(&self.id).ok_or_else(unreachable)?;
        if record.expires <= Utc::now().timestamp() {
            return Err(expired());
        }
        Ok(())
    }

    pub fn mark_used(&self) -> Result<(), RpcError> {
        let mut state = self.invites.lock().unwrap_or_else(|e| e.into_inner());
        let record = state.records.get_mut(&self.id).ok_or_else(unreachable)?;
        if record.expires <= Utc::now().timestamp() {
            return Err(expired());
        }
        record.used = true;
        if let Err(error) = state.save() {
            if let Some(record) = state.records.get_mut(&self.id) {
                record.used = false;
            }
            return Err(error);
        }
        Ok(())
    }
}

impl Drop for Claim {
    fn drop(&mut self) {
        self.claimed.store(false, Ordering::Release);
    }
}

#[derive(Serialize, Deserialize)]
struct Identity {
    hello: Hello,
    address: Address,
    #[serde(default)]
    resume: bool,
    #[serde(default)]
    completed: bool,
}

impl Identity {
    fn contains_proof(&self, secret: &[u8; 16]) -> bool {
        let base32 = BASE32_NOPAD.encode(secret).to_ascii_lowercase();
        let hex = HEXLOWER.encode(secret);
        [&self.hello.so_version, &self.hello.name]
            .into_iter()
            .any(|text| {
                let lower = text.to_ascii_lowercase();
                lower.contains(&base32)
                    || lower.contains(&hex)
                    || std::str::from_utf8(secret).is_ok_and(|secret| text.contains(secret))
            })
    }

    fn member(self, local: &Hello, conn: &Connection, dial: bool) -> Result<Member, RpcError> {
        local.validate(&self.hello, conn.remote_id())?;
        if self.address.endpoint_id != conn.remote_id() {
            return Err(invalid("invalid Machine address"));
        }
        Ok(Member {
            name: self.hello.name,
            address: self.address,
            version: self.hello.so_version,
            dial,
            accepted_invite: None,
            pending_join: None,
        })
    }
}

fn invite_code() -> Result<String, RpcError> {
    let random = || getrandom::u32().map_err(|_| unavailable("could not generate Invite code"));
    let indices = random()?;
    let digit = loop {
        let candidate = random()? as u8;
        if candidate < 250 {
            break candidate % 10;
        }
    };
    let words = bip39::Language::English.word_list();
    Ok(format!(
        "{digit}-{}-{}",
        words[(indices & 2047) as usize],
        words[((indices >> 11) & 2047) as usize]
    ))
}

impl Mesh {
    pub(super) async fn invite(&self) -> Result<MeshInviteResult, RpcError> {
        self.issue_invite(VALID_SECONDS).await
    }

    pub(super) async fn issue_invite(&self, ttl: i64) -> Result<MeshInviteResult, RpcError> {
        if !self.members.pairing() {
            return Err(unreachable());
        }
        let address = self.address().await;
        let mut secret = [0u8; 16];
        getrandom::fill(&mut secret).map_err(|_| unavailable("could not generate Invite"))?;
        let expires = Utc::now().timestamp() + ttl;
        let ticket = Ticket {
            address,
            secret,
            expires,
        };
        let code = invite_code()?;
        let bytes =
            serde_json::to_vec(&ticket).map_err(|_| unavailable("could not encode Invite"))?;
        let invites = Arc::clone(&self.invites);
        let id = digest(&secret);
        tokio::task::spawn_blocking(move || {
            invites
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .issue(id, expires)
        })
        .await
        .map_err(|_| unreachable())??;
        Ok(MeshInviteResult {
            link: format!("{PREFIX}{}", BASE32_NOPAD.encode(&bytes)),
            code,
            expires,
        })
    }

    pub(super) async fn accept_invite(
        &self,
        conn: &Connection,
    ) -> Result<Option<Connection>, RpcError> {
        let mut wire = Wire::accept(conn).await?;
        let result = self.pair_inviter(conn, &mut wire).await;
        if let Err(err) = &result {
            let _ = wire.reply(json!(1), Err(remote_error(err.clone()))).await;
        }
        wire.finish().await;
        conn.close(0u32.into(), b"Invite finished");
        result
    }

    async fn pair_inviter(
        &self,
        conn: &Connection,
        wire: &mut Wire,
    ) -> Result<Option<Connection>, RpcError> {
        if !self.members.pairing() {
            return Err(unreachable());
        }
        let mut secret = [0u8; 16];
        wire.recv
            .read_exact(&mut secret)
            .await
            .map_err(|_| unreachable())?;
        let remote: Identity = wire.read(HANDSHAKE_BYTES).await?;
        let id = digest(&secret);
        let local = self.hello();

        // Supply the inviter version as identity data. Each side constructs any
        // version mismatch locally, and errors never carry remote text to the CLI.
        let remote_version = remote.hello.clone();
        let resume = remote.resume;
        let redemption = match Claim::take(
            Arc::clone(&self.invites),
            id.clone(),
            conn.remote_id(),
            resume,
        )
        .await
        {
            Ok(redemption) => redemption,
            Err(err) => {
                sleep(BAD_PROOF_DELAY).await;
                return Err(err);
            }
        };
        let complete = matches!(redemption, Redemption::Complete);
        if complete && !self.members.accepted_invite(conn.remote_id(), &id) {
            return Err(used());
        }

        let identity = Identity {
            hello: local.clone(),
            address: self.address().await,
            resume: false,
            completed: complete,
        };
        wire.reply(json!(1), Ok(json!(identity))).await?;
        local.validate(&remote_version, conn.remote_id())?;
        let Redemption::Pending(claim) = redemption else {
            return Ok(None);
        };
        let mut member = remote.member(&local, conn, true)?;
        member.accepted_invite = Some(id);
        let address = member.address.clone();
        let pending = self.members.reserve(member, &local.name, None)?;

        if !wire.read::<bool>(HANDSHAKE_BYTES).await? {
            return Err(unreachable());
        }
        self.wait_peer_gate().await?;
        let channel = self.dial_peer(&address).await?;
        // A proven reverse hello permits the joiner to prepare its membership.
        // The local member remains pending until that endpoint confirms persistence.
        wire.reply(json!(1), Ok(json!(true))).await?;
        if !wire.read::<bool>(HANDSHAKE_BYTES).await? {
            return Err(unreachable());
        }
        pending.commit(Some(claim)).await?;
        let _ = wire.reply(json!(1), Ok(json!(true))).await;
        Ok(Some(channel))
    }

    pub(super) async fn join(
        &self,
        state: &SupervisorState,
        ticket: Ticket,
        name: Option<String>,
    ) -> Result<String, RpcError> {
        if ticket.address.endpoint_id == self.endpoint.id() {
            return Err(invalid("cannot join this Machine's own Invite"));
        }
        let id = digest(&ticket.secret);
        let saved = self.members.pending_join(ticket.address.endpoint_id, &id);
        if let Some(saved) = &saved
            && name.as_ref().is_some_and(|name| *name != saved.local_name)
        {
            return Err(invalid("retry the Invite with the same Machine name"));
        }
        let name = name.or_else(|| saved.as_ref().map(|pending| pending.local_name.clone()));
        let mut local = self.hello();
        if let Some(name) = &name {
            if *name != local.name && !self.members.list().is_empty() {
                return Err(invalid("cannot rename a Machine with existing members"));
            }
            local.name.clone_from(name);
        }
        let resume = saved.is_some();
        let conn = self
            .endpoint
            .connect(self.dial_address(&ticket.address), INVITE_ALPN)
            .await
            .map_err(|_| unreachable())?;
        let mut stream = Wire::open(&conn).await?;
        stream
            .send
            .write_all(&ticket.secret)
            .await
            .map_err(|_| unreachable())?;
        stream
            .write(&Identity {
                hello: local.clone(),
                address: self.address().await,
                resume,
                completed: false,
            })
            .await?;
        let remote: Identity = stream.result_with(HANDSHAKE_BYTES, remote_error).await?;
        if remote.contains_proof(&ticket.secret) {
            return Err(unreachable());
        }
        let completed = remote.completed;
        let member = remote.member(&local, &conn, false)?;
        let inviter = member.name.clone();
        let mut pending = self.members.reserve(member, &local.name, Some(&id))?;
        if !completed {
            stream.write(&true).await?;
            if !stream
                .result_with::<bool>(HANDSHAKE_BYTES, remote_error)
                .await?
                || self.members.connection(conn.remote_id()).is_none()
            {
                return Err(unreachable());
            }
            pending = pending
                .prepare(PendingJoin {
                    digest: id,
                    expires: ticket.expires,
                    local_name: local.name.clone(),
                })
                .await?;
            stream.write(&true).await?;
            if !stream
                .result_with::<bool>(HANDSHAKE_BYTES, remote_error)
                .await?
            {
                return Err(unreachable());
            }
        } else if !resume {
            return Err(unreachable());
        }
        enable(&state.paths, name).await?;
        pending.commit(None).await?;
        self.hello.write().unwrap_or_else(|e| e.into_inner()).name = local.name;
        stream.finish().await;
        Ok(inviter)
    }
}
