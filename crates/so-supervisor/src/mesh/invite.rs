use std::collections::BTreeMap;
use std::io;
use std::path::PathBuf;
use std::time::Duration;

use data_encoding::{BASE32_NOPAD, HEXLOWER};
use iroh::EndpointId;
use iroh::endpoint::Connection;
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};
use so_core::fsutil::write_atomic;
use so_core::proto::{MeshInviteResult, RpcError};
use tokio::io::AsyncReadExt;
use tokio::time::{sleep, timeout};

use crate::SupervisorState;

use super::local::enable;
use super::members::Member;
use super::peer::{HANDSHAKE_BYTES, Hello, Wire};
use super::{Address, Mesh, invalid, member_required, unavailable, unreachable};

pub(super) const INVITE_ALPN: &[u8] = b"so/invite/1";
const PREFIX: &str = "so://join/";
const VALID_SECONDS: i64 = 600;
pub(super) const GRACE_SECONDS: i64 = 60;
const BAD_PROOF_DELAY: Duration = Duration::from_millis(250);
const EXPIRED: i64 = -32100;
const USED: i64 = -32101;
const NAME_IN_USE: i64 = -32102;
const ALREADY_MEMBER: i64 = -32103;

pub(super) fn expired() -> RpcError {
    RpcError::new(EXPIRED, "invite_expired")
}

pub(super) fn used() -> RpcError {
    RpcError::new(USED, "invite_used")
}

pub(super) fn name_in_use() -> RpcError {
    RpcError::new(NAME_IN_USE, "Machine name is already in use")
}

pub(super) fn already_member() -> RpcError {
    RpcError::new(ALREADY_MEMBER, "Machine is already a member")
}

pub(super) fn remote_error(error: RpcError) -> RpcError {
    match error.code {
        EXPIRED => expired(),
        USED => used(),
        NAME_IN_USE => name_in_use(),
        ALREADY_MEMBER => already_member(),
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
        serde_json::from_slice(&bytes).map_err(|_| invalid_link())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Record {
    expires: i64,
    used: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    endpoint: Option<EndpointId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pending: Option<Member>,
    #[serde(default)]
    cancelled: bool,
}

#[derive(Debug)]
pub(super) struct Invites {
    file: PathBuf,
    records: BTreeMap<String, Record>,
}

pub(super) fn digest(secret: &[u8; 16]) -> String {
    BASE32_NOPAD.encode(&Sha256::digest(secret))
}

impl Invites {
    pub fn load(file: PathBuf) -> io::Result<Self> {
        let records = match super::identity::read_regular_file(&file) {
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

    pub fn has_pending(&self, digest: Option<&str>) -> bool {
        digest
            .and_then(|digest| self.records.get(digest))
            .is_some_and(|record| record.pending.is_some())
    }

    pub fn pending(&self) -> impl Iterator<Item = (&str, &Member)> {
        self.records
            .iter()
            .filter_map(|(id, record)| record.pending.as_ref().map(|member| (id.as_str(), member)))
    }

    pub fn issue(&mut self, digest: String, expires: i64) -> Result<(), RpcError> {
        self.update(|records| {
            records.insert(
                digest,
                Record {
                    expires,
                    used: false,
                    endpoint: None,
                    pending: None,
                    cancelled: false,
                },
            );
        })
    }

    pub fn check_claim(&self, digest: &str, id: EndpointId, now: i64) -> Result<(), RpcError> {
        let record = self.records.get(digest).ok_or_else(unreachable)?;
        if record.used {
            return Err(used());
        }
        if !record.cancelled && record.endpoint.is_some() && record.pending.is_none() {
            return Err(expired());
        }
        let deadline = if record.endpoint.is_some() {
            record.expires.saturating_add(GRACE_SECONDS)
        } else {
            record.expires
        };
        if now >= deadline {
            return Err(expired());
        }
        if record.cancelled || record.endpoint.is_some_and(|bound| bound != id) {
            return Err(used());
        }
        Ok(())
    }

    pub fn claim(&mut self, digest: &str, member: Member) -> Result<(), RpcError> {
        self.update(|records| {
            if let Some(record) = records.get_mut(digest) {
                record.endpoint = Some(member.address.endpoint_id);
                record.pending = Some(member);
            }
        })
    }

    pub fn confirm(&mut self, digest: &str) -> Result<(), RpcError> {
        self.update(|records| {
            if let Some(record) = records.get_mut(digest) {
                record.used = true;
                record.pending = None;
            }
        })
    }

    /// Keep the tombstones so old links continue to report the authoritative reason.
    pub fn clear_pending(
        &mut self,
        id: Option<EndpointId>,
        now: Option<i64>,
    ) -> Result<(), RpcError> {
        let should_clear = |record: &Record| {
            !record.used
                && !record.cancelled
                && id.is_none_or(|id| record.endpoint == Some(id))
                && now.is_none_or(|now| {
                    record.pending.is_some() && now >= record.expires.saturating_add(GRACE_SECONDS)
                })
        };
        if !self.records.values().any(should_clear) {
            return Ok(());
        }
        self.update(|records| {
            for record in records.values_mut().filter(|record| should_clear(record)) {
                record.pending = None;
                record.cancelled = now.is_none();
            }
        })
    }

    fn update(
        &mut self,
        apply: impl FnOnce(&mut BTreeMap<String, Record>),
    ) -> Result<(), RpcError> {
        let mut records = self.records.clone();
        apply(&mut records);
        let error = || unavailable("could not persist Invite state");
        let data = toml::to_string(&records).map_err(|_| error())?;
        write_atomic(&self.file, data.as_bytes()).map_err(|_| error())?;
        self.records = records;
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
struct Identity {
    hello: Hello,
    address: Address,
}

pub(super) fn contains_proof<'a>(
    fields: impl IntoIterator<Item = &'a str>,
    secret: &[u8; 16],
) -> bool {
    let base32 = BASE32_NOPAD.encode(secret).to_ascii_lowercase();
    let hex = HEXLOWER.encode(secret);
    fields.into_iter().any(|text| {
        let lower = text.to_ascii_lowercase();
        lower.contains(&base32)
            || lower.contains(&hex)
            || std::str::from_utf8(secret).is_ok_and(|secret| text.contains(secret))
    })
}

impl Identity {
    fn contains_proof(&self, secret: &[u8; 16]) -> bool {
        self.hello.contains_proof(secret)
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
        let address = self.address().await;
        let mut secret = [0u8; 16];
        getrandom::fill(&mut secret).map_err(|_| unavailable("could not generate Invite"))?;
        let code = invite_code()?;
        let expires = self.members.issue(digest(&secret), ttl).await?;
        let ticket = Ticket {
            address,
            secret,
            expires,
        };
        let bytes =
            serde_json::to_vec(&ticket).map_err(|_| unavailable("could not encode Invite"))?;
        Ok(MeshInviteResult {
            link: format!("{PREFIX}{}", BASE32_NOPAD.encode(&bytes)),
            code,
            expires,
        })
    }

    pub(super) async fn accept_invite(&self, conn: &Connection) -> Result<(), RpcError> {
        let network_timeout = self.handshake_timeout();
        let (mut wire, secret, remote): (_, _, Identity) = timeout(network_timeout, async {
            let mut wire = Wire::accept(conn).await?;
            let mut secret = [0u8; 16];
            wire.recv
                .read_exact(&mut secret)
                .await
                .map_err(|_| unreachable())?;
            let remote = wire.read(HANDSHAKE_BYTES).await?;
            Ok::<_, RpcError>((wire, secret, remote))
        })
        .await
        .map_err(|_| unreachable())??;

        let local = self.hello();
        let mismatch =
            remote.hello.proto != local.proto && remote.address.endpoint_id == conn.remote_id();
        let result = match remote.member(&local, conn, true) {
            Ok(member) => {
                self.members
                    .claim(
                        digest(&secret),
                        conn.remote_id(),
                        Some(member),
                        local.name.clone(),
                    )
                    .await
            }
            Err(err) if mismatch && err.message.starts_with("peer_version_mismatch") => {
                self.members
                    .claim(digest(&secret), conn.remote_id(), None, local.name.clone())
                    .await
            }
            Err(err) => Err(err),
        };
        if result.is_err() {
            sleep(BAD_PROOF_DELAY).await;
        }
        // Return typed identity for a genuine version mismatch. The joiner builds
        // its own message. Incompatible identities cannot create a pending entry.
        let reply = match result {
            Ok(()) => Ok(json!(Identity {
                hello: local,
                address: self.address().await,
            })),
            Err(error) => Err(remote_error(error)),
        };
        timeout(network_timeout, async {
            let sent = wire.reply(json!(1), reply).await;
            wire.finish().await;
            sent
        })
        .await
        .map_err(|_| unreachable())??;
        conn.close(0u32.into(), b"Invite finished");
        Ok(())
    }

    async fn exchange_invite(&self, ticket: &Ticket, local: &Hello) -> Result<Member, RpcError> {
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
            })
            .await?;
        let remote: Identity = stream.result_with(HANDSHAKE_BYTES, remote_error).await?;
        conn.close(0u32.into(), b"Invite finished");
        if remote.contains_proof(&ticket.secret) {
            return Err(unreachable());
        }
        remote.member(local, &conn, false)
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
        let mut local = self.hello();
        if let Some(name) = &name {
            if *name != local.name {
                let _ = self.members.expire_pending().await;
                if !self.members.list().is_empty() || self.members.has_pending() {
                    return Err(invalid("cannot rename a Machine with existing members"));
                }
            }
            local.name.clone_from(name);
        }
        let member = timeout(
            self.handshake_timeout(),
            self.exchange_invite(&ticket, &local),
        )
        .await
        .map_err(|_| unreachable())??;
        let id = member.address.endpoint_id;
        let address = member.address.clone();
        let inviter = member.name.clone();
        self.members.add_member(member, local.name.clone()).await?;

        let result = async {
            let conn = self.dial_peer_as(&address, &local, &ticket.secret).await?;
            if conn.close_reason().is_some() || !self.members.is_member(id) {
                conn.close(1u32.into(), b"join did not complete");
                return Err(member_required());
            }
            enable(&state.paths, name).await?;
            self.hello.write().unwrap_or_else(|e| e.into_inner()).name = local.name;
            if self.established.send(conn.clone()).is_err() {
                conn.close(1u32.into(), b"join did not complete");
                return Err(unreachable());
            }
            Ok(inviter)
        }
        .await;
        if result.is_err()
            && let Some(conn) = self.members.remove(id).await?
        {
            conn.close(1u32.into(), b"join did not complete");
        }
        result
    }
}
