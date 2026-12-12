use std::collections::BTreeMap;
use std::io;
use std::path::PathBuf;
use std::sync::Mutex;
use std::time::Duration;

use chrono::Utc;
use data_encoding::BASE32_NOPAD;
use iroh::endpoint::Connection;
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};
use so_core::fsutil::write_atomic;
use so_core::proto::{MeshInviteResult, RpcError};
use tokio::io::AsyncReadExt;
use tokio::time::{sleep, timeout};

use crate::SupervisorState;

use super::members::Member;
use super::peer::{HANDSHAKE_BYTES, Hello, Wire};
use super::{Address, Mesh, enable, invalid, unavailable, unreachable};

pub(super) const INVITE_ALPN: &[u8] = b"so/invite/1";
const PREFIX: &str = "so://join/";
const VALID_SECONDS: i64 = 600;
const BAD_PROOF_DELAY: Duration = Duration::from_millis(250);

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
            return Err(invalid("invite_expired"));
        }
        Ok(ticket)
    }
}

#[derive(Serialize, Deserialize)]
struct Record {
    expires: i64,
    used: bool,
    #[serde(skip)]
    claimed: bool,
}

pub(super) struct Invites {
    file: PathBuf,
    records: BTreeMap<String, Record>,
}

fn digest(secret: &[u8; 16]) -> String {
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

    fn save(&self) -> Result<(), RpcError> {
        let error = || unavailable("could not persist Invite state");
        let data = toml::to_string(&self.records).map_err(|_| error())?;
        write_atomic(&self.file, data.as_bytes()).map_err(|_| error())
    }

    fn issue(&mut self, ticket: &Ticket) -> Result<(), RpcError> {
        self.records
            .retain(|_, record| record.expires > Utc::now().timestamp() || record.claimed);
        let id = digest(&ticket.secret);
        self.records.insert(
            id.clone(),
            Record {
                expires: ticket.expires,
                used: false,
                claimed: false,
            },
        );
        if let Err(err) = self.save() {
            self.records.remove(&id);
            return Err(err);
        }
        Ok(())
    }
}

/// Claims the Invite during the handshake. A rejected handshake releases it.
struct Claim<'a> {
    invites: &'a Mutex<Invites>,
    id: String,
}

impl<'a> Claim<'a> {
    fn take(invites: &'a Mutex<Invites>, secret: &[u8; 16]) -> Result<Self, RpcError> {
        let id = digest(secret);
        let mut state = invites.lock().unwrap_or_else(|e| e.into_inner());
        let record = state.records.get_mut(&id).ok_or_else(unreachable)?;
        if record.expires <= Utc::now().timestamp() {
            return Err(invalid("invite_expired"));
        }
        if record.used || record.claimed {
            return Err(invalid("invite_used"));
        }
        record.claimed = true;
        Ok(Self { invites, id })
    }

    fn mark_used(&self) -> Result<(), RpcError> {
        let mut invites = self.invites.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(record) = invites.records.get_mut(&self.id) {
            record.used = true;
        }
        invites.save()
    }
}

impl Drop for Claim<'_> {
    fn drop(&mut self) {
        if let Some(record) = self
            .invites
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .records
            .get_mut(&self.id)
        {
            record.claimed = false;
        }
    }
}

#[derive(Serialize, Deserialize)]
struct Identity {
    hello: Hello,
    address: Address,
}

impl Identity {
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
        let address = self.address().await;
        let mut secret = [0u8; 16];
        getrandom::fill(&mut secret).map_err(|_| unavailable("could not generate Invite"))?;
        let ticket = Ticket {
            address,
            secret,
            expires: Utc::now().timestamp() + VALID_SECONDS,
        };
        let code = invite_code()?;
        let bytes =
            serde_json::to_vec(&ticket).map_err(|_| unavailable("could not encode Invite"))?;
        self.invites
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .issue(&ticket)?;
        Ok(MeshInviteResult {
            link: format!("{PREFIX}{}", BASE32_NOPAD.encode(&bytes)),
            code,
            expires: ticket.expires,
        })
    }

    pub(super) async fn accept_invite(&self, conn: &Connection) -> Result<Connection, RpcError> {
        let mut wire = Wire::accept(conn).await?;
        let result = self.pair_inviter(conn, &mut wire).await;
        if let Err(err) = &result {
            let _ = wire.reply(json!(1), Err(err.clone())).await;
        }
        wire.finish().await;
        conn.close(0u32.into(), b"Invite finished");
        result
    }

    async fn pair_inviter(
        &self,
        conn: &Connection,
        wire: &mut Wire,
    ) -> Result<Connection, RpcError> {
        let mut secret = [0u8; 16];
        wire.recv
            .read_exact(&mut secret)
            .await
            .map_err(|_| unreachable())?;
        let claim = match Claim::take(&self.invites, &secret) {
            Ok(claim) => claim,
            Err(err) => {
                // Keep an admission slot occupied briefly even for a fast, bad proof.
                sleep(BAD_PROOF_DELAY).await;
                return Err(err);
            }
        };
        let remote: Identity = wire.read(HANDSHAKE_BYTES).await?;
        let local = self.hello();
        let member = remote.member(&local, conn, true)?;
        let address = member.address.clone();
        let pending = self.members.reserve(member, &local.name)?;

        let local_identity = Identity {
            hello: local,
            address: self.address().await,
        };
        wire.reply(json!(1), Ok(json!(local_identity))).await?;
        if !wire.read::<bool>(HANDSHAKE_BYTES).await? {
            return Err(unreachable());
        }
        let channel = self.dial_peer(&address).await?;
        // Leave the Invite consumed even if the final reply is lost.
        claim.mark_used()?;
        pending.commit()?;
        if wire.reply(json!(1), Ok(json!(true))).await.is_ok()
            && matches!(
                timeout(Duration::from_secs(2), wire.read::<bool>(HANDSHAKE_BYTES)).await,
                Ok(Ok(false))
            )
        {
            let _ = self.members.remove(address.endpoint_id);
            channel.close(1u32.into(), b"join rejected");
            return Err(unreachable());
        }
        Ok(channel)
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
            if *name != local.name && !self.members.list().is_empty() {
                return Err(invalid("cannot rename a Machine with existing members"));
            }
            local.name.clone_from(name);
        }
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
        let remote: Identity = stream.result(HANDSHAKE_BYTES).await?;
        let member = remote.member(&local, &conn, false)?;
        let inviter = member.name.clone();
        let pending = self.members.reserve(member, &local.name)?;
        stream.write(&true).await?;
        if !stream.result::<bool>(HANDSHAKE_BYTES).await?
            || self.members.connection(conn.remote_id()).is_none()
        {
            return Err(unreachable());
        }
        let result = pending.commit().and_then(|()| {
            if let Err(err) = enable(state, name.as_deref()) {
                if let Some(channel) = self.members.remove(conn.remote_id())? {
                    channel.close(1u32.into(), b"join cancelled");
                }
                return Err(err);
            }
            let mut hello = self.hello.write().unwrap_or_else(|e| e.into_inner());
            hello.name = local.name;
            Ok(inviter)
        });
        let _ = stream.write(&result.is_ok()).await;
        stream.finish().await;
        result
    }
}
