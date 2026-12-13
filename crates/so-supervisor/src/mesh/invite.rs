use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fmt;
use std::io;
use std::path::PathBuf;
use std::time::Duration;

use data_encoding::{BASE32_NOPAD, HEXLOWER};
use hkdf::Hkdf;
use hmac::{Hmac, Mac};
use iroh::EndpointId;
use iroh::endpoint::Connection;
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};
use so_core::fsutil::write_atomic;
use so_core::proto::{MeshInviteResult, RpcError, is_invite_code};
use spake2::{Ed25519Group, Identity as SpakeIdentity, Password, Spake2};
use subtle::ConstantTimeEq;
use tokio::io::AsyncReadExt;
use tokio::time::{Instant, sleep, timeout, timeout_at};

use crate::SupervisorState;

use super::local::enable;
use super::members::Member;
use super::peer::{HANDSHAKE_BYTES, Hello, Wire};
use super::{Address, Mesh, invalid, member_required, unavailable, unreachable};

pub(super) const INVITE_ALPN: &[u8] = b"so/invite/1";
pub(super) const CODE_MAGIC: &[u8; 16] = b"SO-SPAKE2-CODE-2";
const PREFIX: &str = "so://join/";
const VALID_SECONDS: i64 = 600;
pub(super) const GRACE_SECONDS: i64 = 60;
const TOMBSTONE_ADVERTISE_SECONDS: i64 = 3600;
pub(super) const CODE_DISCOVERY_TIMEOUT: Duration = Duration::from_secs(8);
const BAD_PROOF_DELAY: Duration = Duration::from_millis(250);
const CODE_ATTEMPTS: u8 = 3;
const CANDIDATE_TIMEOUT: Duration = Duration::from_secs(2);
const EXPIRED: i64 = -32100;
const USED: i64 = -32101;
const NAME_IN_USE: i64 = -32102;
const ALREADY_MEMBER: i64 = -32103;
const CODE_MISMATCH: i64 = -32104;
const INVITE_STORAGE_FAILURE: i64 = -32105;

const SPAKE_JOINER_DOMAIN: &[u8] = b"so-mesh-joiner-v1:";
const SPAKE_INVITER_DOMAIN: &[u8] = b"so-mesh-inviter-v1:";
const CONFIRM_JOINER_LABEL: &[u8] = b"so-mesh-spake2-confirm-joiner-v2";
const CONFIRM_INVITER_LABEL: &[u8] = b"so-mesh-spake2-confirm-inviter-v2";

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

pub(super) fn code_mismatch() -> RpcError {
    RpcError::new(CODE_MISMATCH, "code_mismatch")
}

fn storage_failure() -> RpcError {
    RpcError::new(INVITE_STORAGE_FAILURE, "invite_storage_failure")
}

pub(super) fn remote_error(error: RpcError) -> RpcError {
    match error.code {
        EXPIRED => expired(),
        USED => used(),
        NAME_IN_USE => name_in_use(),
        ALREADY_MEMBER => already_member(),
        CODE_MISMATCH => code_mismatch(),
        INVITE_STORAGE_FAILURE => storage_failure(),
        _ => unreachable(),
    }
}

pub(super) struct SecretCode(Vec<u8>);

impl SecretCode {
    fn from_string(code: String) -> Self {
        Self(code.into_bytes())
    }

    fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

impl Drop for SecretCode {
    fn drop(&mut self) {
        self.0.fill(0);
    }
}

impl fmt::Debug for SecretCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

pub(super) struct SpakeKey([u8; 32]);

impl SpakeKey {
    fn from_slice(bytes: &[u8]) -> Result<Self, RpcError> {
        let key: [u8; 32] = bytes.try_into().map_err(|_| unreachable())?;
        Ok(Self(key))
    }
}

impl Drop for SpakeKey {
    fn drop(&mut self) {
        self.0.fill(0);
    }
}

impl fmt::Debug for SpakeKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

struct ConfirmationKeys {
    raw: SpakeKey,
    joiner: SpakeKey,
    inviter: SpakeKey,
}

impl ConfirmationKeys {
    fn derive(mut output: Vec<u8>) -> Result<Self, RpcError> {
        let raw = SpakeKey::from_slice(&output);
        output.fill(0);
        let raw = raw?;
        let hkdf = Hkdf::<sha2_0_10::Sha256>::new(None, &raw.0);
        let mut joiner = SpakeKey([0; 32]);
        let mut inviter = SpakeKey([0; 32]);
        hkdf.expand(CONFIRM_JOINER_LABEL, &mut joiner.0)
            .map_err(|_| unreachable())?;
        hkdf.expand(CONFIRM_INVITER_LABEL, &mut inviter.0)
            .map_err(|_| unreachable())?;
        Ok(Self {
            raw,
            joiner,
            inviter,
        })
    }

    fn secrets<'a>(&'a self, code: &'a [u8]) -> [&'a [u8]; 4] {
        [code, &self.raw.0, &self.joiner.0, &self.inviter.0]
    }
}

struct CodeExchangeError {
    error: RpcError,
    authenticated: bool,
}

impl From<RpcError> for CodeExchangeError {
    fn from(error: RpcError) -> Self {
        Self {
            error,
            authenticated: false,
        }
    }
}

#[derive(Serialize, Deserialize)]
pub(super) struct Ticket {
    #[serde(flatten)]
    address: Address,
    secret: [u8; 16],
    expires: i64,
}

impl fmt::Debug for Ticket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Ticket")
            .field("address", &self.address)
            .field("secret", &"[REDACTED]")
            .field("expires", &self.expires)
            .finish()
    }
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

#[derive(Clone, Serialize, Deserialize)]
struct CodeRecord {
    digit: u8,
    seq: u64,
    sealed_code: String,
    #[serde(default)]
    attempts: u8,
}

impl fmt::Debug for CodeRecord {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CodeRecord")
            .field("digit", &self.digit)
            .field("seq", &self.seq)
            .field("sealed_code", &"[REDACTED]")
            .field("attempts", &self.attempts)
            .finish()
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct Record {
    expires: i64,
    used: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    endpoint: Option<EndpointId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pending: Option<Member>,
    #[serde(default)]
    cancelled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    code: Option<CodeRecord>,
}

impl fmt::Debug for Record {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Record")
            .field("expires", &self.expires)
            .field("used", &self.used)
            .field("endpoint", &self.endpoint)
            .field("has_pending", &self.pending.is_some())
            .field("cancelled", &self.cancelled)
            .field("code", &self.code)
            .finish()
    }
}

impl Record {
    fn cancel(&mut self) {
        self.cancelled = true;
        self.pending = None;
    }

    fn interrupted_cancellation(&self) -> bool {
        (self.cancelled && self.pending.is_some())
            || (!self.used
                && !self.cancelled
                && self
                    .code
                    .as_ref()
                    .is_some_and(|code| code.attempts >= CODE_ATTEMPTS))
    }

    fn is_active(&self, now: i64) -> bool {
        !self.used
            && !self.cancelled
            && if self.pending.is_some() {
                now < self.expires.saturating_add(GRACE_SECONDS)
            } else {
                self.endpoint.is_none() && now < self.expires
            }
    }

    fn should_advertise(&self, now: i64) -> bool {
        self.code.is_some() && now < self.expires.saturating_add(TOMBSTONE_ADVERTISE_SECONDS)
    }
}

pub(super) struct Invites {
    file: PathBuf,
    seal_key: [u8; 32],
    records: BTreeMap<String, Record>,
}

impl fmt::Debug for Invites {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Invites")
            .field("file", &self.file)
            .field("seal_key", &"[REDACTED]")
            .field("records", &self.records)
            .finish()
    }
}

pub(super) fn digest(secret: &[u8; 16]) -> String {
    BASE32_NOPAD.encode(&Sha256::digest(secret))
}

impl Invites {
    pub fn load(file: PathBuf, seal_key: [u8; 32]) -> io::Result<Self> {
        let records = match super::identity::read_regular_file(&file) {
            Ok(text) => toml::from_str(&text).map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidData, "invalid Invite records")
            })?,
            Err(err) if err.kind() == io::ErrorKind::NotFound => BTreeMap::new(),
            Err(err) => return Err(err),
        };
        let mut invites = Self {
            file,
            seal_key,
            records,
        };
        if invites
            .records
            .values()
            .any(Record::interrupted_cancellation)
        {
            invites
                .update(|records| {
                    for record in records
                        .values_mut()
                        .filter(|record| record.interrupted_cancellation())
                    {
                        record.cancel();
                    }
                })
                .map_err(|err| io::Error::other(err.message))?;
        }
        Ok(invites)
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

    pub fn advertised_digits(&self, now: i64) -> BTreeSet<u8> {
        let mut digits = BTreeSet::new();
        for digit in 0..=9 {
            if let Some((_, record)) = self.latest_for_digit(digit)
                && record.should_advertise(now)
            {
                digits.insert(digit);
            }
        }
        digits
    }

    pub fn owns_code(&self, code: &str, now: i64) -> bool {
        let Some(digit) = parse_digit(code) else {
            return false;
        };
        let Some((digest, record)) = self.latest_for_digit(digit) else {
            return false;
        };
        if !record.should_advertise(now) {
            return false;
        }
        let Some(code_rec) = &record.code else {
            return false;
        };
        unseal_code(&self.seal_key, digest, &code_rec.sealed_code)
            .is_ok_and(|stored| bool::from(stored.as_bytes().ct_eq(code.as_bytes())))
    }

    pub fn issue_with_code(
        &mut self,
        digest: String,
        expires: i64,
        now: i64,
    ) -> Result<String, RpcError> {
        let digit = self.pick_digit(now)?;
        let code = invite_code_with_digit(digit)?;
        let seq = self
            .records
            .values()
            .filter_map(|record| record.code.as_ref().map(|code| code.seq))
            .max()
            .unwrap_or(0)
            .saturating_add(1);
        let sealed_code = seal_code(&self.seal_key, &digest, &code);
        self.update(|records| {
            records.insert(
                digest,
                Record {
                    expires,
                    used: false,
                    endpoint: None,
                    pending: None,
                    cancelled: false,
                    code: Some(CodeRecord {
                        digit,
                        seq,
                        sealed_code,
                        attempts: 0,
                    }),
                },
            );
        })?;
        Ok(code)
    }

    fn pick_digit(&self, now: i64) -> Result<u8, RpcError> {
        let mut active = BTreeSet::new();
        let mut advertised = BTreeSet::new();
        for digit in 0..=9 {
            if let Some((_, record)) = self.latest_for_digit(digit) {
                if record.is_active(now) {
                    active.insert(digit);
                }
                if record.should_advertise(now) {
                    advertised.insert(digit);
                }
            }
        }
        let free: Vec<u8> = (0..=9).filter(|d| !advertised.contains(d)).collect();
        let pool: Vec<u8> = if !free.is_empty() {
            free
        } else {
            (0..=9).filter(|d| !active.contains(d)).collect()
        };
        if pool.is_empty() {
            return Err(unavailable("all Invite code nameplates are in use"));
        }
        let idx = random_below(pool.len() as u32)?;
        Ok(pool[idx as usize])
    }

    fn latest_for_digit(&self, digit: u8) -> Option<(&str, &Record)> {
        self.records
            .iter()
            .filter(|(_, record)| record.code.as_ref().is_some_and(|c| c.digit == digit))
            .max_by_key(|(_, record)| record.code.as_ref().map_or(0, |c| c.seq))
            .map(|(digest, record)| (digest.as_str(), record))
    }

    pub fn check_claim(&self, digest: &str, id: EndpointId, now: i64) -> Result<(), RpcError> {
        let record = self.records.get(digest).ok_or_else(unreachable)?;
        Self::validate_record_claim(record, id, now)
    }

    fn validate_record_claim(record: &Record, id: EndpointId, now: i64) -> Result<(), RpcError> {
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

    pub fn begin_code_attempt(
        &mut self,
        digit: u8,
        joiner_id: EndpointId,
        now: i64,
    ) -> Result<(String, SecretCode), RpcError> {
        let Some((digest, record)) = self.latest_for_digit(digit) else {
            return Err(unreachable());
        };
        let digest = digest.to_owned();
        if record.used || record.cancelled {
            return Err(used());
        }
        Self::validate_record_claim(record, joiner_id, now)?;
        let code_rec = record.code.as_ref().ok_or_else(unreachable)?;
        if code_rec.attempts >= CODE_ATTEMPTS {
            self.finish_code_attempt(&digest, false)?;
            return Err(used());
        }
        let code = unseal_code(&self.seal_key, &digest, &code_rec.sealed_code)?;
        self.update(|records| {
            if let Some(record) = records.get_mut(&digest)
                && let Some(code_rec) = record.code.as_mut()
            {
                code_rec.attempts = code_rec.attempts.saturating_add(1);
            }
        })?;
        Ok((digest, code))
    }

    pub fn finish_code_attempt(&mut self, digest: &str, matched: bool) -> Result<(), RpcError> {
        if !matched {
            if let Some(record) = self.records.get_mut(digest)
                && !record.used
                && record
                    .code
                    .as_ref()
                    .is_some_and(|code| code.attempts >= CODE_ATTEMPTS)
            {
                // Keep the fence even if the atomic write fails. The durable reservation
                // also lets reload complete the cancellation before restoring claims.
                record.cancel();
                return self.update(|_| {}).map_err(|_| storage_failure());
            }
            return Ok(());
        }
        self.update(|records| {
            if let Some(code_rec) = records
                .get_mut(digest)
                .and_then(|record| record.code.as_mut())
            {
                code_rec.attempts = code_rec.attempts.saturating_sub(1);
            }
        })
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

    /// Keep the tombstones so old links and codes continue to report the authoritative reason.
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

#[derive(Serialize, Deserialize)]
struct CodeStart {
    digit: u8,
    spake_msg: Vec<u8>,
}

#[derive(Serialize, Deserialize)]
struct CodeChallenge {
    spake_msg: Vec<u8>,
}

#[derive(Serialize, Deserialize)]
struct CodeConfirm {
    mac: [u8; 32],
}

#[derive(Serialize, Deserialize)]
struct CodeConfirmed {
    mac: [u8; 32],
}

pub(super) fn contains_secret_bytes<'a>(
    fields: impl IntoIterator<Item = &'a str>,
    secret: &[u8],
) -> bool {
    if secret.is_empty() {
        return false;
    }
    let base32 = BASE32_NOPAD.encode(secret).to_ascii_lowercase();
    let hex = HEXLOWER.encode(secret);
    let utf8 = std::str::from_utf8(secret)
        .ok()
        .map(str::to_ascii_lowercase);
    fields.into_iter().any(|text| {
        let lower = text.to_ascii_lowercase();
        lower.contains(&base32)
            || lower.contains(&hex)
            || utf8.as_ref().is_some_and(|plain| lower.contains(plain))
    })
}

impl Identity {
    fn contains_secret(&self, secret: &[u8]) -> bool {
        let relay = self.address.relay_url.as_ref().map(ToString::to_string);
        contains_secret_bytes(
            [self.hello.so_version.as_str(), self.hello.name.as_str()]
                .into_iter()
                .chain(relay.as_deref()),
            secret,
        )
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

fn random_below(bound: u32) -> Result<u32, RpcError> {
    if bound <= 1 {
        return Ok(0);
    }
    let limit = u32::MAX - (u32::MAX % bound);
    loop {
        let candidate = getrandom::u32().map_err(|_| unavailable("could not generate Invite"))?;
        if candidate < limit {
            return Ok(candidate % bound);
        }
    }
}

fn invite_code_with_digit(digit: u8) -> Result<String, RpcError> {
    let indices = getrandom::u32().map_err(|_| unavailable("could not generate Invite code"))?;
    let words = bip39::Language::English.word_list();
    Ok(format!(
        "{digit}-{}-{}",
        words[(indices & 2047) as usize],
        words[((indices >> 11) & 2047) as usize]
    ))
}

fn parse_digit(code: &str) -> Option<u8> {
    is_invite_code(code)
        .then(|| code.as_bytes().first().map(|b| b - b'0'))
        .flatten()
}

pub(super) fn hmac_sha256(key: &[u8], parts: &[&[u8]]) -> [u8; 32] {
    let mut mac =
        Hmac::<sha2_0_10::Sha256>::new_from_slice(key).expect("HMAC accepts keys of any length");
    for part in parts {
        mac.update(part);
    }
    mac.finalize().into_bytes().into()
}

fn code_mask_xor(seal_key: &[u8; 32], digest: &str, input: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(input.len());
    for (block_idx, chunk) in input.chunks(32).enumerate() {
        let mut hasher = Sha256::new();
        hasher.update(b"so-invite-code-mask-v1");
        hasher.update(seal_key);
        hasher.update(digest.as_bytes());
        hasher.update(u32::try_from(block_idx).unwrap_or(u32::MAX).to_le_bytes());
        let pad = hasher.finalize();
        for (byte, mask) in chunk.iter().zip(pad.iter()) {
            out.push(byte ^ mask);
        }
    }
    out
}

fn seal_code(seal_key: &[u8; 32], digest: &str, code: &str) -> String {
    let ct = code_mask_xor(seal_key, digest, code.as_bytes());
    let tag = hmac_sha256(
        seal_key,
        &[b"so-invite-code-tag-v1", digest.as_bytes(), &ct],
    );
    let mut blob = Vec::with_capacity(16 + ct.len());
    blob.extend_from_slice(&tag[..16]);
    blob.extend_from_slice(&ct);
    BASE32_NOPAD.encode(&blob)
}

fn unseal_code(seal_key: &[u8; 32], digest: &str, sealed: &str) -> Result<SecretCode, RpcError> {
    let blob = BASE32_NOPAD
        .decode(sealed.as_bytes())
        .map_err(|_| unavailable("corrupt Invite record"))?;
    if blob.len() < 16 {
        return Err(unavailable("corrupt Invite record"));
    }
    let (tag, ct) = blob.split_at(16);
    let expected = hmac_sha256(seal_key, &[b"so-invite-code-tag-v1", digest.as_bytes(), ct]);
    if !bool::from(tag.ct_eq(&expected[..16])) {
        return Err(unavailable("corrupt Invite record"));
    }
    let mut plain = code_mask_xor(seal_key, digest, ct);
    let code = String::from_utf8(std::mem::take(&mut plain))
        .map_err(|_| unavailable("corrupt Invite record"))?;
    Ok(SecretCode::from_string(code))
}

fn spake_identities(joiner: EndpointId, inviter: EndpointId) -> (SpakeIdentity, SpakeIdentity) {
    let mut id_a = Vec::with_capacity(SPAKE_JOINER_DOMAIN.len() + 32);
    id_a.extend_from_slice(SPAKE_JOINER_DOMAIN);
    id_a.extend_from_slice(joiner.as_bytes());

    let mut id_b = Vec::with_capacity(SPAKE_INVITER_DOMAIN.len() + 32);
    id_b.extend_from_slice(SPAKE_INVITER_DOMAIN);
    id_b.extend_from_slice(inviter.as_bytes());

    (SpakeIdentity::new(&id_a), SpakeIdentity::new(&id_b))
}

fn confirm_mac(key: &SpakeKey, msg_a: &[u8], msg_b: &[u8]) -> [u8; 32] {
    hmac_sha256(&key.0, &[msg_a, msg_b])
}

impl Mesh {
    pub(super) async fn invite(&self) -> Result<MeshInviteResult, RpcError> {
        self.issue_invite(VALID_SECONDS).await
    }

    pub(super) async fn issue_invite(&self, ttl: i64) -> Result<MeshInviteResult, RpcError> {
        let address = self.address().await;
        let mut secret = [0u8; 16];
        getrandom::fill(&mut secret).map_err(|_| unavailable("could not generate Invite"))?;
        let (expires, code) = self.members.issue_with_code(digest(&secret), ttl).await?;
        self.refresh_discovery().await;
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
        let deadline = Instant::now() + self.handshake_timeout();
        let (mut wire, first) = timeout_at(deadline, async {
            let mut wire = Wire::accept(conn).await?;
            let mut first = [0u8; 16];
            wire.recv
                .read_exact(&mut first)
                .await
                .map_err(|_| unreachable())?;
            Ok::<_, RpcError>((wire, first))
        })
        .await
        .map_err(|_| unreachable())??;
        if &first == CODE_MAGIC {
            return self.accept_code_invite(conn, wire, deadline).await;
        }
        let remote: Identity = timeout_at(deadline, wire.read(HANDSHAKE_BYTES))
            .await
            .map_err(|_| unreachable())??;
        self.finish_accept_invite(conn, wire, deadline, digest(&first), remote, &[])
            .await
    }

    async fn accept_code_invite(
        &self,
        conn: &Connection,
        mut wire: Wire,
        deadline: Instant,
    ) -> Result<(), RpcError> {
        let start: CodeStart = timeout_at(deadline, wire.read(HANDSHAKE_BYTES))
            .await
            .map_err(|_| unreachable())??;
        if start.digit > 9 {
            let _ = timeout_at(deadline, async {
                let sent = wire
                    .reply(json!(1), Err(invalid("invalid Invite code")))
                    .await;
                wire.finish().await;
                sent
            })
            .await;
            conn.close(0u32.into(), b"Invite rejected");
            return Err(invalid("invalid Invite code"));
        }

        // Reserve attempts before issuing a challenge. Serialize each nameplate so a
        // fourth connection cannot cancel it while an earlier confirmation is in flight.
        let _attempt = timeout_at(
            deadline,
            self.code_attempts[usize::from(start.digit)].lock(),
        )
        .await
        .map_err(|_| unreachable())?;
        let (digest, code) = match self
            .members
            .begin_code_attempt(start.digit, conn.remote_id())
            .await
        {
            Ok(attempt) => attempt,
            Err(err) => {
                sleep(BAD_PROOF_DELAY).await;
                let _ = timeout_at(deadline, async {
                    let sent = wire.reply(json!(1), Err(remote_error(err))).await;
                    wire.finish().await;
                    sent
                })
                .await;
                conn.close(0u32.into(), b"Invite rejected");
                return Ok(());
            }
        };

        let (id_a, id_b) = spake_identities(conn.remote_id(), self.endpoint.id());
        let (spake, msg_b) =
            Spake2::<Ed25519Group>::start_b(&Password::new(code.as_bytes()), &id_a, &id_b);

        let keys = if start.spake_msg.len() == 33 {
            spake
                .finish(&start.spake_msg)
                .ok()
                .and_then(|bytes| ConfirmationKeys::derive(bytes).ok())
        } else {
            None
        };
        let Some(keys) = keys else {
            return self
                .reject_code_attempt(conn, wire, deadline, &digest, code_mismatch())
                .await;
        };

        let confirmation = timeout_at(deadline, async {
            wire.reply(
                json!(1),
                Ok(json!(CodeChallenge {
                    spake_msg: msg_b.clone(),
                })),
            )
            .await?;
            wire.read::<CodeConfirm>(HANDSHAKE_BYTES).await
        })
        .await;
        let confirm = match confirmation {
            Ok(Ok(confirm)) => confirm,
            _ => {
                return self
                    .reject_code_attempt(conn, wire, deadline, &digest, unreachable())
                    .await;
            }
        };

        let expected_joiner = confirm_mac(&keys.joiner, &start.spake_msg, &msg_b);
        if !bool::from(confirm.mac.ct_eq(&expected_joiner)) {
            return self
                .reject_code_attempt(conn, wire, deadline, &digest, code_mismatch())
                .await;
        }

        self.members.finish_code_attempt(&digest, true).await?;
        let inviter_mac = confirm_mac(&keys.inviter, &start.spake_msg, &msg_b);
        timeout_at(
            deadline,
            wire.reply(json!(1), Ok(json!(CodeConfirmed { mac: inviter_mac }))),
        )
        .await
        .map_err(|_| unreachable())??;

        let remote: Identity = timeout_at(deadline, wire.read(HANDSHAKE_BYTES))
            .await
            .map_err(|_| unreachable())??;
        let secrets = keys.secrets(code.as_bytes());
        self.finish_accept_invite(conn, wire, deadline, digest, remote, &secrets)
            .await
    }

    async fn reject_code_attempt(
        &self,
        conn: &Connection,
        mut wire: Wire,
        deadline: Instant,
        digest: &str,
        reason: RpcError,
    ) -> Result<(), RpcError> {
        let proof_mismatch = reason.code == CODE_MISMATCH;
        let err = self
            .members
            .finish_code_attempt(digest, false)
            .await
            .err()
            .unwrap_or(reason);
        self.refresh_discovery().await;
        let _ = timeout_at(deadline, async {
            if proof_mismatch {
                sleep(BAD_PROOF_DELAY).await;
            }
            let sent = wire.reply(json!(1), Err(err.clone())).await;
            wire.finish().await;
            sent
        })
        .await;
        conn.close(0u32.into(), b"Invite failed");
        Err(err)
    }

    async fn finish_accept_invite(
        &self,
        conn: &Connection,
        mut wire: Wire,
        deadline: Instant,
        digest: String,
        remote: Identity,
        code_secrets: &[&[u8]],
    ) -> Result<(), RpcError> {
        let local = self.hello();
        let leaked = code_secrets
            .iter()
            .any(|secret| remote.contains_secret(secret));
        let mismatch =
            remote.hello.proto != local.proto && remote.address.endpoint_id == conn.remote_id();
        let result = if leaked {
            Err(unreachable())
        } else {
            match remote.member(&local, conn, true) {
                Ok(member) => {
                    self.members
                        .claim(digest, conn.remote_id(), Some(member), local.name.clone())
                        .await
                }
                Err(err) if mismatch && err.message.starts_with("peer_version_mismatch") => {
                    self.members
                        .claim(digest, conn.remote_id(), None, local.name.clone())
                        .await
                }
                Err(err) => Err(err),
            }
        };
        self.refresh_discovery().await;
        if result.is_err() {
            sleep(BAD_PROOF_DELAY).await;
        }
        // Return typed identity for a genuine version mismatch. The joiner builds
        // its own message. Incompatible identities cannot create a pending entry.
        let reply = match result {
            Ok(()) => Ok(json!(Identity {
                hello: local,
                address: if code_secrets.is_empty() {
                    self.address().await
                } else {
                    self.current_address()
                },
            })),
            Err(error) => Err(remote_error(error)),
        };
        timeout_at(deadline, async {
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
        if remote.contains_secret(&ticket.secret) {
            return Err(unreachable());
        }
        remote.member(local, &conn, false)
    }

    async fn exchange_code_invite(
        &self,
        address: &Address,
        code: &str,
        local: &Hello,
        deadline: Instant,
        confirmations_left: &mut u8,
    ) -> Result<(Member, ConfirmationKeys), CodeExchangeError> {
        let digit = parse_digit(code).ok_or_else(|| invalid("invalid Invite code"))?;
        let conn = timeout_at(
            deadline,
            self.endpoint
                .connect(self.dial_address(address), INVITE_ALPN),
        )
        .await
        .map_err(|_| unreachable())?
        .map_err(|_| unreachable())?;

        let mut authenticated = false;
        let result = timeout_at(deadline, async {
            let mut stream = Wire::open(&conn).await?;
            stream
                .send
                .write_all(CODE_MAGIC)
                .await
                .map_err(|_| unreachable())?;

            let (id_a, id_b) = spake_identities(self.endpoint.id(), conn.remote_id());
            let (spake, msg_a) =
                Spake2::<Ed25519Group>::start_a(&Password::new(code.as_bytes()), &id_a, &id_b);

            stream
                .write(&CodeStart {
                    digit,
                    spake_msg: msg_a.clone(),
                })
                .await?;
            let challenge: CodeChallenge =
                stream.result_with(HANDSHAKE_BYTES, remote_error).await?;
            if challenge.spake_msg.len() != 33 {
                return Err(unreachable());
            }
            let output = spake
                .finish(&challenge.spake_msg)
                .map_err(|_| unreachable())?;
            let keys = ConfirmationKeys::derive(output)?;

            let joiner_mac = confirm_mac(&keys.joiner, &msg_a, &challenge.spake_msg);
            // A partial write may reach the candidate, so spend the attempt before sending.
            *confirmations_left = confirmations_left.checked_sub(1).ok_or_else(unreachable)?;
            stream.write(&CodeConfirm { mac: joiner_mac }).await?;
            let confirmed: CodeConfirmed =
                stream.result_with(HANDSHAKE_BYTES, remote_error).await?;
            let expected_inviter = confirm_mac(&keys.inviter, &msg_a, &challenge.spake_msg);
            if !bool::from(confirmed.mac.ct_eq(&expected_inviter)) {
                return Err(code_mismatch());
            }

            authenticated = true;
            // Keys are mutually confirmed before sending any machine identity.
            stream
                .write(&Identity {
                    hello: local.clone(),
                    address: self.current_address(),
                })
                .await?;
            let remote: Identity = stream.result_with(HANDSHAKE_BYTES, remote_error).await?;
            if keys
                .secrets(code.as_bytes())
                .iter()
                .any(|secret| remote.contains_secret(secret))
            {
                return Err(unreachable());
            }
            let member = remote.member(local, &conn, false)?;
            Ok((member, keys))
        })
        .await
        .unwrap_or_else(|_| Err(unreachable()));
        conn.close(0u32.into(), b"Invite finished");
        result.map_err(|error| CodeExchangeError {
            error,
            authenticated,
        })
    }

    async fn prepare_join_hello(&self, name: Option<&str>) -> Result<Hello, RpcError> {
        let mut local = self.hello();
        if let Some(name) = name {
            if name != local.name {
                let _ = self.members.expire_pending().await;
                if !self.members.list().is_empty() || self.members.has_pending() {
                    return Err(invalid("cannot rename a Machine with existing members"));
                }
            }
            local.name = name.to_owned();
        }
        Ok(local)
    }

    async fn complete_join(
        &self,
        state: &SupervisorState,
        member: Member,
        local: Hello,
        name: Option<String>,
        secrets: &[&[u8]],
    ) -> Result<String, RpcError> {
        let id = member.address.endpoint_id;
        let address = member.address.clone();
        let inviter = member.name.clone();
        self.members.add_member(member, local.name.clone()).await?;

        let result = async {
            let conn = self.dial_peer_as(&address, &local, secrets).await?;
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

    pub(super) async fn join(
        &self,
        state: &SupervisorState,
        ticket: Ticket,
        name: Option<String>,
    ) -> Result<String, RpcError> {
        if ticket.address.endpoint_id == self.endpoint.id() {
            return Err(invalid("cannot join this Machine's own Invite"));
        }
        let local = self.prepare_join_hello(name.as_deref()).await?;
        let member = timeout(
            self.handshake_timeout(),
            self.exchange_invite(&ticket, &local),
        )
        .await
        .map_err(|_| unreachable())??;
        self.complete_join(state, member, local, name, &[&ticket.secret])
            .await
    }

    #[cfg(test)]
    pub(super) async fn join_code(
        &self,
        state: &SupervisorState,
        code: String,
        name: Option<String>,
    ) -> Result<String, RpcError> {
        self.join_code_until(state, code, name, Instant::now() + self.discovery_timeout())
            .await
    }

    pub(super) async fn join_code_until(
        &self,
        state: &SupervisorState,
        code: String,
        name: Option<String>,
        operation_deadline: Instant,
    ) -> Result<String, RpcError> {
        let digit = parse_digit(&code).ok_or_else(|| invalid("invalid Invite code"))?;
        let deadline = (Instant::now() + self.discovery_timeout()).min(operation_deadline);
        if Instant::now() >= deadline {
            return Err(unreachable());
        }
        if self.members.owns_code(&code).await {
            return Err(invalid("cannot join this Machine's own Invite"));
        }
        let local = self.prepare_join_hello(name.as_deref()).await?;
        let mut tried = HashSet::new();
        let mut advisory_error = None;
        let mut confirmations_left = CODE_ATTEMPTS;

        while confirmations_left > 0 && Instant::now() < deadline {
            let candidates = self
                .discovery
                .next_candidates(digit, &tried, self.direct_only, deadline)
                .await;
            if candidates.is_empty() {
                break;
            }
            let total = candidates.len();
            for (idx, address) in candidates.into_iter().enumerate() {
                let now = Instant::now();
                let remaining = deadline.saturating_duration_since(now);
                if remaining.is_zero() || confirmations_left == 0 {
                    break;
                }
                let slots = (total - idx) as u32;
                let slice = (remaining / slots)
                    .clamp(Duration::from_millis(250), CANDIDATE_TIMEOUT)
                    .min(remaining);
                tried.insert(address.endpoint_id);
                match self
                    .exchange_code_invite(
                        &address,
                        &code,
                        &local,
                        now + slice,
                        &mut confirmations_left,
                    )
                    .await
                {
                    Ok((member, keys)) => {
                        let secrets = keys.secrets(code.as_bytes());
                        return self
                            .complete_join(state, member, local, name, &secrets)
                            .await;
                    }
                    Err(err) if err.authenticated => return Err(err.error),
                    Err(err) if err.error.message != "unreachable" => {
                        advisory_error = Some(err.error);
                    }
                    Err(_) => {}
                }
            }
        }
        Err(advisory_error.unwrap_or_else(unreachable))
    }
}
