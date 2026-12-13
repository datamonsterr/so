//! Moving an account's login from its Holder to another Machine (SPEC 22.5).
//!
//! The Holder locks the account, sends the auth files to the target over the authenticated
//! Peer channel, and only after the target has written them and acknowledged appends the
//! claim with `epoch + 1`. Every failure before the claim leaves the Holder with its files.
//! The Holder's projection of the claim deletes its copy (fencing).

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use data_encoding::BASE64;
use iroh::EndpointId;
use iroh::endpoint::Connection;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use so_accounts::HostEnv;
use so_accounts::auth_files::{self, AuthFile};
use so_core::proto::{
    CAP_EXCEEDED, INVALID_PARAMS, METHOD_PEER_ACCOUNT_ABORT, METHOD_PEER_ACCOUNT_ACCEPT,
    METHOD_PEER_ACCOUNT_RELEASE, MeshAccountMove, MeshAccountMoveResult, NOT_FOUND, Request,
    RpcError, UNAVAILABLE,
};
use so_core::{AccountFile, Harness, Paths};
use tokio::time::timeout;

use super::peer::{HANDSHAKE_BYTES, Wire, call};
use super::{Mesh, invalid, unavailable};
use crate::SupervisorState;
use crate::services::accounts::host;

/// How long a Holder waits for the target to write the files and acknowledge.
const TRANSFER_TIMEOUT: Duration = Duration::from_secs(15);
/// How long the Machine that asked waits for the Holder to finish the whole move.
const RELEASE_TIMEOUT: Duration = Duration::from_secs(45);
/// Bound the reachability probe before requesting an authenticated handoff.
const REACHABLE_PROBE: Duration = Duration::from_secs(3);
const MOVES_DIR: &str = "mesh/moves";

// Fixed error messages: they are the codes of the wire protocol.
fn coded(code: i64, message: &'static str) -> RpcError {
    RpcError::new(code, message)
}
pub(super) fn account_busy() -> RpcError {
    coded(CAP_EXCEEDED, "account_busy")
}
pub(super) fn move_in_progress() -> RpcError {
    coded(CAP_EXCEEDED, "move_in_progress")
}
pub(super) fn not_holder() -> RpcError {
    coded(INVALID_PARAMS, "not_holder")
}
pub(super) fn stale_epoch() -> RpcError {
    coded(INVALID_PARAMS, "stale_epoch")
}
pub(super) fn machine_not_found() -> RpcError {
    coded(NOT_FOUND, "machine_not_found")
}
fn already_holder() -> RpcError {
    coded(INVALID_PARAMS, "already_holder")
}
fn holder_reachable() -> RpcError {
    coded(INVALID_PARAMS, "holder_reachable")
}
fn holder_unreachable() -> RpcError {
    coded(UNAVAILABLE, "holder_unreachable")
}
pub(super) fn fencing_required() -> RpcError {
    coded(UNAVAILABLE, "fencing_required")
}
fn target_unreachable() -> RpcError {
    coded(UNAVAILABLE, "target_unreachable")
}
pub(super) fn fence_pending() -> RpcError {
    coded(UNAVAILABLE, "fence_pending")
}
fn outcome_unknown() -> RpcError {
    coded(UNAVAILABLE, "outcome_unknown")
}
fn epoch_limit() -> RpcError {
    coded(INVALID_PARAMS, "epoch_limit")
}
fn not_signed_in() -> RpcError {
    coded(INVALID_PARAMS, "not_signed_in")
}
fn transfer_failed() -> RpcError {
    coded(UNAVAILABLE, "transfer_failed")
}
fn storage() -> RpcError {
    unavailable("mesh_account_storage_failure")
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReleaseParams {
    account: String,
    target: EndpointId,
    epoch: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct AbortParams {
    account: String,
    epoch: u64,
}

/// The transfer request. `data` is secret: `Debug` never shows it.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct AcceptParams {
    account: String,
    /// Require the receiver to understand the signed proof before it accepts the login.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    verified_fencing: bool,
    /// The epoch the claim will carry.
    epoch: u64,
    files: Vec<WireFile>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct WireFile {
    path: String,
    data: String,
}

impl std::fmt::Debug for AcceptParams {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AcceptParams")
            .field("account", &self.account)
            .field("epoch", &self.epoch)
            .field(
                "files",
                &self.files.iter().map(|f| &f.path).collect::<Vec<_>>(),
            )
            .finish()
    }
}

/// Accounts with a move in progress on this Machine, as source or as target.
#[derive(Clone, Default)]
pub(super) struct Moves(Arc<Mutex<BTreeSet<String>>>);

pub(super) struct MoveGuard {
    moves: Moves,
    name: String,
}

impl Moves {
    fn begin(&self, name: &str) -> Result<MoveGuard, RpcError> {
        let mut active = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if !active.insert(name.to_owned()) {
            return Err(move_in_progress());
        }
        Ok(MoveGuard {
            moves: self.clone(),
            name: name.to_owned(),
        })
    }
}

impl Drop for MoveGuard {
    fn drop(&mut self) {
        self.moves
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.name);
    }
}

#[cfg(test)]
impl Moves {
    pub(super) fn try_begin(&self, name: &str) -> Result<MoveGuard, RpcError> {
        self.begin(name)
    }
}

// ----- Files this Machine keeps about a move -----

fn marker(paths: &Paths, name: &str) -> PathBuf {
    paths
        .config_dir
        .join(MOVES_DIR)
        .join(format!("{name}.incoming"))
}

fn incoming_home(host: &HostEnv, name: &str) -> so_accounts::Result<PathBuf> {
    // The home an account gets on the Machine that becomes its Holder (SPEC 22.5).
    host.expand(&format!("~/.{name}"))
}

/// The epoch of a delivered copy and the Holder that delivered it; `None` when there is no
/// marker. A marker that cannot be read or parsed (or an old one) has epoch 0 and no
/// deliverer, so it never matches a claim and its copy is discarded.
fn read_marker(paths: &Paths, name: &str) -> Option<(u64, Option<EndpointId>)> {
    let text = match std::fs::read_to_string(marker(paths, name)) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return None,
        Err(_) => return Some((0, None)),
    };
    let mut parts = text.split_whitespace();
    let Some(epoch) = parts.next().and_then(|epoch| epoch.parse().ok()) else {
        return Some((0, None));
    };
    Some((epoch, parts.next().and_then(|id| id.parse().ok())))
}

/// Deletes the copy a move delivered, but only when a marker says there is one: a login in
/// the same home that no move delivered is not ours to delete.
fn discard_copy(
    paths: &Paths,
    host: &HostEnv,
    name: &str,
    harness: Harness,
) -> so_accounts::Result<()> {
    if read_marker(paths, name).is_none() {
        return Ok(());
    }
    auth_files::remove(&incoming_home(host, name)?, harness)?;
    remove_marker(paths, name).map_err(|e| so_accounts::AccountsError::io(marker(paths, name), e))
}

fn remove_marker(paths: &Paths, name: &str) -> std::io::Result<()> {
    match std::fs::remove_file(marker(paths, name)) {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => Err(error),
        _ => Ok(()),
    }
}

/// The account is now claimed for this Machine. The delivered copy stays only if the Holder
/// that delivered it wrote this claim. An unrelated copy may hold a token the old Holder
/// has since rotated, so it is deleted.
pub(super) fn finish_incoming(
    paths: &Paths,
    host: &HostEnv,
    name: &str,
    harness: Harness,
    epoch: u64,
    author: Option<EndpointId>,
) -> so_accounts::Result<()> {
    let Some((delivered, deliverer)) = read_marker(paths, name) else {
        return Ok(());
    };
    if delivered != epoch || deliverer.is_none() || deliverer != author {
        auth_files::remove(&incoming_home(host, name)?, harness)?;
    }
    remove_marker(paths, name).map_err(|e| so_accounts::AccountsError::io(marker(paths, name), e))
}

/// A copy delivered by a move that the log never claimed for this Machine is deleted once
/// a claim at that epoch or later names another Holder.
pub(super) fn drop_unclaimed_copy(
    paths: &Paths,
    host: &HostEnv,
    name: &str,
    harness: Harness,
    current_epoch: u64,
) -> so_accounts::Result<()> {
    let Some((delivered, _)) = read_marker(paths, name) else {
        return Ok(());
    };
    if current_epoch >= delivered {
        auth_files::remove(&incoming_home(host, name)?, harness)?;
        remove_marker(paths, name)
            .map_err(|e| so_accounts::AccountsError::io(marker(paths, name), e))?;
    }
    Ok(())
}

/// Ends interrupted moves for accounts this Machine still holds. A stale or unproven
/// projection must remain locked while it is brought up to date.
pub(super) fn recover(paths: &Paths, may_unlock: impl Fn(&AccountFile) -> bool) {
    let host = HostEnv::detect().ok();
    let Ok(files) = AccountFile::files(paths) else {
        return;
    };
    for file in files {
        let Some(mut account) = super::members::read_local_account(&file) else {
            continue;
        };
        if account.mesh_moving.is_some() && may_unlock(&account) {
            account.mesh_moving = None;
            if account.save(paths).is_err() {
                tracing::warn!(account = %account.name, "could not unlock an account after a restart");
            }
        }
        if let Some(host) = &host {
            if account.held_here == Some(true)
                && let Ok(home) = host.expand(&account.home)
            {
                let _ = auth_files::clean_temp(&home, account.harness);
            }
            if read_marker(paths, &account.name).is_some()
                && let Ok(home) = incoming_home(host, &account.name)
            {
                let _ = auth_files::clean_temp(&home, account.harness);
            }
        }
    }
}

// ----- Idle check -----

fn ensure_idle(state: &SupervisorState, name: &str) -> Result<(), RpcError> {
    state
        .store
        .reap_dead_interactive_sessions()
        .map_err(|_| storage())?;
    let runs = state
        .store
        .count_active_runs_by_account(name)
        .map_err(|_| storage())?;
    let sessions = state
        .store
        .count_active_interactive_sessions_by_account(name)
        .map_err(|_| storage())?;
    if runs > 0 || sessions > 0 {
        return Err(account_busy());
    }
    state.logins.ensure_idle(name).map_err(|_| account_busy())
}

fn encode(files: Vec<AuthFile>) -> Vec<WireFile> {
    files
        .into_iter()
        .map(|file| WireFile {
            path: file.path,
            data: BASE64.encode(&file.bytes),
        })
        .collect()
}

fn decode(harness: Harness, files: Vec<WireFile>) -> Result<Vec<AuthFile>, RpcError> {
    // Bound the work before decoding: the base64 text of a file at the limit, plus slack.
    if files.len() > auth_files::auth_file_paths(harness).len()
        || files
            .iter()
            .any(|file| file.data.len() > auth_files::MAX_FILE_BYTES / 3 * 4 + 8)
    {
        return Err(invalid("invalid_transfer"));
    }
    let decoded = files
        .into_iter()
        .map(|file| {
            let bytes = BASE64
                .decode(file.data.as_bytes())
                .map_err(|_| invalid("invalid_transfer"))?;
            Ok(AuthFile {
                path: file.path,
                bytes,
            })
        })
        .collect::<Result<Vec<_>, RpcError>>()?;
    auth_files::validate(harness, &decoded).map_err(|_| invalid("invalid_transfer"))?;
    Ok(decoded)
}

fn connection(mesh: &Mesh, id: EndpointId) -> Option<Connection> {
    mesh.members
        .list()
        .into_iter()
        .find_map(|(member, conn)| (member.address.endpoint_id == id).then_some(conn).flatten())
}

impl Mesh {
    #[cfg(any(test, feature = "test-support"))]
    pub(super) fn move_fault(&self) -> Option<String> {
        let text = std::fs::read_to_string(self.move_fault.as_ref()?).ok()?;
        Some(text.trim().to_owned())
    }

    // ----- The Machine that was asked -----

    /// `so account move`: hands `name` to `machine`, wherever the Holder is.
    pub(super) async fn move_account(
        self: &Arc<Self>,
        state: &Arc<SupervisorState>,
        request: MeshAccountMove,
    ) -> Result<MeshAccountMoveResult, RpcError> {
        let local = self.endpoint.id();
        let snapshot = self.members.account_snapshot(request.name.clone()).await?;
        let target = snapshot
            .names
            .iter()
            .find_map(|(id, name)| (*name == request.machine).then_some(*id))
            .ok_or_else(machine_not_found)?;
        if target == snapshot.holder {
            return Err(already_holder());
        }
        if snapshot.epoch >= super::mesh_log::MAX_EPOCH {
            return Err(epoch_limit());
        }
        if request.force && snapshot.holder != local {
            return Err(if self.holder_answers(snapshot.holder).await {
                holder_reachable()
            } else {
                fencing_required()
            });
        }
        let epoch = if snapshot.holder == local {
            self.release(state, request.name.clone(), target, snapshot.epoch)
                .await?
        } else {
            // A Holder that does not answer fails the move at once, not after its timeout.
            if !self.holder_answers(snapshot.holder).await {
                return Err(holder_unreachable());
            }
            let conn = connection(self, snapshot.holder).ok_or_else(holder_unreachable)?;
            let params = json!(ReleaseParams {
                account: request.name.clone(),
                target,
                epoch: snapshot.epoch,
            });
            let reply: Value = timeout(
                RELEASE_TIMEOUT,
                call(&conn, METHOD_PEER_ACCOUNT_RELEASE, params, HANDSHAKE_BYTES),
            )
            .await
            .map_err(|_| outcome_unknown())?
            // The channel died while the Holder was moving the account: the Holder keeps it.
            .map_err(|error| {
                if error.code == UNAVAILABLE && error.message == "unreachable" {
                    transfer_failed()
                } else {
                    error
                }
            })?;
            reply["epoch"]
                .as_u64()
                .ok_or_else(|| invalid("invalid_reply"))?
        };
        Ok(MeshAccountMoveResult {
            name: request.name,
            machine: request.machine,
            holder_epoch: epoch,
            forced: false,
            login_required: false,
        })
    }

    async fn holder_answers(&self, holder: EndpointId) -> bool {
        let Some(conn) = connection(self, holder) else {
            return false;
        };
        matches!(
            timeout(
                REACHABLE_PROBE,
                call::<Value>(&conn, "peer_ping", json!({}), HANDSHAKE_BYTES)
            )
            .await,
            Ok(Ok(_))
        )
    }

    // ----- The Holder -----

    /// Runs the handoff on the Holder and returns the new epoch.
    async fn release(
        self: &Arc<Self>,
        state: &Arc<SupervisorState>,
        name: String,
        target: EndpointId,
        epoch: u64,
    ) -> Result<u64, RpcError> {
        let local = self.endpoint.id();
        if epoch >= super::mesh_log::MAX_EPOCH {
            return Err(epoch_limit());
        }
        // One handoff per account at a time; a second request fails cleanly.
        let guard = self.moves.begin(&name)?;
        let snapshot = self.members.account_snapshot(name.clone()).await?;
        if snapshot.holder != local {
            return Err(not_holder());
        }
        if snapshot.epoch != epoch {
            return Err(stale_epoch());
        }
        if target == local || !snapshot.names.contains_key(&target) {
            return Err(machine_not_found());
        }
        let conn = connection(self, target).ok_or_else(target_unreachable)?;
        let check = {
            let state = Arc::clone(state);
            let name = name.clone();
            move || ensure_idle(&state, &name)
        };
        let account = self.members.begin_move(name.clone(), check.clone()).await?;
        let result = self
            .hand_over(
                state,
                &name,
                &account,
                snapshot.harness,
                epoch,
                target,
                &conn,
                check,
            )
            .await;
        if result.is_err() {
            self.members.end_move(name).await;
        }
        drop(guard);
        result
    }

    #[allow(clippy::too_many_arguments)]
    async fn hand_over(
        self: &Arc<Self>,
        state: &Arc<SupervisorState>,
        name: &str,
        account: &AccountFile,
        harness: Harness,
        epoch: u64,
        target: EndpointId,
        conn: &Connection,
        check: impl FnOnce() -> Result<(), RpcError> + Send + 'static,
    ) -> Result<u64, RpcError> {
        let home = host(state)?.expand(&account.home).map_err(|_| storage())?;
        let files = tokio::task::spawn_blocking(move || auth_files::collect(&home, harness))
            .await
            .map_err(|_| storage())?
            .map_err(|_| storage())?;
        if files.is_empty() {
            return Err(not_signed_in());
        }
        let params = AcceptParams {
            account: name.to_owned(),
            verified_fencing: true,
            epoch: epoch + 1,
            files: encode(files),
        };
        self.send_accept(conn, &params).await?;
        drop(params);
        #[cfg(any(test, feature = "test-support"))]
        while self.move_fault().as_deref() == Some("hold_after_accept") {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let claimed = self
            .members
            .append_claim(name.to_owned(), epoch, target, check)
            .await;
        if claimed.is_err() {
            // The target holds a copy it must not keep. Best effort: it also drops the copy
            // once any claim at this epoch or later names another Holder.
            let abort = json!(AbortParams {
                account: name.to_owned(),
                epoch: epoch + 1,
            });
            let _ = timeout(
                TRANSFER_TIMEOUT,
                call::<Value>(conn, METHOD_PEER_ACCOUNT_ABORT, abort, HANDSHAKE_BYTES),
            )
            .await;
        }
        claimed
    }

    /// Sends the files and waits for the target's acknowledgement.
    async fn send_accept(&self, conn: &Connection, params: &AcceptParams) -> Result<(), RpcError> {
        let request = Request::new(1, METHOD_PEER_ACCOUNT_ACCEPT, json!(params))
            .map_err(|_| invalid("invalid Peer request"))?;
        let sent = timeout(TRANSFER_TIMEOUT, async {
            let mut wire = Wire::open(conn).await?;
            #[cfg(any(test, feature = "test-support"))]
            while self.move_fault().as_deref() == Some("hold") {
                // Test hook: the transfer waits, lock held, until the fault file changes.
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            #[cfg(any(test, feature = "test-support"))]
            if self.move_fault().as_deref() == Some("mid_transfer") {
                // Test hook: the channel dies with half of the request on the wire.
                let mut bytes = serde_json::to_vec(&request).map_err(|_| transfer_failed())?;
                bytes.truncate(bytes.len() / 2);
                let _ = wire.send.write_all(&bytes).await;
                conn.close(1u32.into(), b"test fault");
                return Err(transfer_failed());
            }
            wire.write(&request).await?;
            let _ = wire.send.finish();
            let _: Value = wire.result_with(HANDSHAKE_BYTES, |error| error).await?;
            Ok::<_, RpcError>(())
        })
        .await;
        match sent {
            Ok(Ok(())) => Ok(()),
            // The target refused for a reason it states: pass it on.
            Ok(Err(error)) if error.code != UNAVAILABLE => Err(error),
            _ => Err(transfer_failed()),
        }
    }

    // ----- Peer calls -----

    /// Serves `account_release`, `account_accept` and `account_abort` from a Peer.
    pub(super) async fn serve_account_move(
        self: &Arc<Self>,
        state: Arc<SupervisorState>,
        conn: Connection,
        mut wire: Wire,
        request: Request,
    ) {
        let id = request.id.clone();
        let caller = conn.remote_id();
        let method = request.method.clone();
        let result = match method.as_str() {
            METHOD_PEER_ACCOUNT_RELEASE => {
                // A move ends even if the asking Machine drops the stream half way.
                let (tx, rx) = tokio::sync::oneshot::channel();
                let mesh = Arc::clone(self);
                let task_state = Arc::clone(&state);
                let params = request.params;
                if !state.mesh.spawn_task(async move {
                    let _ = tx.send(mesh.serve_release(&task_state, params).await);
                }) {
                    Err(unavailable("supervisor shutting down"))
                } else {
                    rx.await
                        .unwrap_or_else(|_| Err(unavailable("move_aborted")))
                }
            }
            METHOD_PEER_ACCOUNT_ABORT => self.serve_abort(&state, caller, request.params).await,
            _ => {
                return self.serve_accept(state, conn, wire, request, caller).await;
            }
        };
        let _ = timeout(super::HANDSHAKE_TIMEOUT, async {
            let _ = wire.reply(id, result).await;
            wire.finish().await;
        })
        .await;
    }

    async fn serve_release(
        self: &Arc<Self>,
        state: &Arc<SupervisorState>,
        params: Value,
    ) -> Result<Value, RpcError> {
        let params: ReleaseParams =
            serde_json::from_value(params).map_err(|_| invalid("mesh_account_invalid"))?;
        let epoch = self
            .release(state, params.account, params.target, params.epoch)
            .await?;
        Ok(json!({ "epoch": epoch }))
    }

    async fn serve_abort(
        self: &Arc<Self>,
        state: &Arc<SupervisorState>,
        caller: EndpointId,
        params: Value,
    ) -> Result<Value, RpcError> {
        let params: AbortParams =
            serde_json::from_value(params).map_err(|_| invalid("mesh_account_invalid"))?;
        let snapshot = self
            .members
            .account_snapshot(params.account.clone())
            .await?;
        // Only the Machine that sent the files may take them back, and only while it is
        // still the Holder: a target that has been claimed keeps its login.
        if snapshot.holder != caller || snapshot.epoch + 1 != params.epoch {
            return Err(not_holder());
        }
        let _guard = self.moves.begin(&params.account)?;
        self.discard_incoming(state, &params.account, snapshot.harness)
            .await?;
        Ok(json!({ "ok": true }))
    }

    async fn discard_incoming(
        &self,
        state: &Arc<SupervisorState>,
        name: &str,
        harness: Harness,
    ) -> Result<(), RpcError> {
        let paths = state.paths.clone();
        let host = host(state)?.clone();
        let name = name.to_owned();
        tokio::task::spawn_blocking(move || {
            let _lock = crate::services::config_write_lock();
            discard_copy(&paths, &host, &name, harness)
        })
        .await
        .map_err(|_| storage())?
        .map_err(|_| storage())
    }

    /// The target: writes the files, replies, and takes them back if the reply fails.
    async fn serve_accept(
        self: &Arc<Self>,
        state: Arc<SupervisorState>,
        conn: Connection,
        mut wire: Wire,
        request: Request,
        caller: EndpointId,
    ) {
        let id = request.id.clone();
        let (result, installed) = match self.accept(&state, caller, request.params).await {
            Ok(installed) => (Ok(json!({ "ok": true })), Some(installed)),
            Err(error) => (Err(error), None),
        };
        #[cfg(any(test, feature = "test-support"))]
        if installed.is_some() && self.move_fault().as_deref() == Some("after_install") {
            // Test hook: the channel dies after the files were written and before the ack.
            conn.close(1u32.into(), b"test fault");
            self.rollback(&state, installed).await;
            return;
        }
        #[cfg(any(test, feature = "test-support"))]
        if installed.is_some() && self.move_fault().as_deref() == Some("ack_lost") {
            // Test hook: the acknowledgement is lost and the delivered copy stays.
            conn.close(1u32.into(), b"test fault");
            return;
        }
        let _ = &conn;
        let replied = timeout(super::HANDSHAKE_TIMEOUT, async {
            let written = wire.reply(id, result).await;
            wire.finish().await;
            written
        })
        .await;
        if !matches!(replied, Ok(Ok(()))) {
            self.rollback(&state, installed).await;
        }
    }

    async fn rollback(&self, state: &Arc<SupervisorState>, installed: Option<(String, Harness)>) {
        if let Some((name, harness)) = installed {
            let _guard = self.moves.begin(&name);
            if self.discard_incoming(state, &name, harness).await.is_err() {
                tracing::warn!("could not remove a login copy after a failed transfer");
            }
        }
    }

    async fn accept(
        self: &Arc<Self>,
        state: &Arc<SupervisorState>,
        caller: EndpointId,
        params: Value,
    ) -> Result<(String, Harness), RpcError> {
        let params: AcceptParams =
            serde_json::from_value(params).map_err(|_| invalid("mesh_account_invalid"))?;
        let _guard = self.moves.begin(&params.account)?;
        let snapshot = self
            .members
            .account_snapshot(params.account.clone())
            .await?;
        // Only the Holder may hand an account over, and only to a Machine that is not it.
        if snapshot.holder != caller || snapshot.holder == self.endpoint.id() {
            return Err(not_holder());
        }
        if snapshot.epoch + 1 != params.epoch {
            return Err(stale_epoch());
        }
        let harness = snapshot.harness;
        let files = decode(harness, params.files)?;
        let paths = state.paths.clone();
        let host = host(state)?.clone();
        let name = params.account;
        let (epoch, installed) = (params.epoch, name.clone());
        // Under the membership lock, so a projection that is still deleting a stale login
        // of this account cannot run between the check and the install.
        self.members
            .deliver(name.clone(), move || {
                let home = incoming_home(&host, &name).map_err(|_| storage())?;
                // Record the copy before it exists, so a crash cannot strand it unnoticed.
                so_core::fsutil::create_private_dirs(&paths.config_dir.join(MOVES_DIR))
                    .map_err(|_| storage())?;
                let note = format!("{epoch} {caller}");
                so_core::fsutil::write_atomic(&marker(&paths, &name), note.as_bytes())
                    .map_err(|_| storage())?;
                if auth_files::install(&home, harness, &files).is_err() {
                    let _ = remove_marker(&paths, &name);
                    return Err(storage());
                }
                Ok(())
            })
            .await?;
        Ok((installed, harness))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_second_move_of_one_account_fails_cleanly_until_the_first_ends() {
        let moves = Moves::default();
        let first = moves.try_begin("codex-acc3").unwrap();
        assert_eq!(
            moves.try_begin("codex-acc3").err().map(|e| e.message),
            Some("move_in_progress".to_owned())
        );
        // Other accounts are not held up.
        let other = moves.try_begin("codex-acc4").unwrap();
        drop(first);
        assert!(moves.try_begin("codex-acc3").is_ok());
        drop(other);
    }

    #[test]
    fn transfer_params_never_show_file_contents() {
        let params = AcceptParams {
            account: "codex-acc3".into(),
            verified_fencing: true,
            epoch: 2,
            files: vec![WireFile {
                path: "auth.json".into(),
                data: BASE64.encode(b"super-secret"),
            }],
        };
        let shown = format!("{params:?}");
        assert!(shown.contains("auth.json") && !shown.contains(&BASE64.encode(b"super-secret")));
    }

    #[test]
    fn a_transfer_outside_the_table_or_over_the_limits_is_refused() {
        let file = |path: &str, bytes: &[u8]| WireFile {
            path: path.into(),
            data: BASE64.encode(bytes),
        };
        for bad in [
            vec![file("../auth.json", b"x")],
            vec![file("/etc/passwd", b"x")],
            vec![file("config.toml", b"x")],
            vec![file("auth.json", b"x"), file("auth.json", b"y")],
            vec![file("auth.json", &vec![0; auth_files::MAX_FILE_BYTES + 1])],
            vec![WireFile {
                path: "auth.json".into(),
                data: "not base64!".into(),
            }],
        ] {
            assert!(decode(Harness::Codex, bad).is_err());
        }
        let good = decode(Harness::Codex, vec![file("auth.json", b"x")]).unwrap();
        assert_eq!(good[0].bytes, b"x");
    }

    #[test]
    fn a_delivered_copy_that_was_never_claimed_is_dropped_once_another_claim_passes_it() {
        let dir = tempfile::tempdir().unwrap();
        let paths = Paths::from_dir(dir.path().join("config"));
        let host = HostEnv {
            home: dir.path().join("home"),
            path_var: None,
            platform: so_core::Platform::current(),
        };
        let home = incoming_home(&host, "codex-acc3").unwrap();
        auth_files::install(
            &home,
            Harness::Codex,
            &[AuthFile {
                path: "auth.json".into(),
                bytes: b"login".to_vec(),
            }],
        )
        .unwrap();
        so_core::fsutil::create_private_dirs(&paths.config_dir.join(MOVES_DIR)).unwrap();
        std::fs::write(marker(&paths, "codex-acc3"), "3").unwrap();
        // The claim for epoch 3 has not arrived: the copy stays.
        drop_unclaimed_copy(&paths, &host, "codex-acc3", Harness::Codex, 2).unwrap();
        assert!(home.join("auth.json").exists());
        // Epoch 3 or later went to another Machine: the copy goes.
        drop_unclaimed_copy(&paths, &host, "codex-acc3", Harness::Codex, 3).unwrap();
        assert!(!home.join("auth.json").exists());
        assert!(read_marker(&paths, "codex-acc3").is_none());
        // Nothing left to do afterwards.
        drop_unclaimed_copy(&paths, &host, "codex-acc3", Harness::Codex, 9).unwrap();
    }

    fn delivered(dir: &std::path::Path) -> (Paths, HostEnv, PathBuf) {
        let paths = Paths::from_dir(dir.join("config"));
        let host = HostEnv {
            home: dir.join("home"),
            path_var: None,
            platform: so_core::Platform::current(),
        };
        let home = incoming_home(&host, "codex-acc3").unwrap();
        auth_files::install(
            &home,
            Harness::Codex,
            &[AuthFile {
                path: "auth.json".into(),
                bytes: b"login".to_vec(),
            }],
        )
        .unwrap();
        so_core::fsutil::create_private_dirs(&paths.config_dir.join(MOVES_DIR)).unwrap();
        (paths, host, home)
    }

    #[test]
    fn an_unreadable_marker_has_no_deliverer_so_its_copy_is_deleted() {
        let me = iroh::SecretKey::generate().public();
        for text in ["", "garbage", "2", "2 not-an-id"] {
            let dir = tempfile::tempdir().unwrap();
            let (paths, host, home) = delivered(dir.path());
            std::fs::write(marker(&paths, "codex-acc3"), text).unwrap();
            // Even a claim at the marker's epoch by "the deliverer" cannot keep it.
            finish_incoming(&paths, &host, "codex-acc3", Harness::Codex, 2, Some(me)).unwrap();
            assert!(!home.join("auth.json").exists(), "{text:?}");
            assert!(read_marker(&paths, "codex-acc3").is_none());
        }
        // A marker that is a directory cannot be read: treated as corrupt, not as absent.
        let dir = tempfile::tempdir().unwrap();
        let (paths, host, home) = delivered(dir.path());
        std::fs::create_dir(marker(&paths, "codex-acc3")).unwrap();
        assert_eq!(read_marker(&paths, "codex-acc3"), Some((0, None)));
        drop_unclaimed_copy(&paths, &host, "codex-acc3", Harness::Codex, 1).ok();
        assert!(!home.join("auth.json").exists());
    }

    #[test]
    fn a_valid_marker_keeps_the_copy_only_for_the_deliverers_claim() {
        let (holder, other) = (
            iroh::SecretKey::generate().public(),
            iroh::SecretKey::generate().public(),
        );
        for (author, epoch, kept) in [(holder, 2, true), (other, 2, false), (holder, 3, false)] {
            let dir = tempfile::tempdir().unwrap();
            let (paths, host, home) = delivered(dir.path());
            std::fs::write(marker(&paths, "codex-acc3"), format!("2 {holder}")).unwrap();
            finish_incoming(
                &paths,
                &host,
                "codex-acc3",
                Harness::Codex,
                epoch,
                Some(author),
            )
            .unwrap();
            assert_eq!(home.join("auth.json").exists(), kept);
        }
    }

    #[test]
    fn discarding_without_a_marker_leaves_a_login_no_move_delivered() {
        let dir = tempfile::tempdir().unwrap();
        let (paths, host, home) = delivered(dir.path());
        discard_copy(&paths, &host, "codex-acc3", Harness::Codex).unwrap();
        assert!(home.join("auth.json").exists());
        std::fs::write(marker(&paths, "codex-acc3"), "2").unwrap();
        discard_copy(&paths, &host, "codex-acc3", Harness::Codex).unwrap();
        assert!(!home.join("auth.json").exists());
    }

    #[test]
    fn restart_unlocks_accounts_and_removes_interrupted_installs() {
        let dir = tempfile::tempdir().unwrap();
        let paths = Paths::from_dir(dir.path().join("config"));
        let mut account = AccountFile::new("codex-acc3", Harness::Codex, "~/.c", "codex").unwrap();
        account.holder = Some("a".into());
        account.held_here = Some(true);
        account.mesh_moving = Some(true);
        account.save(&paths).unwrap();
        recover(&paths, |_| false);
        assert_eq!(
            AccountFile::load(&paths.account_file("codex-acc3"))
                .unwrap()
                .mesh_moving,
            Some(true)
        );
        recover(&paths, |_| true);
        let loaded = AccountFile::load(&paths.account_file("codex-acc3")).unwrap();
        assert_eq!(loaded.mesh_moving, None);
        assert_eq!(loaded.held_here, Some(true));
    }
}
