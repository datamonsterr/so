use super::mesh_log::Field;
use so_core::proto::METHOD_MACHINE_SET;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use iroh::EndpointId;
use serde_json::{Value, json};
use so_core::config::valid_machine_name;
use so_core::proto::{
    INVALID_REQUEST, METHOD_MESH_ACCOUNT, METHOD_MESH_ACCOUNT_MOVE, METHOD_MESH_DISCONNECT,
    METHOD_MESH_INVITE, METHOD_MESH_JOIN, METHOD_MESH_MACHINES, MachineRow, MeshAccountMove,
    MeshAccountMutation, MeshAccountResult, MeshJoinParams, RpcError, is_invite_code,
};
use so_core::{Config, Paths};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot, watch};
use tokio::task::JoinSet;
use tokio::time::{Instant, timeout_at};

use crate::server::{log_join, wait_shutdown};
use crate::{ConnCtx, SupervisorState};

use super::{ActiveMesh, Mesh, Ticket, invalid, member_required, unavailable, unreachable};

const CODE_JOIN_ADMISSION_TIMEOUT: Duration = Duration::from_secs(13);

pub(crate) struct Lifecycle {
    active: Mutex<Option<ActiveMesh>>,
    operations: Arc<Semaphore>,
    startup: watch::Sender<bool>,
    tasks: Mutex<Option<JoinSet<()>>>,
    /// Counts clearings of the Mesh; background tasks of one Mesh end when it changes.
    epoch: watch::Sender<u64>,
    #[cfg(test)]
    pub(crate) peer_waiters: watch::Sender<usize>,
    #[cfg(test)]
    pub(crate) local_waiters: watch::Sender<usize>,
    #[cfg(test)]
    pub(crate) startup_gate: Mutex<Option<Arc<super::TestGate>>>,
    /// Starts this Machine's Mesh in loopback mode, like the `test-support` env hook.
    #[cfg(test)]
    pub(crate) startup_loopback: std::sync::atomic::AtomicBool,
}

impl Default for Lifecycle {
    fn default() -> Self {
        Self {
            active: Mutex::new(None),
            operations: Arc::new(Semaphore::new(1)),
            startup: watch::channel(false).0,
            tasks: Mutex::new(Some(JoinSet::new())),
            epoch: watch::channel(0).0,
            #[cfg(test)]
            peer_waiters: watch::channel(0).0,
            #[cfg(test)]
            local_waiters: watch::channel(0).0,
            #[cfg(test)]
            startup_gate: Mutex::default(),
            #[cfg(test)]
            startup_loopback: Default::default(),
        }
    }
}

impl Lifecycle {
    pub(crate) fn set(&self, active: ActiveMesh) {
        *self.active.lock().unwrap_or_else(|e| e.into_inner()) = Some(active);
    }

    /// Reserves the lifecycle lock before the socket accepts so Mesh RPCs wait for initial startup.
    pub(crate) fn begin_startup(&self) -> Option<OwnedSemaphorePermit> {
        let permit = Arc::clone(&self.operations).try_acquire_owned().ok()?;
        self.startup.send_replace(true);
        Some(permit)
    }

    pub(crate) fn spawn_task(&self, task: impl Future<Output = ()> + Send + 'static) -> bool {
        let mut tasks = self.tasks.lock().unwrap_or_else(|e| e.into_inner());
        let Some(tasks) = tasks.as_mut() else {
            return false;
        };
        while let Some(result) = tasks.try_join_next() {
            log_join("Mesh lifecycle", result);
        }
        tasks.spawn(task);
        true
    }

    /// Closes admission and waits for work that may still write Mesh or config files.
    pub(crate) async fn drain_tasks(&self) {
        let tasks = self.tasks.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(mut tasks) = tasks {
            while let Some(result) = tasks.join_next().await {
                log_join("Mesh lifecycle", result);
            }
        }
    }

    async fn wait_startup(&self) {
        if !*self.startup.borrow() {
            return;
        }
        let mut rx = self.startup.subscribe();
        let _ = rx.wait_for(|starting| !*starting).await;
    }

    pub(crate) fn is_active(&self) -> bool {
        *self.startup.borrow()
            || self
                .active
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .is_some()
    }

    pub(super) fn current(&self) -> Option<Arc<Mesh>> {
        self.active
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .map(|active| Arc::clone(&active.mesh))
    }

    pub(crate) async fn account_mutation(
        &self,
        action: MeshAccountMutation,
        state: Arc<SupervisorState>,
    ) -> Result<Option<MeshAccountResult>, RpcError> {
        let _operation = self
            .operations
            .acquire()
            .await
            .map_err(|_| shutting_down())?;
        match self.current() {
            Some(mesh) => {
                mesh.members
                    .account_mutation(action, mesh.local_member(), state)
                    .await
            }
            None => Ok(None),
        }
    }

    /// Retries adoption of a local account Mesh skipped, after a standalone edit.
    pub(crate) async fn readopt_skipped(&self, name: &str) -> Result<(), RpcError> {
        let _operation = self
            .operations
            .acquire()
            .await
            .map_err(|_| shutting_down())?;
        match self.current() {
            Some(mesh) => mesh.members.readopt_skipped(name.to_owned()).await,
            None => Ok(()),
        }
    }

    #[cfg(test)]
    pub(crate) fn is_operation_locked(&self) -> bool {
        self.operations.available_permits() == 0
    }

    pub(super) fn epoch(&self) -> watch::Receiver<u64> {
        self.epoch.subscribe()
    }

    fn clear(&self) {
        let active = self.active.lock().unwrap_or_else(|e| e.into_inner()).take();
        drop(active);
        // Tasks that served the Mesh just cleared end; the next Mesh starts its own.
        self.epoch.send_modify(|e| *e += 1);
    }
}

pub(crate) async fn handle_local(
    state: &Arc<SupervisorState>,
    ctx: &ConnCtx,
    method: &str,
    params: &Value,
) -> Option<Result<Value, RpcError>> {
    if !matches!(
        method,
        METHOD_MESH_INVITE
            | METHOD_MESH_JOIN
            | METHOD_MESH_MACHINES
            | METHOD_MACHINE_SET
            | METHOD_MESH_DISCONNECT
            | METHOD_MESH_ACCOUNT
            | METHOD_MESH_ACCOUNT_MOVE
    ) {
        return None;
    }
    if !ctx.greeted || (method != METHOD_MESH_MACHINES && !ctx.is_operator()) {
        return Some(Err(RpcError::new(
            INVALID_REQUEST,
            "an Operator connection is required",
        )));
    }
    if matches!(
        method,
        METHOD_MESH_ACCOUNT | METHOD_MESH_ACCOUNT_MOVE | METHOD_MACHINE_SET
    ) && ctx.peer_endpoint().is_some()
    {
        return Some(Err(RpcError::new(
            INVALID_REQUEST,
            "a local Operator connection is required",
        )));
    }
    if method == METHOD_MACHINE_SET {
        return Some(set_machine(state, params).await);
    }
    if method == METHOD_MESH_MACHINES {
        let mut shutdown = state.shutdown_signal();
        tokio::select! {
            _ = wait_shutdown(&mut shutdown) => return Some(Err(shutting_down())),
            _ = ctx.closed() => return Some(Err(unavailable("client disconnected"))),
            _ = state.mesh.wait_startup() => {}
        }
        if *shutdown.borrow() {
            return Some(Err(shutting_down()));
        }
        if let Some(peer_id) = ctx.peer_endpoint()
            && !state
                .mesh
                .current()
                .is_some_and(|mesh| mesh.members.is_member(peer_id))
        {
            return Some(Err(member_required()));
        }
        return Some(machines(state).await);
    }
    // Once admitted, a lifecycle change completes even if the local client leaves.
    let task_state = Arc::clone(state);
    let peer = ctx.peer_endpoint();
    let code_deadline = (method == METHOD_MESH_JOIN
        && params.get("link").is_none_or(Value::is_null)
        && params
            .get("code")
            .and_then(Value::as_str)
            .is_some_and(is_invite_code))
    .then(|| Instant::now() + CODE_JOIN_ADMISSION_TIMEOUT);
    let method = method.to_owned();
    let params = params.clone();
    let (reply, result) = oneshot::channel();
    if !state.mesh.spawn_task(async move {
        let _ = reply.send(local_call(&task_state, peer, &method, &params, code_deadline).await);
    }) {
        return Some(Err(shutting_down()));
    }
    Some(
        result
            .await
            .unwrap_or_else(|_| Err(unavailable("Mesh operation failed"))),
    )
}

fn shutting_down() -> RpcError {
    unavailable("supervisor shutting down")
}

async fn local_call(
    state: &Arc<SupervisorState>,
    peer: Option<EndpointId>,
    method: &str,
    params: &Value,
    code_deadline: Option<Instant>,
) -> Result<Value, RpcError> {
    let mut shutdown = state.shutdown_signal();
    if *shutdown.borrow() {
        return Err(shutting_down());
    }
    #[cfg(test)]
    {
        let waiters = if peer.is_some() {
            &state.mesh.peer_waiters
        } else {
            &state.mesh.local_waiters
        };
        waiters.send_modify(|count| *count += 1);
    }
    let acquire = async {
        tokio::select! {
            _ = wait_shutdown(&mut shutdown) => Err(shutting_down()),
            permit = state.mesh.operations.acquire() => permit.map_err(|_| unreachable()),
        }
    };
    let _operation = match code_deadline {
        Some(deadline) => timeout_at(deadline, acquire)
            .await
            .map_err(|_| unreachable())??,
        None => acquire.await?,
    };
    if *shutdown.borrow() {
        return Err(shutting_down());
    }
    let active = state.mesh.current();
    if let Some(peer_id) = peer
        && !active
            .as_ref()
            .is_some_and(|mesh| mesh.members.is_member(peer_id))
    {
        return Err(member_required());
    }
    match method {
        METHOD_MESH_ACCOUNT => {
            let action: MeshAccountMutation = serde_json::from_value(params.clone())
                .map_err(|_| invalid("mesh_account_invalid"))?;
            let result = match active {
                Some(mesh) => {
                    mesh.members
                        .account_mutation(action, mesh.local_member(), Arc::clone(state))
                        .await?
                }
                None => None,
            };
            serde_json::to_value(result).map_err(|_| unavailable("mesh_account_storage_failure"))
        }
        METHOD_MESH_ACCOUNT_MOVE => {
            let request: MeshAccountMove = serde_json::from_value(params.clone())
                .map_err(|_| invalid("mesh_account_invalid"))?;
            let mesh = active.ok_or_else(|| invalid("Mesh is disabled"))?;
            let result = mesh.move_account(state, request).await?;
            serde_json::to_value(result).map_err(|_| unavailable("mesh_account_storage_failure"))
        }
        METHOD_MESH_INVITE => {
            let mesh = match active {
                Some(mesh) => {
                    enable(&state.paths, None).await?;
                    mesh
                }
                None => {
                    let active = start_mesh(state).await?;
                    enable(&state.paths, None).await?;
                    let mesh = Arc::clone(&active.mesh);
                    bring_up(state, active).await;
                    mesh
                }
            };
            serde_json::to_value(mesh.invite().await?)
                .map_err(|_| unavailable("could not encode Invite"))
        }
        METHOD_MESH_JOIN => {
            let params: MeshJoinParams = serde_json::from_value(params.clone())
                .map_err(|_| invalid("invalid Invite parameters"))?;
            enum JoinTarget {
                Link(Ticket),
                Code(String),
            }
            let target = match (params.link, params.code) {
                (Some(link), None) => JoinTarget::Link(Ticket::parse(&link)?),
                (None, Some(code)) if is_invite_code(&code) => JoinTarget::Code(code),
                (None, Some(_)) => return Err(invalid("invalid Invite code")),
                _ => return Err(invalid("Invite link or code required")),
            };
            if params
                .name
                .as_deref()
                .is_some_and(|name| !valid_machine_name(name))
            {
                return Err(invalid("Machine name must match ^[a-z][a-z0-9-]{0,31}$"));
            }
            let new_mesh = if active.is_none() {
                Some(start_mesh(state).await?)
            } else {
                None
            };
            let mesh = active
                .as_ref()
                .or_else(|| new_mesh.as_ref().map(|mesh| &mesh.mesh))
                .ok_or_else(unreachable)?;
            let name = match target {
                JoinTarget::Link(ticket) => mesh.join(state, ticket, params.name).await?,
                JoinTarget::Code(code) => {
                    mesh.join_code_until(
                        state,
                        code,
                        params.name,
                        code_deadline.ok_or_else(unreachable)?,
                    )
                    .await?
                }
            };
            let skipped_accounts = mesh.members.skipped_accounts();
            if let Some(mesh) = new_mesh {
                bring_up(state, mesh).await;
            }
            let mut result = json!({"name": name});
            if !skipped_accounts.is_empty() {
                result["skipped_accounts"] = json!(skipped_accounts);
            }
            Ok(result)
        }
        METHOD_MESH_DISCONNECT => {
            let name = params
                .get("name")
                .and_then(Value::as_str)
                .ok_or_else(|| invalid("Machine name required"))?;
            let mesh = active.ok_or_else(|| invalid("Mesh is disabled"))?;
            let remote_removed = if name == mesh.hello().name {
                let result = mesh.disconnect_self(state).await;
                state.mesh.clear();
                result?
            } else {
                let member = mesh
                    .members
                    .member_named(name)
                    .ok_or_else(|| invalid("Machine not found"))?;
                mesh.disconnect(&member).await?
            };
            Ok(json!({"name": name, "remote_removed": remote_removed}))
        }
        _ => unreachable!("checked Mesh method"),
    }
}

async fn set_machine(state: &SupervisorState, params: &Value) -> Result<Value, RpcError> {
    if params["field"] == "strategy" {
        let value = params
            .get("value")
            .map(|v| {
                v.as_str()
                    .map(str::to_owned)
                    .ok_or_else(|| invalid("invalid machine strategy"))
            })
            .transpose()?;
        let router = super::routing::router(state.paths.clone(), value).await?;
        return Ok(json!({"strategy":router.strategy}));
    }
    let mesh = state.mesh.current().ok_or_else(member_required)?;
    let name = params["machine"]
        .as_str()
        .ok_or_else(|| invalid("missing machine"))?;
    let field: Field =
        serde_json::from_value(params.clone()).map_err(|_| invalid("invalid machine setting"))?;
    if matches!(field, Field::Name(_) | Field::Cap(0)) {
        return Err(invalid("invalid machine setting"));
    }
    mesh.members.set_machine(name.to_owned(), field).await?;
    Ok(params.clone())
}

async fn machines(state: &Arc<SupervisorState>) -> Result<Value, RpcError> {
    serde_json::to_value(machine_rows(state).await?)
        .map_err(|_| unavailable("could not encode Machines"))
}

pub(super) async fn machine_rows(
    state: &Arc<SupervisorState>,
) -> Result<Vec<MachineRow>, RpcError> {
    let Some(mesh) = state.mesh.current() else {
        return Ok(Vec::new());
    };
    let local = mesh.hello();
    // A failed sample must not hide the listing: fall back to the last published one.
    let local_status = match mesh.sample_status(state).await {
        Ok(status) => Some(status),
        Err(_) => mesh.status.borrow().clone(),
    };
    let now = mesh.status_now().await;
    let stale_after = super::status::STALE_AFTER.as_secs() as i64;
    let mut rows = vec![MachineRow {
        queued: local_status.as_ref().map(|s| s.runs_queued),
        priority: 0,
        enabled: true,
        description: String::new(),
        name: local.name,
        endpoint_id: local.endpoint_id.to_string(),
        is_self: true,
        status: "direct".into(),
        runs: local_status.as_ref().map(|status| status.runs_active),
        cap: local_status.as_ref().map(|status| status.cap),
        held_accounts: None,
        so_version: local.so_version,
        status_age_s: Some(0),
    }];
    rows.extend(mesh.members.list().into_iter().map(|(member, conn)| {
        let remote = mesh.members.status(member.address.endpoint_id);
        let age = remote
            .as_ref()
            .map(|(_, received_at)| now.saturating_sub(*received_at).max(0));
        MachineRow {
            queued: remote.as_ref().map(|(s, _)| s.runs_queued),
            priority: 0,
            enabled: true,
            description: String::new(),
            name: member.name,
            endpoint_id: member.address.endpoint_id.to_string(),
            is_self: false,
            status: match conn {
                _ if age.is_some_and(|age| age >= stale_after) => "stale",
                Some(conn)
                    if conn
                        .paths()
                        .iter()
                        .any(|path| path.is_selected() && path.is_relay()) =>
                {
                    "relayed"
                }
                Some(_) => "direct",
                None => "unreachable",
            }
            .into(),
            runs: remote.as_ref().map(|(status, _)| status.runs_active),
            cap: remote.as_ref().map(|(status, _)| status.cap),
            held_accounts: None,
            so_version: remote.map_or(member.version, |(status, _)| status.so_version),
            status_age_s: age.map(|age| age as u64),
        }
    }));
    rows.sort_by(|a, b| a.name.cmp(&b.name));
    if let Some(history) = mesh.members.full_history().await? {
        let view = history.replay()?;
        for row in &mut rows {
            let id: EndpointId = row
                .endpoint_id
                .parse()
                .map_err(|_| invalid("invalid endpoint"))?;
            row.held_accounts = Some(
                view.accounts
                    .values()
                    .filter(|a| a.holder() == Some(id))
                    .count() as u32,
            );
            for ((member, _), field) in &view.fields {
                if *member == id {
                    match field {
                        Field::Cap(n) => row.cap = Some(*n),
                        Field::Priority(n) => row.priority = *n,
                        Field::Enabled(enabled) => row.enabled = *enabled,
                        Field::Description(text) => row.description.clone_from(text),
                        Field::Name(_) => {}
                    }
                }
            }
        }
    }
    Ok(rows)
}

const DISCONNECT_SELF_NOTIFY_TIMEOUT: Duration = Duration::from_secs(2);

impl Mesh {
    pub(super) async fn disconnect_self(&self, state: &SupervisorState) -> Result<bool, RpcError> {
        self.members.stop_pairing().await?;
        self.refresh_discovery().await;
        let listed = self.members.list();
        let mut remote_removed = listed.iter().all(|(_, conn)| conn.is_some());
        let history = self.members.leave(self.endpoint.id()).await?.map(Arc::new);
        let mut conns = Vec::new();
        for (member, conn) in listed {
            if history.is_none() {
                self.members.remove(member.address.endpoint_id).await?;
            }
            if let Some(conn) = conn {
                conns.push(conn);
            }
        }
        let paths = state.paths.clone();
        let disabled = tokio::task::spawn_blocking(move || {
            Config::set_in_file(&paths, "mesh.enabled", "false")
        })
        .await
        .map_err(|_| unavailable("could not disable Mesh"))
        .and_then(|res| res.map_err(|_| unavailable("could not disable Mesh")));
        if let Err(err) = disabled {
            for conn in conns {
                conn.close(1u32.into(), b"Machine disconnected");
            }
            return Err(err);
        }
        if conns.is_empty() {
            return Ok(remote_removed);
        }
        let mut shutdown = state.shutdown_signal();
        if *shutdown.borrow() {
            for conn in conns {
                conn.close(1u32.into(), b"Machine disconnected");
            }
            return Ok(false);
        }
        let mut notify = JoinSet::new();
        for conn in &conns {
            let conn = conn.clone();
            let history = history.clone();
            notify.spawn(async move {
                if let Some(history) = history {
                    super::replication::notify_leave(&conn, &history).await
                } else {
                    conn.close(1u32.into(), b"Machine disconnected");
                    false
                }
            });
        }
        let notify_all = async {
            while let Some(res) = notify.join_next().await {
                remote_removed &= res.unwrap_or(false);
            }
        };
        let completed = tokio::select! {
            _ = wait_shutdown(&mut shutdown) => false,
            res = tokio::time::timeout(DISCONNECT_SELF_NOTIFY_TIMEOUT, notify_all) => res.is_ok(),
        };
        if !completed {
            remote_removed = false;
            notify.abort_all();
            for conn in conns {
                conn.close(1u32.into(), b"Machine disconnected");
            }
        }
        Ok(remote_removed)
    }
}

struct StartupGuard<'a>(&'a Lifecycle);

impl Drop for StartupGuard<'_> {
    fn drop(&mut self) {
        self.0.startup.send_replace(false);
    }
}

/// Puts a started Mesh in place, however it came up, and starts what Remote runs need:
/// leftovers of a stopped Mesh swept first, then followers for runs another Machine was
/// running for this one, retention of results nobody collects, and the HEAD of repos with
/// open runs kept in step on the Machines that cache them. The tasks end with the Mesh.
async fn bring_up(state: &Arc<SupervisorState>, active: ActiveMesh) {
    if let Ok(root) = state.runs.repo_cache_root() {
        let _ = state
            .runs
            .blocking(move || super::remote::sweep_transfers(&root))
            .await;
    }
    state.mesh.set(active);
    super::origin::resume_followers(state).await;
    // Each task is bound to this Mesh before it starts, so a `disconnect` always ends it.
    let (background, watch) = (
        (Arc::clone(state), super::origin::Stop::new(state)),
        (Arc::clone(state), super::origin::Stop::new(state)),
    );
    state
        .mesh
        .spawn_task(super::remote::background(background.0, background.1));
    state
        .mesh
        .spawn_task(super::origin::head_watch(watch.0, watch.1));
}

/// Starts Mesh in the background after the local socket is bound so Mesh never blocks or fails it.
pub(crate) async fn start_background(
    state: Arc<SupervisorState>,
    permit: OwnedSemaphorePermit,
    shutdown: watch::Receiver<bool>,
) {
    let _permit = permit;
    let _guard = StartupGuard(&state.mesh);
    #[cfg(test)]
    {
        let gate = state
            .mesh
            .startup_gate
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if let Some(gate) = gate {
            let mut shutdown = shutdown.clone();
            tokio::select! {
                _ = wait_shutdown(&mut shutdown) => return,
                _ = gate.pause() => {}
            }
        }
    }
    if *shutdown.borrow() {
        return;
    }
    // Startup can run blocking file writes. Keep the permit until those writes finish.
    let result = ActiveMesh::start(&state, &state.config).await;
    if *shutdown.borrow() {
        return;
    }
    match result {
        Ok(mesh) => bring_up(&state, mesh).await,
        Err(err) => tracing::warn!(error = %err, "could not start Mesh"),
    }
}

async fn start_mesh(state: &Arc<SupervisorState>) -> Result<ActiveMesh, RpcError> {
    let paths = state.paths.clone();
    let config = tokio::task::spawn_blocking(move || Config::load(&paths))
        .await
        .map_err(|_| unavailable("could not load Mesh config"))?
        .map_err(|_| unavailable("could not load Mesh config"))?;
    ActiveMesh::start(state, &config).await.map_err(|err| {
        tracing::warn!(error = %err, "could not start Mesh");
        unavailable("could not start Mesh")
    })
}

pub(super) async fn enable(paths: &Paths, name: Option<String>) -> Result<(), RpcError> {
    let paths = paths.clone();
    tokio::task::spawn_blocking(move || {
        let mut keys = vec![("mesh.enabled", "true")];
        if let Some(name) = name.as_deref() {
            keys.push(("machine.name", name));
        }
        Config::set_many_in_file(&paths, &keys)
            .map_err(|_| unavailable("could not save Mesh config"))?;
        Ok(())
    })
    .await
    .map_err(|_| unavailable("could not save Mesh config"))?
}

/// For authenticated local operator surfaces. No membership is created by reading status.
pub async fn operator_machines(state: &Arc<SupervisorState>) -> Result<Vec<MachineRow>, RpcError> {
    state.mesh.wait_startup().await;
    machine_rows(state).await
}

/// Create a single-use invite from a local operator surface.
pub async fn operator_invite(state: &Arc<SupervisorState>) -> Result<Value, RpcError> {
    local_call(state, None, METHOD_MESH_INVITE, &Value::Null, None).await
}
