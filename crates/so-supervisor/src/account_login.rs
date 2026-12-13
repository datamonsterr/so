//! Short-lived account sign-in processes and their socket-visible status.

use std::collections::HashMap;
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use reqwest::Url;
use so_accounts::{HostEnv, SignIn, manage::LoginPlan, sign_in_state};
use so_core::AccountFile;
use so_core::proto::{
    AccountLoginMode, AccountLoginStart, AccountLoginState, AccountLoginStatus, CAP_EXCEEDED,
    NOT_FOUND, RpcError, SignInState, UNAVAILABLE,
};
use so_core::redact::redact;
use tokio::io::{AsyncBufReadExt, AsyncRead, BufReader};
use tokio::process::Child;
use tokio::sync::watch;
use tokio::time::{Instant, sleep, timeout};

use crate::dispatch::internal;
use crate::handlers::sign_in_state_of;
use crate::server::SupervisorState;
use crate::services::{accounts, agents::refresh_skill, config_write_lock};

const LOGIN_LIFETIME: Duration = Duration::from_secs(15 * 60);
const RESULT_LIFETIME: Duration = Duration::from_secs(10 * 60);
const START_URL_WAIT: Duration = Duration::from_secs(2);
const PIPE_GRACE: Duration = Duration::from_millis(250);
const MAX_LINE: usize = 8 * 1024;
const MAX_TAIL: usize = 4 * 1024;

#[derive(Clone)]
struct Snapshot {
    status: AccountLoginStatus,
    finished_at: Option<Instant>,
}

struct Entry {
    account: String,
    status: watch::Receiver<Snapshot>,
    cancel: watch::Sender<bool>,
}

#[derive(Default)]
pub(crate) struct LoginRegistry(Mutex<HashMap<String, Entry>>);

impl LoginRegistry {
    fn entries(&self) -> MutexGuard<'_, HashMap<String, Entry>> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub(crate) fn ensure_idle(&self, account: &str) -> Result<(), RpcError> {
        if self
            .entries()
            .values()
            .any(|entry| entry.account == account && entry.status.borrow().finished_at.is_none())
        {
            return Err(RpcError::new(
                CAP_EXCEEDED,
                "a login is already running for this account; cancel it first",
            ));
        }
        Ok(())
    }

    fn get(&self, id: &str) -> Result<(watch::Receiver<Snapshot>, watch::Sender<bool>), RpcError> {
        self.entries()
            .get(id)
            .map(|entry| (entry.status.clone(), entry.cancel.clone()))
            .ok_or_else(|| RpcError::new(NOT_FOUND, "account login not found"))
    }

    pub(crate) fn poll(&self, id: &str) -> Result<AccountLoginStatus, RpcError> {
        let (status, _) = self.get(id)?;
        Ok(status.borrow().status.clone())
    }

    pub(crate) async fn cancel(&self, id: &str) -> Result<AccountLoginStatus, RpcError> {
        let (mut status, cancel) = self.get(id)?;
        cancel.send_replace(true);
        status
            .wait_for(|snapshot| snapshot.finished_at.is_some())
            .await
            .map(|snapshot| snapshot.status.clone())
            .map_err(|_| RpcError::new(UNAVAILABLE, "account login ended without a status"))
    }

    pub(crate) fn reap_finished(&self) {
        self.entries().retain(|_, entry| {
            entry
                .status
                .borrow()
                .finished_at
                .is_none_or(|at| at.elapsed() < RESULT_LIFETIME)
        });
    }

    pub(crate) async fn wait_for_shutdown(&self) {
        let active: Vec<_> = self
            .entries()
            .values()
            .map(|entry| entry.status.clone())
            .collect();
        for mut status in active {
            let _ = status
                .wait_for(|snapshot| snapshot.finished_at.is_some())
                .await;
        }
    }
}

pub(crate) async fn start(
    state: Arc<SupervisorState>,
    name: String,
) -> Result<AccountLoginStart, RpcError> {
    let (mut start, mut status) = tokio::task::spawn_blocking(move || prepare(state, name))
        .await
        .map_err(internal)??;
    if start.mode == AccountLoginMode::Running {
        let _ = timeout(
            START_URL_WAIT,
            status.wait_for(|snapshot| {
                snapshot.status.url.is_some() || snapshot.finished_at.is_some()
            }),
        )
        .await;
        start.url = status.borrow().status.url.clone();
    }
    Ok(start)
}

fn prepare(
    state: Arc<SupervisorState>,
    name: String,
) -> Result<(AccountLoginStart, watch::Receiver<Snapshot>), RpcError> {
    let _lock = config_write_lock();
    let mut shutdown = state.shutdown_signal();
    if *shutdown.borrow_and_update() {
        return Err(RpcError::new(UNAVAILABLE, "supervisor is shutting down"));
    }
    state.logins.ensure_idle(&name)?;
    let host = accounts::host(&state)?.clone();
    let (account, plan) = accounts::login_plan(&state, &name)?;
    let (mode, child) = if plan.needs_tty {
        (AccountLoginMode::Manual, None)
    } else {
        (AccountLoginMode::Running, Some(spawn(&plan)?))
    };
    let start = AccountLoginStart {
        login_id: so_core::new_id(),
        mode,
        command: redact(&accounts::login_display(&plan)),
        note: plan.note,
        url: None,
    };
    let (send, status) = watch::channel(Snapshot {
        status: AccountLoginStatus {
            login_id: start.login_id.clone(),
            mode,
            state: AccountLoginState::Running,
            exit_code: None,
            output_tail: String::new(),
            url: None,
            signed_in: Some(sign_in(&account, &host)),
        },
        finished_at: None,
    });
    let (cancel, mut cancelled) = watch::channel(false);
    // Insertion and shutdown snapshot take the same lock. If shutdown already took its
    // snapshot, discard this launch (including any process) rather than leaving it untracked.
    let mut entries = state.logins.entries();
    if *shutdown.borrow() {
        return Err(RpcError::new(UNAVAILABLE, "supervisor is shutting down"));
    }
    entries.insert(
        start.login_id.clone(),
        Entry {
            account: name,
            status: status.clone(),
            cancel,
        },
    );
    drop(entries);

    let busy = state.activity_guard();
    let deadline = Instant::now() + LOGIN_LIFETIME;
    tokio::spawn(async move {
        let _busy = busy;
        let stop = async {
            tokio::select! {
                _ = shutdown.wait_for(|down| *down) => AccountLoginState::Cancelled,
                _ = cancelled.wait_for(|cancel| *cancel) => AccountLoginState::Cancelled,
                _ = tokio::time::sleep_until(deadline) => AccountLoginState::Expired,
            }
        };
        let (result, code) = if let Some(child) = child {
            monitor(child, &send, stop).await
        } else {
            tokio::select! {
                () = await_manual_sign_in(&account, &host, &send) => (AccountLoginState::Succeeded, None),
                reason = stop => (reason, None),
            }
        };
        let signed_in = sign_in(&account, &host);
        send.send_modify(|snapshot| {
            snapshot.status.state = result;
            snapshot.status.exit_code = code;
            snapshot.status.signed_in = Some(signed_in);
            snapshot.finished_at = Some(Instant::now());
        });
        if result == AccountLoginState::Succeeded {
            let _ = tokio::task::spawn_blocking(move || {
                let _lock = config_write_lock();
                if let Err(err) = accounts::record_sign_in(&state, &account.name) {
                    tracing::warn!(account = %account.name, reason = %err.message, "could not record sign-in state");
                }
                refresh_skill(&state);
            })
            .await;
        }
    });
    Ok((start, status))
}

fn sign_in(account: &AccountFile, host: &HostEnv) -> SignInState {
    sign_in_state_of(sign_in_state(account, host).unwrap_or(SignIn::Unknown))
}

async fn await_manual_sign_in(
    account: &AccountFile,
    host: &HostEnv,
    send: &watch::Sender<Snapshot>,
) {
    loop {
        let state = sign_in(account, host);
        send.send_if_modified(|snapshot| {
            let changed = snapshot.status.signed_in != Some(state);
            snapshot.status.signed_in = Some(state);
            changed
        });
        if state == SignInState::SignedIn {
            return;
        }
        sleep(Duration::from_secs(1)).await;
    }
}

// Keep the process group alive under a guard until its leader is reaped. If a
// task is dropped or the login cancelled, the guard kills the whole process group.
struct LoginChild {
    process: Child,
    #[cfg(unix)]
    group: Option<rustix::process::Pid>,
}

impl LoginChild {
    #[cfg(unix)]
    fn kill_group(&mut self) {
        if let Some(pid) = self.group {
            let _ = rustix::process::kill_process_group(pid, rustix::process::Signal::KILL);
        }
    }

    /// Windows has no process groups here: kill the login process itself.
    #[cfg(windows)]
    fn kill_group(&mut self) {
        let _ = self.process.start_kill();
    }
}

impl Drop for LoginChild {
    fn drop(&mut self) {
        self.kill_group();
    }
}

fn spawn(plan: &LoginPlan) -> Result<LoginChild, RpcError> {
    let (program, args) = plan
        .argv
        .split_first()
        .ok_or_else(|| internal("empty login command"))?;
    let mut command = Command::new(program);
    command
        .args(args)
        .envs(plan.env.iter().map(|(key, value)| (key, value)))
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    so_core::child_env::isolate(&mut command, &[]);
    let mut command = tokio::process::Command::from(command);
    #[cfg(unix)]
    command.process_group(0);
    let process = command
        .kill_on_drop(true)
        .spawn()
        .map_err(|e| RpcError::new(UNAVAILABLE, format!("could not start account login: {e}")))?;
    #[cfg(unix)]
    let group = process
        .id()
        .and_then(|id| i32::try_from(id).ok())
        .and_then(rustix::process::Pid::from_raw);
    Ok(LoginChild {
        process,
        #[cfg(unix)]
        group,
    })
}

async fn monitor(
    mut child: LoginChild,
    status: &watch::Sender<Snapshot>,
    stop: impl std::future::Future<Output = AccountLoginState>,
) -> (AccountLoginState, Option<i32>) {
    let stdout = child.process.stdout.take();
    let stderr = child.process.stderr.take();
    let pipes = async {
        tokio::join!(read_output(stdout, status), read_output(stderr, status));
    };
    tokio::pin!(pipes);
    let mut pipes_done = false;
    tokio::pin!(stop);
    let result = loop {
        tokio::select! {
            r = child.process.wait() => break Ok(r),
            () = &mut pipes, if !pipes_done => pipes_done = true,
            state = &mut stop => break Err(state),
        }
    };
    // Kill descendants promptly once the leader exits. They may still own the pipes.
    child.kill_group();
    #[cfg(unix)]
    {
        child.group = None;
    }
    let ended = match result {
        Ok(Ok(exit)) if exit.success() => (AccountLoginState::Succeeded, exit.code()),
        Ok(Ok(exit)) => (AccountLoginState::Failed, exit.code()),
        Ok(Err(_)) => (AccountLoginState::Failed, None),
        Err(state) => {
            let _ = child.process.kill().await;
            (state, None)
        }
    };
    if !pipes_done {
        let _ = timeout(PIPE_GRACE, &mut pipes).await;
    }
    ended
}

async fn read_output(pipe: Option<impl AsyncRead + Unpin>, status: &watch::Sender<Snapshot>) {
    let Some(pipe) = pipe else { return };
    let mut pipe = BufReader::new(pipe);
    let mut line = Vec::new();
    let mut overlong = false;
    while let Ok(bytes) = pipe.fill_buf().await {
        if bytes.is_empty() {
            break;
        }
        let newline = bytes.iter().position(|byte| *byte == b'\n');
        let len = newline.map_or(bytes.len(), |index| index + 1);
        if len > MAX_LINE - line.len() {
            overlong = true;
        }
        if !overlong {
            line.extend_from_slice(&bytes[..len]);
        }
        pipe.consume(len);
        if newline.is_some() {
            record_line(status, &line, overlong);
            line.clear();
            overlong = false;
        }
    }
    if !line.is_empty() || overlong {
        record_line(status, &line, overlong);
    }
}

fn record_line(status: &watch::Sender<Snapshot>, line: &[u8], overlong: bool) {
    let line = if overlong {
        "[overlong login output omitted]\n".to_string()
    } else {
        redact(&String::from_utf8_lossy(line))
    };
    status.send_modify(|snapshot| {
        let status = &mut snapshot.status;
        if status.url.is_none() {
            status.url = first_url(&line);
        }
        status.output_tail.push_str(&line);
        let mut cut = status.output_tail.len().saturating_sub(MAX_TAIL);
        while !status.output_tail.is_char_boundary(cut) {
            cut += 1;
        }
        status.output_tail.drain(..cut);
    });
}

fn first_url(line: &str) -> Option<String> {
    line.match_indices("http").find_map(|(start, _)| {
        let address = line[start..]
            .split(|c: char| {
                c.is_whitespace()
                    || c.is_control()
                    || matches!(c, '"' | '\'' | '<' | '>' | '(' | ')')
            })
            .next()?
            .trim_end_matches(['.', ',', '!']);
        let url = Url::parse(address).ok()?;
        (matches!(url.scheme(), "http" | "https")
            && url.host().is_some()
            && url.username().is_empty()
            && url.password().is_none())
        .then(|| address.to_string())
    })
}
