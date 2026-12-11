#![cfg(unix)]
#![allow(clippy::unwrap_used)]
//! Messages, nesting, the review gate, stalls, process death, notifications and fork,
//! against the scripted fake harness and an in-process supervisor.

#[path = "../common/mod.rs"]
pub(crate) mod common;

pub(crate) use std::os::unix::fs::PermissionsExt;
pub(crate) use std::path::{Path, PathBuf};
pub(crate) use std::sync::{Arc, Mutex};
pub(crate) use std::time::Duration;

pub(crate) use common::{PROMPT, first_turn, git, idle_script, ok_script, script};
pub(crate) use serde_json::{Value, json};
pub(crate) use so_core::proto::{
    AcceptParams, AcceptResult, AckResult, AskParentParams, AskParentResult, ForkParams,
    GetRunParams, INVALID_REQUEST, METHOD_ACCEPT_RUN, METHOD_ASK_PARENT, METHOD_CANCEL_AGENT,
    METHOD_FORK_AGENT, METHOD_GET_RUN, METHOD_READ_MESSAGES, METHOD_REJECT_RUN,
    METHOD_REPORT_PROGRESS, METHOD_SEND_MESSAGE, METHOD_SPAWN_AGENT, METHOD_WAIT_AGENT,
    ReadMessagesResult, RejectParams, ReportProgressParams, RunRef, RunView, SendMessageParams,
    SpawnParams, SpawnResult, WaitParams, WaitResult,
};
pub(crate) use so_core::{EventType, Harness, Isolation, MessageKind, RunState, new_id};
pub(crate) use so_store::RunRow;
pub(crate) use so_supervisor::notify::{Sink, SinkFuture};
pub(crate) use so_supervisor::{ClientError, SupervisorClient, SupervisorHandle};

pub(crate) fn turn() -> Vec<Value> {
    so_testkit::stdout_steps(&first_turn())
}

pub(crate) fn expect(text: &str) -> Value {
    so_testkit::expect_stdin(text)
}

pub(crate) struct Env(common::Env);

impl std::ops::Deref for Env {
    type Target = common::Env;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl std::ops::DerefMut for Env {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

impl Env {
    fn new() -> Env {
        let mut inner = common::Env::new();
        inner.config.notifications.desktop = false;
        Env(inner)
    }

    fn account(&self, name: &str, cap: u32, first: &str, resume: Option<&str>, fork: Option<&str>) {
        self.0.account_resumable(name, cap, first, resume, fork);
    }

    fn simple(&self, name: &str, cap: u32, first: &str) {
        self.0.account(name, cap, first);
    }

    fn launches(&self, name: &str) -> Vec<(Vec<String>, Vec<String>)> {
        self.0.launch_transcripts(name)
    }

    /// What `superorchestrator mcp` does inside a run: a connection that acts for it.
    async fn as_run(&self, h: &SupervisorHandle, run: &str) -> SupervisorClient {
        let c = SupervisorClient::connect(h.socket_path()).await.unwrap();
        common::hello_run(&c, &self.store(), &self.paths, run).await;
        c
    }

    fn params(&self, account: &str) -> SpawnParams {
        let mut p = self.0.spawn_params(account);
        p.isolation = Some(Isolation::None);
        p
    }
}

async fn spawn(c: &SupervisorClient, p: SpawnParams) -> String {
    common::spawn(c, p).await.run_id
}

async fn wait_for(c: &SupervisorClient, runs: &[&str], ms: u64) -> WaitResult {
    c.call(
        METHOD_WAIT_AGENT,
        WaitParams {
            runs: runs.iter().map(|r| r.to_string()).collect(),
            timeout_ms: Some(ms),
            include_progress: true,
            verbose: false,
        },
    )
    .await
    .unwrap()
}

async fn wait_for_quiet(c: &SupervisorClient, runs: &[&str], ms: u64) -> WaitResult {
    c.call(
        METHOD_WAIT_AGENT,
        WaitParams {
            runs: runs.iter().map(|r| r.to_string()).collect(),
            timeout_ms: Some(ms),
            include_progress: false,
            verbose: false,
        },
    )
    .await
    .unwrap()
}

async fn view(c: &SupervisorClient, run: &str) -> RunView {
    common::view(c, run).await
}

async fn wait_state(c: &SupervisorClient, run: &str, want: RunState) -> RunView {
    common::wait_state(c, run, want).await
}

/// Reads the orchestrator's messages until the run's `result` message has arrived: it is
/// stored just after the run's state changes to `pending_review`.
async fn read_until_result(c: &SupervisorClient) -> ReadMessagesResult {
    let all = std::cell::RefCell::new(ReadMessagesResult::default());
    common::poll_until(
        Duration::from_millis(25),
        || async {
            let r: ReadMessagesResult = c.call(METHOD_READ_MESSAGES, json!({})).await.unwrap();
            let mut guard = all.borrow_mut();
            guard.messages.extend(r.messages);
            guard
                .messages
                .iter()
                .any(|m| m.kind == MessageKind::Result)
                .then_some(())
        },
        || {
            format!(
                "orchestrator never received a Result message within {:?}",
                common::WAIT_TIMEOUT
            )
        },
    )
    .await;
    all.into_inner()
}

async fn send(c: &SupervisorClient, run: &str, text: &str, kind: Option<MessageKind>) {
    let r: AckResult = c
        .call(
            METHOD_SEND_MESSAGE,
            SendMessageParams {
                run: run.into(),
                text: text.into(),
                kind,
            },
        )
        .await
        .unwrap();
    assert!(r.ok);
}

fn count(v: &RunView, t: EventType) -> usize {
    v.recent_events.iter().filter(|e| e.event_type == t).count()
}

async fn cancel(c: &SupervisorClient, run: &str) {
    let _: Value = c
        .call(METHOD_CANCEL_AGENT, RunRef { run: run.into() })
        .await
        .unwrap();
}

pub(crate) struct Recorder(pub(crate) Arc<Mutex<Vec<(String, String)>>>);

impl Sink for Recorder {
    fn send<'a>(&'a self, title: &'a str, body: &'a str) -> SinkFuture<'a> {
        Box::pin(async move {
            self.0
                .lock()
                .unwrap()
                .push((title.to_string(), body.to_string()));
        })
    }
}

pub(crate) fn commit_step() -> Value {
    json!({"shell": "git -c user.name=t -c user.email=t@e commit -q --allow-empty -m work"})
}

mod ask_parent;
mod fork;
mod landing;
mod messages;
mod nesting;
mod notifications;
mod process_death;
mod resume;
mod review_followups;
mod review_gate;
mod stalls;
