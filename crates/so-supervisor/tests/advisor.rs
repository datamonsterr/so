#![cfg(unix)]
#![allow(clippy::unwrap_used)]
//! Advisor runs (ADR-0018): a stuck run gets a hint from the top level's model.

mod common;

use std::time::Duration;

use common::{
    Env, PROMPT, init_msg, level, poll_until, result_msg, script, spawn, view, wait_state,
};
use serde_json::{Value, json};
use so_core::proto::{
    AskAdvisorParams, AskAdvisorResult, METHOD_ASK_ADVISOR, METHOD_REJECT_RUN, RejectParams,
    RunView,
};
use so_core::{EventType, Isolation, RunState};
use so_supervisor::SupervisorClient;

const HINT: &str = "HINT: read a.txt first";

fn expect(text: &str) -> Value {
    json!({"expect_stdin_contains": text})
}

fn finish(text: &str) -> Vec<Value> {
    vec![
        json!({"stdout": init_msg()}),
        json!({"stdout": result_msg(json!({"result": text}))}),
    ]
}

/// The advisor account answers every consult with [`HINT`].
fn advisor_script() -> String {
    let mut steps = vec![expect("Advisor")];
    steps.extend(finish(HINT));
    script(&steps)
}

/// A low level for the worker, a top level for the advisor; each account takes one run.
fn env_with(worker: &str) -> Env {
    let mut env = Env::new();
    env.config.router.levels = vec![
        level("low", 0, 50, &["claude/worker-model"]),
        level("top", 51, 100, &["claude/top-model"]),
    ];
    env.account("worker", 1, worker);
    env.account("adv", 1, &advisor_script());
    env
}

fn params(env: &Env) -> so_core::proto::SpawnParams {
    let mut p = env.spawn_params("worker");
    p.isolation = Some(Isolation::None);
    p
}

fn count(v: &RunView, t: EventType) -> usize {
    v.recent_events.iter().filter(|e| e.event_type == t).count()
}

async fn events(c: &SupervisorClient, run: &str, t: EventType, n: usize) -> RunView {
    poll_until(
        Duration::from_millis(25),
        || async {
            let v = view(c, run).await;
            (count(&v, t) >= n).then_some(v)
        },
        || format!("run {run} never had {n} {t:?} events"),
    )
    .await
}

fn idle_worker() -> String {
    script(&[expect(PROMPT), json!({"stdout": init_msg()})])
}

#[tokio::test]
async fn ask_advisor_returns_a_hint_from_the_top_level_model_until_consults_run_out() {
    let mut env = env_with(&idle_worker());
    env.config.advisor.max_consults = 1;
    let h = env.start().await;
    let c = env.client(&h).await;
    let id = spawn(&c, params(&env)).await.run_id;
    wait_state(&c, &id, RunState::Running).await;
    let run = SupervisorClient::connect(h.socket_path()).await.unwrap();
    common::hello_run(&run, &env.store(), &env.paths, &id).await;

    let ask = || AskAdvisorParams {
        question: "the test keeps failing, why?".into(),
    };
    let r: AskAdvisorResult = run.call(METHOD_ASK_ADVISOR, ask()).await.unwrap();
    assert_eq!(r.hint, HINT);
    let launch = env.launches("adv").concat().join(" ");
    assert!(launch.contains("top-model"), "{launch}");
    let v = view(&c, &id).await;
    assert_eq!(count(&v, EventType::AdvisorRequested), 1);
    assert_eq!(count(&v, EventType::AdvisorAnswered), 1);

    let err = run
        .call::<_, AskAdvisorResult>(METHOD_ASK_ADVISOR, ask())
        .await
        .unwrap_err();
    assert!(err.to_string().contains("used up"), "{err}");
    h.shutdown().await;
}

#[tokio::test]
async fn tier_only_levels_have_no_advisor() {
    let env = {
        let mut env = Env::new();
        env.account("worker", 1, &idle_worker());
        env.config.advisor.max_consults = 2;
        env
    };
    let h = env.start().await;
    let c = env.client(&h).await;
    let id = spawn(&c, params(&env)).await.run_id;
    wait_state(&c, &id, RunState::Running).await;
    let run = SupervisorClient::connect(h.socket_path()).await.unwrap();
    common::hello_run(&run, &env.store(), &env.paths, &id).await;
    let err = run
        .call::<_, AskAdvisorResult>(
            METHOD_ASK_ADVISOR,
            AskAdvisorParams {
                question: "q".into(),
            },
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("advisor.model"), "{err}");
    assert_eq!(count(&view(&c, &id).await, EventType::AdvisorRequested), 0);
    h.shutdown().await;
}

#[tokio::test]
async fn a_stalled_run_gets_an_advisor_hint_instead_of_escalating() {
    let mut steps = vec![
        expect(PROMPT),
        expect("Status?"),
        expect("Status?"),
        expect("Status?"),
        expect(HINT),
    ];
    steps.extend(finish("fixed"));
    let mut env = env_with(&script(&steps));
    env.config.runs.stall_ms = 150;
    let h = env.start().await;
    let c = env.client(&h).await;
    let id = spawn(&c, params(&env)).await.run_id;

    wait_state(&c, &id, RunState::Succeeded).await;
    let v = view(&c, &id).await;
    assert_eq!(count(&v, EventType::NudgeSent), 3);
    assert_eq!(count(&v, EventType::AdvisorAnswered), 1);
    assert_eq!(count(&v, EventType::Escalated), 0);
    h.shutdown().await;
}

#[tokio::test]
async fn a_stalled_run_escalates_when_the_advisor_is_disabled() {
    let mut env = env_with(&idle_worker());
    env.config.runs.stall_ms = 100;
    env.config.advisor.enabled = false;
    let h = env.start().await;
    let c = env.client(&h).await;
    let id = spawn(&c, params(&env)).await.run_id;
    wait_state(&c, &id, RunState::Escalated).await;
    assert_eq!(count(&view(&c, &id).await, EventType::AdvisorRequested), 0);
    h.shutdown().await;
}

#[tokio::test]
async fn failing_checks_get_an_advisor_hint_with_the_failure() {
    // Turn 1 finishes; the check fails; the failure message carries the hint; turn 2 fixes it.
    let mut steps = vec![expect(PROMPT)];
    steps.extend(finish("first try"));
    steps.push(expect(HINT));
    steps.push(json!({"shell": "touch ok"}));
    steps.extend(finish("fixed"));
    let mut env = env_with(&script(&steps));
    env.config.review.check_attempts = 2;
    let h = env.start().await;
    let c = env.client(&h).await;
    let mut p = params(&env);
    p.review = true;
    p.checks = vec!["cmd:test -f ok".into()];
    let id = spawn(&c, p).await.run_id;

    wait_state(&c, &id, RunState::PendingReview).await;
    let v = events(&c, &id, EventType::AdvisorAnswered, 1).await;
    let req = v
        .recent_events
        .iter()
        .find(|e| e.event_type == EventType::AdvisorRequested)
        .unwrap();
    assert_eq!(req.data["trigger"], "checks");
    h.shutdown().await;
}

/// A claude account that replays `first`, or `resume` on every `--resume` launch.
fn resumable_account(env: &Env, name: &str, first: &str, resume: &str) {
    env.account(name, 1, first);
    let resume_path = env.dir.path().join(format!("{name}.resume.jsonl"));
    std::fs::write(&resume_path, resume).unwrap();
    let wrapper = env.dir.path().join(format!("{name}.sh"));
    let text = std::fs::read_to_string(&wrapper).unwrap().replace(
        "exec ",
        &format!(
            "case \" $* \" in *\" --resume \"*) export FAKE_HARNESS_SCRIPT={};; esac\nexec ",
            resume_path.display()
        ),
    );
    std::fs::write(&wrapper, text).unwrap();
}

#[tokio::test]
async fn the_second_rejection_gets_an_advisor_hint() {
    let mut first = vec![expect(PROMPT)];
    first.extend(finish("v1"));
    // Any feedback or hint starts another turn.
    let mut resume = vec![expect("")];
    resume.extend(finish("again"));
    let env = env_with(&script(&first));
    resumable_account(&env, "worker", &script(&first), &script(&resume));
    let h = env.start().await;
    let c = env.client(&h).await;
    let mut p = params(&env);
    p.review = true;
    let id = spawn(&c, p).await.run_id;

    for round in 1..=2 {
        wait_state(&c, &id, RunState::PendingReview).await;
        let _: so_core::proto::AckResult = c
            .call(
                METHOD_REJECT_RUN,
                RejectParams {
                    run: id.clone(),
                    feedback: "not yet".into(),
                },
            )
            .await
            .unwrap();
        if round == 1 {
            assert_eq!(count(&view(&c, &id).await, EventType::AdvisorRequested), 0);
        }
    }
    let v = events(&c, &id, EventType::AdvisorAnswered, 1).await;
    let req = v
        .recent_events
        .iter()
        .find(|e| e.event_type == EventType::AdvisorRequested)
        .unwrap();
    assert_eq!(req.data["trigger"], "rejected");
    let hint = format!("Advisor hint: {HINT}");
    poll_until(
        Duration::from_millis(25),
        || async {
            let msgs = env.store().list_messages_by_run(&id, 100).unwrap();
            msgs.iter().any(|m| m.body == hint).then_some(())
        },
        || "the hint was never sent to the run".into(),
    )
    .await;
    h.shutdown().await;
}

#[tokio::test]
async fn a_dead_process_is_resumed_with_an_advisor_hint() {
    let first = script(&[
        expect(PROMPT),
        json!({"stdout": init_msg()}),
        json!({"exit": 1}),
    ]);
    let mut resume = vec![expect(HINT)];
    resume.extend(finish("recovered"));
    let env = env_with(&first);
    resumable_account(&env, "worker", &first, &script(&resume));
    let h = env.start().await;
    let c = env.client(&h).await;
    let id = spawn(&c, params(&env)).await.run_id;

    wait_state(&c, &id, RunState::Succeeded).await;
    let v = view(&c, &id).await;
    let req = v
        .recent_events
        .iter()
        .find(|e| e.event_type == EventType::AdvisorRequested)
        .unwrap();
    assert_eq!(req.data["trigger"], "error");
    h.shutdown().await;
}
