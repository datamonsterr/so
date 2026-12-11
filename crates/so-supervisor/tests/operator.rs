#![cfg(unix)]
#![allow(clippy::unwrap_used)]

mod common;

use std::os::unix::fs::PermissionsExt;

use common::{Env, idle_script, ok_script, rpc_code, spawn, view, wait_state};
use serde_json::{Value, json};
use so_core::proto::{
    AcceptResult, AckResult, HelloParams, HelloResult, INVALID_REQUEST, METHOD_ACCEPT_RUN,
    METHOD_ASK_PARENT, METHOD_CANCEL_AGENT, METHOD_FORK_AGENT, METHOD_GET_RUN, METHOD_HELLO,
    METHOD_REJECT_RUN, METHOD_REPORT_PROGRESS, METHOD_RUN_WORKFLOW, METHOD_SEND_MESSAGE,
    METHOD_SPAWN_AGENT, METHOD_STATUS, Request, RunView,
};
use so_core::{EventType, RunState};
use so_supervisor::{ClientError, SupervisorClient};

#[tokio::test]
async fn token_is_private_persistent_and_only_authenticates_inspect() {
    let env = Env::new();
    let supervisor = env.start().await;
    let path = env.paths.operator_token();
    let mode = |path| std::fs::metadata(path).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode(path.as_path()), 0o600);
    assert_eq!(mode(path.parent().unwrap()), 0o700);
    let token = std::fs::read_to_string(&path).unwrap();
    assert_eq!(token.len(), 64);
    assert!(token.bytes().all(|b| b.is_ascii_hexdigit()));
    let (operator, hello) = SupervisorClient::connect_or_spawn_operator(
        supervisor.socket_path(),
        &env.paths,
        || -> std::io::Result<()> { panic!("the supervisor is already listening") },
        "sorcar",
        env.repo.to_str().unwrap(),
    )
    .await
    .unwrap();
    assert!(hello.operator && hello.session_id.is_empty() && hello.run_id.is_none());

    for (inspect, run_id, secret, expected) in [
        (true, None, "wrong-token", "invalid operator token"),
        (
            true,
            Some("any-run"),
            token.as_str(),
            "operator token requires inspect: true and no run_id",
        ),
        (
            false,
            None,
            token.as_str(),
            "operator token requires inspect: true and no run_id",
        ),
    ] {
        let c = SupervisorClient::connect(supervisor.socket_path())
            .await
            .unwrap();
        let p = HelloParams {
            client: "sorcar".into(),
            cwd: env.repo.display().to_string(),
            inspect,
            run_id: run_id.map(str::to_string),
            run_token: None,
            pid: None,
            operator_token: Some(secret.into()),
        };
        assert!(!format!("{p:?}").contains(secret));
        assert!(!format!("{:?}", Request::new(1, METHOD_HELLO, &p).unwrap()).contains(secret));
        let e = c.call::<_, HelloResult>(METHOD_HELLO, p).await.unwrap_err();
        assert!(
            matches!(e, ClientError::Rpc(e) if e.code == INVALID_REQUEST && e.message == expected)
        );
        let e = c
            .call::<_, Value>(METHOD_STATUS, json!({}))
            .await
            .unwrap_err();
        assert!(matches!(e, ClientError::Rpc(e) if e.message == "hello required"));
    }

    let c = SupervisorClient::connect(supervisor.socket_path())
        .await
        .unwrap();
    let bad = so_core::Paths::from_dir(env.dir.path().join("missing-config"));
    let err = c
        .hello_operator_with_paths(&bad, "sorcar", ".")
        .await
        .unwrap_err();
    assert!(err.to_string().contains("could not read operator token"));
    let result = c
        .call::<_, Value>(
            METHOD_HELLO,
            json!({
                "inspect": true, "client": "cli", "cwd": "."
            }),
        )
        .await
        .unwrap();
    assert!(result.get("operator").is_none());

    drop(operator);
    supervisor.shutdown().await;
    let supervisor = env.start().await;
    assert_eq!(std::fs::read_to_string(path).unwrap(), token);
    supervisor.shutdown().await;
}

#[tokio::test]
async fn operator_token_is_absent_from_run_environment_events_and_view() {
    let env = Env::new();
    let dump = env.dir.path().join("run-environment");
    let command = format!("/usr/bin/env > {}", dump.display());
    env.account("claude-env", 1, &ok_script(&[json!({"shell": command})]));
    let supervisor = env.start().await;
    let operator = SupervisorClient::connect(supervisor.socket_path())
        .await
        .unwrap();
    operator
        .hello_operator_with_paths(&env.paths, "sorcar", ".")
        .await
        .unwrap();
    let owner = env.client(&supervisor).await;
    let run = spawn(&owner, env.spawn_params("claude-env")).await.run_id;
    wait_state(&owner, &run, RunState::Succeeded).await;
    let secret = std::fs::read_to_string(env.paths.operator_token()).unwrap();
    let environment = std::fs::read_to_string(dump).unwrap();
    assert!(!environment.contains("OPERATOR_TOKEN") && !environment.contains(&secret));
    let events = env.store().list_events_by_run(&run, 1000).unwrap();
    assert!(!serde_json::to_string(&events).unwrap().contains(&secret));
    let verbose: Value = operator
        .call(METHOD_GET_RUN, json!({"run": run, "verbose": true}))
        .await
        .unwrap();
    assert!(!verbose.to_string().contains(&secret));
    supervisor.shutdown().await;
}

#[tokio::test]
async fn operator_reviews_messages_and_cancels_across_sessions() {
    let env = Env::new();
    let resume = common::script(&[
        json!({"expect_stdin_contains": "operator "}),
        json!({"stdout": common::init_msg()}),
    ]);
    let merge_step = json!({"shell": "printf 'operator merge' > merged.txt"});
    env.account_resumable(
        "claude-a",
        2,
        &ok_script(&[merge_step]),
        Some(&resume),
        None,
    );
    env.account("claude-b", 2, &ok_script(&[]));
    env.account("claude-idle", 2, &idle_script());
    let supervisor = env.start().await;
    let owner = env.client(&supervisor).await;
    let other_owner = env.client(&supervisor).await;
    let inspect = env.inspect_client(&supervisor).await;
    let operator = SupervisorClient::connect(supervisor.socket_path())
        .await
        .unwrap();
    operator
        .hello_operator_with_paths(&env.paths, "sorcar", ".")
        .await
        .unwrap();

    let gated = |account| {
        let mut p = env.spawn_params(account);
        p.review = true;
        p.checks = vec!["cmd:true".into()];
        p
    };
    let accept = spawn(&owner, gated("claude-a")).await.run_id;
    let reject = spawn(&other_owner, gated("claude-a")).await.run_id;
    let cancel = spawn(&owner, gated("claude-b")).await.run_id;
    let message = spawn(&other_owner, gated("claude-a")).await.run_id;
    for run in [&accept, &reject, &cancel, &message] {
        wait_state(&inspect, run, RunState::PendingReview).await;
    }
    for (method, params) in [
        (METHOD_ACCEPT_RUN, json!({"run": accept})),
        (
            METHOD_REJECT_RUN,
            json!({"run": reject, "feedback": "plain inspect"}),
        ),
        (
            METHOD_SEND_MESSAGE,
            json!({"run": reject, "text": "plain inspect"}),
        ),
    ] {
        assert_eq!(
            rpc_code(inspect.call::<_, Value>(method, params).await.unwrap_err()),
            INVALID_REQUEST
        );
    }
    for method in [
        METHOD_SPAWN_AGENT,
        METHOD_FORK_AGENT,
        METHOD_RUN_WORKFLOW,
        METHOD_ASK_PARENT,
        METHOD_REPORT_PROGRESS,
    ] {
        assert_eq!(
            rpc_code(
                operator
                    .call::<_, Value>(method, json!({}))
                    .await
                    .unwrap_err()
            ),
            INVALID_REQUEST
        );
    }

    let result: AcceptResult = operator
        .call(METHOD_ACCEPT_RUN, json!({"run": accept, "merge": true}))
        .await
        .unwrap();
    assert!(result.ok && result.merged);
    assert_eq!(
        std::fs::read_to_string(env.repo.join("merged.txt")).unwrap(),
        "operator merge"
    );
    let result: AckResult = operator
        .call(
            METHOD_REJECT_RUN,
            json!({"run": reject, "feedback": "operator feedback"}),
        )
        .await
        .unwrap();
    assert!(result.ok);
    let result: AckResult = operator
        .call(
            METHOD_SEND_MESSAGE,
            json!({"run": message, "text": "operator message"}),
        )
        .await
        .unwrap();
    assert!(result.ok);
    let result: RunView = operator
        .call(METHOD_CANCEL_AGENT, json!({"run": cancel}))
        .await
        .unwrap();
    assert_eq!(result.state, RunState::Cancelled);

    for (run, kind) in [
        (&accept, EventType::ReviewAccepted),
        (&reject, EventType::ReviewRejected),
        (&message, EventType::MessageSent),
        (&message, EventType::ReviewRejected),
        (&cancel, EventType::RunFinished),
    ] {
        let events = env.store().list_events_by_run(run, 100).unwrap();
        assert!(
            events
                .iter()
                .any(|ev| ev.event_type == kind && ev.data["actor"] == "operator"),
            "missing operator actor for {kind:?} on {run}"
        );
    }
    // Plain inspect retains cross-session cancellation and reads.
    let plain_cancel = spawn(&other_owner, env.spawn_params("claude-idle"))
        .await
        .run_id;
    let _: RunView = inspect
        .call(METHOD_CANCEL_AGENT, json!({"run": plain_cancel}))
        .await
        .unwrap();
    assert_eq!(
        view(&inspect, &plain_cancel).await.state,
        RunState::Cancelled
    );
    for run in [reject, message] {
        let _: RunView = operator
            .call(METHOD_CANCEL_AGENT, json!({"run": run}))
            .await
            .unwrap();
    }
    supervisor.shutdown().await;
}
