use super::*;

// --------------------------------------------------------------------- fork

#[tokio::test]
async fn fork_resumes_a_copy_of_the_session() {
    let env = Env::new();
    let fork = script(
        &[expect("take another path")]
            .into_iter()
            .chain(turn())
            .collect::<Vec<_>>(),
    );
    env.account("claude-a", 2, &ok_script(&[]), None, Some(&fork));
    let h = env.start().await;
    let c = env.client(&h).await;
    let id = spawn(&c, env.params("claude-a")).await;
    wait_state(&c, &id, RunState::Succeeded).await;
    let native = env
        .store()
        .get_run(&id)
        .unwrap()
        .unwrap()
        .native_session_id
        .unwrap();

    let r: SpawnResult = c
        .call(
            METHOD_FORK_AGENT,
            ForkParams {
                run: id.clone(),
                prompt: "take another path".into(),
            },
        )
        .await
        .unwrap();
    assert_ne!(r.run_id, id);
    wait_state(&c, &r.run_id, RunState::Succeeded).await;
    let launches = env.launches("claude-a");
    assert_eq!(launches.len(), 2);
    let argv = &launches[1].0;
    let i = argv.iter().position(|a| a == "--resume").unwrap();
    assert_eq!(argv[i + 1], native);
    assert!(argv.contains(&"--fork-session".to_string()));
    let forked = env.store().get_run(&r.run_id).unwrap().unwrap();
    let source = env.store().get_run(&id).unwrap().unwrap();
    assert_eq!(forked.parent_run_id, source.parent_run_id);
    assert_eq!(forked.session_id, source.session_id);
    assert_eq!(forked.account, source.account);
    // The source is untouched.
    assert_eq!(source.state, RunState::Succeeded);
    h.shutdown().await;
}

#[tokio::test]
async fn fork_of_an_agy_run_names_the_harness() {
    let env = Env::new();
    let h = env.start().await;
    let c = env.client(&h).await;
    let store = env.store();
    let session = store
        .list_sessions(so_store::SessionFilter::Active, 10)
        .unwrap()
        .remove(0);
    let row = RunRow {
        id: new_id(),
        session_id: session.id,
        parent_run_id: None,
        depth: 1,
        name: None,
        agent: None,
        choice_id: None,
        harness: Harness::Agy,
        account: Some("agy-a".into()),
        model: None,
        effort: None,
        cwd: Some(env.repo.to_string_lossy().into_owned()),
        worktree_path: None,
        branch: None,
        native_session_id: Some("conv-1".into()),
        state: RunState::Succeeded,
        review: false,
        output_schema: None,
        result_json: None,
        checkpoints_json: None,
        report_json: None,
        error_kind: None,
        prompt: None,
        created_at: chrono::Utc::now(),
        started_at: None,
        finished_at: Some(chrono::Utc::now()),
        isolation: Isolation::None,
        max_turns: None,
        worktree_base: None,
        worktree_repo: None,
        timeout_ms: None,
    };
    store.insert_run(&row).unwrap();
    let e = c
        .call::<_, SpawnResult>(
            METHOD_FORK_AGENT,
            ForkParams {
                run: row.id.clone(),
                prompt: "x".into(),
            },
        )
        .await
        .unwrap_err();
    match e {
        ClientError::Rpc(r) => assert!(r.message.contains("agy"), "{}", r.message),
        other => panic!("{other:?}"),
    }
    h.shutdown().await;
}

// ------------------------------------------------------------------------ fork

#[tokio::test]
async fn fork_respects_the_child_cap_and_the_parent() {
    let mut env = Env::new();
    env.config.limits.max_children = 1;
    env.account("claude-a", 4, &ok_script(&[]), None, None);
    env.simple("claude-b", 4, &idle_script());
    let h = env.start().await;
    let c = env.client(&h).await;
    let parent = spawn(&c, env.params("claude-b")).await;
    wait_state(&c, &parent, RunState::Running).await;
    let mine = env.as_run(&h, &parent).await;
    let done = spawn(&mine, env.params("claude-a")).await;
    wait_state(&c, &done, RunState::Succeeded).await;
    let busy = spawn(&mine, env.params("claude-b")).await;
    wait_state(&c, &busy, RunState::Running).await;
    let fork = |run: &str| ForkParams {
        run: run.into(),
        prompt: "again".into(),
    };
    // The parent already has its one active child.
    let e = mine
        .call::<_, SpawnResult>(METHOD_FORK_AGENT, fork(&done))
        .await
        .unwrap_err();
    match e {
        ClientError::Rpc(r) => assert_eq!(r.code, so_core::proto::CAP_EXCEEDED),
        other => panic!("{other:?}"),
    }
    // Only the source's parent can fork it: not the orchestrator above it.
    let e = c
        .call::<_, SpawnResult>(METHOD_FORK_AGENT, fork(&done))
        .await
        .unwrap_err();
    match e {
        ClientError::Rpc(r) => assert_eq!(r.code, so_core::proto::INVALID_PARAMS),
        other => panic!("{other:?}"),
    }
    cancel(&c, &parent).await;
    h.shutdown().await;
}

#[tokio::test]
async fn a_reject_from_the_ui_is_recorded_as_such() {
    let env = Env::new();
    let resume = script(
        &[expect("redo")]
            .into_iter()
            .chain(turn())
            .collect::<Vec<_>>(),
    );
    env.account("claude-a", 2, &ok_script(&[]), Some(&resume), None);
    let h = env.start().await;
    let c = env.client(&h).await;
    let mut p = env.params("claude-a");
    p.review = true;
    let id = spawn(&c, p).await;
    wait_state(&c, &id, RunState::PendingReview).await;
    let session = env.store().get_run(&id).unwrap().unwrap().session_id;
    let ctx = so_supervisor::ConnCtx::acting_in(&session);
    h.state()
        .runs
        .reject_run(
            &ctx,
            RejectParams {
                run: id.clone(),
                feedback: "redo".into(),
            },
        )
        .await
        .unwrap();
    let v = wait_state(&c, &id, RunState::PendingReview).await;
    let rejected = v
        .recent_events
        .iter()
        .find(|e| e.event_type == EventType::ReviewRejected)
        .unwrap();
    assert_eq!(rejected.data["actor"], "ui");
    h.shutdown().await;
}

#[tokio::test]
async fn a_failed_store_of_the_result_still_announces_the_gate() {
    let env = Env::new();
    env.simple("claude-a", 2, &ok_script(&[]));
    let h = env.start().await;
    h.state().runs.set_fault_gate_result(true);
    let c = env.client(&h).await;
    let mut p = env.params("claude-a");
    p.review = true;
    let id = spawn(&c, p).await;
    let v = wait_state(&c, &id, RunState::PendingReview).await;
    let msgs = read_until_result(&c).await;
    assert!(msgs.messages.iter().any(|m| m.kind == MessageKind::Result));
    let v2 = view(&c, &id).await;
    assert!(
        v2.recent_events
            .iter()
            .any(|e| e.event_type == EventType::StateChanged && e.data["to"] == "pending_review"),
        "{:?}",
        v.recent_events.len()
    );
    // The run did not get stuck: it can be accepted.
    let _: AckResult = c
        .call(METHOD_ACCEPT_RUN, RunRef { run: id.clone() })
        .await
        .unwrap();
    wait_state(&c, &id, RunState::Succeeded).await;
    h.shutdown().await;
}

#[tokio::test]
async fn a_cancel_during_the_gate_teardown_leaves_a_cancelled_attempt() {
    let env = Env::new();
    // The process lingers after the turn, so the teardown at the gate takes a while.
    let first = script(
        &[expect(PROMPT)]
            .into_iter()
            .chain(turn())
            .chain([json!({"sleep_ms": 1500})])
            .collect::<Vec<_>>(),
    );
    env.simple("claude-a", 2, &first);
    let h = env.start().await;
    let c = env.client(&h).await;
    let mut p = env.params("claude-a");
    p.review = true;
    let id = spawn(&c, p).await;
    // In the teardown: still running, but its process was taken out of service.
    common::poll_until(
        Duration::from_millis(10),
        || async {
            (view(&c, &id).await.state == RunState::Running && h.state().runs.live_count() == 0)
                .then_some(())
        },
        || {
            format!(
                "run {id} never entered gate teardown within {:?}",
                common::WAIT_TIMEOUT
            )
        },
    )
    .await;
    cancel(&c, &id).await;
    wait_state(&c, &id, RunState::Cancelled).await;
    // Give the gate time to finish its (lost) state change.
    common::poll_until(
        Duration::from_millis(25),
        || async {
            let a = env.store().list_attempts(&id, 10).unwrap();
            (a.len() == 1 && a[0].ended_at.is_some()).then_some(())
        },
        || {
            format!(
                "run {id} attempt never ended within {:?}",
                common::WAIT_TIMEOUT
            )
        },
    )
    .await;
    let attempts = env.store().list_attempts(&id, 10).unwrap();
    assert_eq!(attempts.len(), 1);
    assert_eq!(attempts[0].outcome.as_deref(), Some("cancelled"));
    assert_eq!(view(&c, &id).await.state, RunState::Cancelled);
    h.shutdown().await;
}
