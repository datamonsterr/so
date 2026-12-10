use super::*;

// ----------------------------------------------------------------- messages

#[tokio::test]
async fn send_message_reaches_a_live_run() {
    let env = Env::new();
    env.simple("claude-a", 2, &ok_script(&[expect("hello child")]));
    let h = env.start().await;
    let c = env.client(&h).await;
    let id = spawn(&c, env.params("claude-a")).await;
    wait_state(&c, &id, RunState::Running).await;
    send(&c, &id, "hello child", None).await;
    // The harness only finishes once it read the text from stdin.
    let w = wait_for(&c, &[&id], common::WAIT_TIMEOUT_MS).await;
    assert_eq!(w.finished, std::slice::from_ref(&id));
    let v = wait_state(&c, &id, RunState::Succeeded).await;
    assert_eq!(count(&v, EventType::MessageSent), 1);
    let sent = v
        .recent_events
        .iter()
        .find(|e| e.event_type == EventType::MessageSent)
        .unwrap();
    assert_eq!(sent.data["kind"], "message");
    assert_eq!(sent.data["to"], id);
    assert_eq!(v.messages.len(), 1);
    assert_eq!(v.messages[0].body, "hello child");
    assert!(
        env.launches("claude-a")[0]
            .1
            .iter()
            .any(|l| l.contains("hello child"))
    );
    // Delivered live, so nothing is left unread for the run.
    let unread = env
        .store()
        .unread_messages(&v.messages_session(&env), Some(&id), 10)
        .unwrap();
    assert!(unread.is_empty());
    h.shutdown().await;
}

trait SessionOf {
    fn messages_session(&self, env: &Env) -> String;
}

impl SessionOf for RunView {
    fn messages_session(&self, env: &Env) -> String {
        env.store()
            .get_run(&self.run_id)
            .unwrap()
            .unwrap()
            .session_id
    }
}

#[tokio::test]
async fn send_message_to_a_finished_run_resumes_its_session() {
    let env = Env::new();
    let resume = script(
        &[expect("one more thing")]
            .into_iter()
            .chain(turn())
            .collect::<Vec<_>>(),
    );
    env.account("claude-a", 2, &ok_script(&[]), Some(&resume), None);
    let h = env.start().await;
    let c = env.client(&h).await;
    let id = spawn(&c, env.params("claude-a")).await;
    wait_for(&c, &[&id], common::WAIT_TIMEOUT_MS).await;
    wait_state(&c, &id, RunState::Succeeded).await;
    let native = env
        .store()
        .get_run(&id)
        .unwrap()
        .unwrap()
        .native_session_id
        .unwrap();

    let old_token = std::fs::read_to_string(env.paths.run_dir(&id).join("rpc-token")).unwrap();
    send(&c, &id, "one more thing", None).await;
    assert!(
        std::fs::read_to_string(env.paths.run_dir(&id).join("rpc-token")).unwrap() != old_token
    );
    // Back to running, then finished again by the resumed session's turn.
    common::poll_until(
        Duration::from_millis(25),
        || async { (env.launches("claude-a").len() == 2).then_some(()) },
        || {
            format!(
                "claude-a never launched a second time within {:?}",
                common::WAIT_TIMEOUT
            )
        },
    )
    .await;
    let v = common::poll_until(
        Duration::from_millis(25),
        || async {
            let v = view(&c, &id).await;
            (v.state == RunState::Succeeded && count(&v, EventType::AttemptStarted) == 2)
                .then_some(v)
        },
        || {
            format!(
                "run {id} never reached Succeeded with 2 attempts within {:?}",
                common::WAIT_TIMEOUT
            )
        },
    )
    .await;
    let launches = env.launches("claude-a");
    assert_eq!(launches.len(), 2);
    let argv = &launches[1].0;
    let i = argv.iter().position(|a| a == "--resume").unwrap();
    assert_eq!(argv[i + 1], native);
    assert!(!argv.contains(&"--fork-session".to_string()));
    assert!(launches[1].1.iter().any(|l| l.contains("one more thing")));
    assert!(
        v.recent_events
            .iter()
            .any(|e| e.event_type == EventType::StateChanged
                && e.data["from"] == "succeeded"
                && e.data["to"] == "running")
    );
    h.shutdown().await;
}

#[tokio::test]
async fn send_message_to_a_queued_run_is_delivered_at_start() {
    let env = Env::new();
    env.simple(
        "claude-a",
        1,
        &script(
            &[expect("queued note")]
                .into_iter()
                .chain(turn())
                .collect::<Vec<_>>(),
        ),
    );
    let h = env.start().await;
    let c = env.client(&h).await;
    // The first run holds the only slot.
    env.simple("claude-b", 1, &idle_script());
    let blocker = spawn(&c, env.params("claude-b")).await;
    wait_state(&c, &blocker, RunState::Running).await;
    // Same account cap: use claude-b for the queued run too.
    env.simple("claude-b", 1, &ok_script(&[]));
    let queued = spawn(&c, env.params("claude-b")).await;
    assert_eq!(view(&c, &queued).await.state, RunState::Queued);
    send(&c, &queued, "queued note", None).await;
    cancel(&c, &blocker).await;
    let w = wait_for(&c, &[&queued], common::WAIT_TIMEOUT_MS).await;
    assert_eq!(w.finished, std::slice::from_ref(&queued));
    // The prompt the harness read carried the note.
    let launches = env.launches("claude-b");
    assert!(
        launches
            .last()
            .unwrap()
            .1
            .iter()
            .any(|l| l.contains("queued note"))
    );
    h.shutdown().await;
}

#[tokio::test]
async fn read_messages_returns_unread_once() {
    let env = Env::new();
    env.simple("claude-a", 2, &idle_script());
    let h = env.start().await;
    let c = env.client(&h).await;
    let id = spawn(&c, env.params("claude-a")).await;
    wait_state(&c, &id, RunState::Running).await;
    let child = env.as_run(&h, &id).await;
    let _: AckResult = child
        .call(
            METHOD_REPORT_PROGRESS,
            ReportProgressParams {
                step: "build".into(),
                status: "started".into(),
                note: Some("n".into()),
            },
        )
        .await
        .unwrap();
    let first: ReadMessagesResult = c.call(METHOD_READ_MESSAGES, json!({})).await.unwrap();
    assert_eq!(first.messages.len(), 1);
    assert_eq!(first.messages[0].kind, MessageKind::Progress);
    assert_eq!(first.messages[0].from_run.as_deref(), Some(id.as_str()));
    assert!(first.messages[0].body.contains("build"));
    let second: ReadMessagesResult = c.call(METHOD_READ_MESSAGES, json!({})).await.unwrap();
    assert!(second.messages.is_empty());
    // The child reads what is addressed to it.
    send(&c, &id, "psst", None).await;
    let theirs: ReadMessagesResult = child.call(METHOD_READ_MESSAGES, json!({})).await.unwrap();
    assert!(
        theirs
            .messages
            .iter()
            .all(|m| m.to_run.as_deref() == Some(id.as_str()))
    );
    cancel(&c, &id).await;
    h.shutdown().await;
}

#[tokio::test]
async fn report_progress_wakes_wait_agent() {
    let env = Env::new();
    env.simple("claude-a", 2, &idle_script());
    let h = env.start().await;
    let c = Arc::new(env.client(&h).await);
    let id = spawn(&c, env.params("claude-a")).await;
    wait_state(&c, &id, RunState::Running).await;
    let child = env.as_run(&h, &id).await;
    let waiter = {
        let (c, id) = (c.clone(), id.clone());
        tokio::spawn(async move { wait_for(&c, &[&id], common::WAIT_TIMEOUT_MS).await })
    };
    // Progress posted before the waiter subscribed is not replayed, so keep reporting
    // until the wait has returned.
    let reporter = {
        let child = Arc::new(child);
        tokio::spawn(async move {
            loop {
                let _: AckResult = child
                    .call(
                        METHOD_REPORT_PROGRESS,
                        ReportProgressParams {
                            step: "tests".into(),
                            status: "passing".into(),
                            note: None,
                        },
                    )
                    .await
                    .unwrap();
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
    };
    let w = tokio::time::timeout(common::WAIT_TIMEOUT, waiter)
        .await
        .unwrap()
        .unwrap();
    reporter.abort();
    assert!(w.finished.is_empty() && !w.timed_out);
    assert!(!w.updates.is_empty());
    assert_eq!(w.updates[0].event_type, EventType::Progress);
    assert_eq!(w.updates[0].data["step"], "tests");
    cancel(&c, &id).await;
    h.shutdown().await;
}

#[tokio::test]
async fn quiet_wait_agent_ignores_routine_progress_and_streams_it() {
    let env = Env::new();
    env.simple("claude-a", 2, &idle_script());
    let h = env.start().await;
    let c = Arc::new(env.client(&h).await);
    let mut notes = c.notifications().unwrap();
    let id = spawn(&c, env.params("claude-a")).await;
    wait_state(&c, &id, RunState::Running).await;
    let child = env.as_run(&h, &id).await;
    let waiter = {
        let (c, id) = (c.clone(), id.clone());
        tokio::spawn(async move { wait_for_quiet(&c, &[&id], 800).await })
    };
    // Child repeatedly reports progress
    let reporter = {
        let child = Arc::new(child);
        tokio::spawn(async move {
            loop {
                let _: AckResult = child
                    .call(
                        METHOD_REPORT_PROGRESS,
                        ReportProgressParams {
                            step: "tests".into(),
                            status: "passing".into(),
                            note: None,
                        },
                    )
                    .await
                    .unwrap();
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
    };

    // The event is streamed as a notification to the client
    let mut received_progress_note = false;
    let note_check = tokio::time::timeout(common::WAIT_TIMEOUT, async {
        while let Some(n) = notes.recv().await {
            if n.method == "event" && n.params["type"] == "progress" {
                received_progress_note = true;
                break;
            }
        }
    })
    .await;
    assert!(
        note_check.is_ok() && received_progress_note,
        "progress notification was streamed"
    );

    // But the quiet waiter did NOT wake on progress! It waits until the deadline.
    let w = tokio::time::timeout(common::WAIT_TIMEOUT, waiter)
        .await
        .unwrap()
        .unwrap();
    reporter.abort();
    assert!(w.timed_out);
    assert!(w.finished.is_empty());
    assert!(w.updates.is_empty());

    cancel(&c, &id).await;
    h.shutdown().await;
}

#[tokio::test]
async fn quiet_wait_agent_wakes_on_question() {
    let env = Env::new();
    env.simple("claude-a", 2, &idle_script());
    let h = env.start().await;
    let c = Arc::new(env.client(&h).await);
    let id = spawn(&c, env.params("claude-a")).await;
    wait_state(&c, &id, RunState::Running).await;
    let child = env.as_run(&h, &id).await;

    // Emit routine progress while waiting in quiet mode, followed by a question.
    let child_ask = Arc::new(child);
    let asker = {
        let child = child_ask.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(100)).await;
            let _: AckResult = child
                .call(
                    METHOD_REPORT_PROGRESS,
                    ReportProgressParams {
                        step: "thinking".into(),
                        status: "deeply".into(),
                        note: None,
                    },
                )
                .await
                .unwrap();
            child
                .call::<_, AskParentResult>(
                    METHOD_ASK_PARENT,
                    AskParentParams {
                        question: "which color?".into(),
                        options: None,
                    },
                )
                .await
                .unwrap()
        })
    };

    let w = wait_for_quiet(&c, &[&id], common::WAIT_TIMEOUT_MS).await;
    assert!(w.finished.is_empty() && !w.timed_out);
    assert_eq!(w.updates.len(), 1);
    assert_eq!(w.updates[0].event_type, EventType::QuestionAsked);
    assert_eq!(w.updates[0].data["question"], "which color?");

    // Standing update: calling quiet wait again while the question is unanswered returns it immediately.
    let standing = wait_for_quiet(&c, &[&id], common::WAIT_TIMEOUT_MS).await;
    assert_eq!(standing.updates.len(), 1);
    assert_eq!(standing.updates[0].event_type, EventType::QuestionAsked);

    // Answer the question so the child task completes.
    c.call::<_, AckResult>(
        METHOD_SEND_MESSAGE,
        SendMessageParams {
            run: id.clone(),
            text: "blue".into(),
            kind: Some(MessageKind::Answer),
        },
    )
    .await
    .unwrap();
    let _ = asker.await.unwrap();

    cancel(&c, &id).await;
    h.shutdown().await;
}

#[tokio::test]
async fn quiet_wait_agent_wakes_on_pending_review_and_finish() {
    let env = Env::new();
    env.simple("claude-a", 2, &ok_script(&[]));
    let h = env.start().await;
    let c = Arc::new(env.client(&h).await);
    let mut p = env.params("claude-a");
    p.review = true;
    p.checks = vec!["cmd:true".into()];
    let id = spawn(&c, p).await;

    // 1. The run proceeds through its turn and checks to pending_review: quiet wait wakes immediately.
    let w = wait_for_quiet(&c, &[&id], common::WAIT_TIMEOUT_MS).await;
    assert!(w.finished.is_empty() && !w.timed_out);
    assert_eq!(w.updates.len(), 1);
    assert_eq!(w.updates[0].event_type, EventType::StateChanged);
    assert_eq!(w.updates[0].data["to"], "pending_review");

    // 2. Standing update: calling quiet wait again when already at pending_review returns immediately.
    let standing = wait_for_quiet(&c, &[&id], common::WAIT_TIMEOUT_MS).await;
    assert_eq!(standing.updates.len(), 1);
    assert_eq!(standing.updates[0].data["to"], "pending_review");

    // 3. Accept the run so it finishes: quiet wait returns finished.
    c.call::<_, AcceptResult>(
        METHOD_ACCEPT_RUN,
        AcceptParams {
            run: id.clone(),
            merge: false,
        },
    )
    .await
    .unwrap();
    let w = wait_for_quiet(&c, &[&id], common::WAIT_TIMEOUT_MS).await;
    assert_eq!(w.finished, vec![id.clone()]);
    assert!(w.updates.is_empty());

    h.shutdown().await;
}

#[tokio::test]
async fn quiet_wait_agent_wakes_on_escalation() {
    let mut env = Env::new();
    env.config.runs.stall_ms = 300;
    env.simple("claude-a", 2, &idle_script());
    let h = env.start().await;
    let c = Arc::new(env.client(&h).await);
    let id = spawn(&c, env.params("claude-a")).await;
    wait_state(&c, &id, RunState::Running).await;

    let w = wait_for_quiet(&c, &[&id], common::WAIT_TIMEOUT_MS).await;
    assert!(w.finished.is_empty() && !w.timed_out);
    assert_eq!(w.updates.len(), 1);
    assert_eq!(w.updates[0].event_type, EventType::Escalated);

    // Standing escalation check:
    let standing = wait_for_quiet(&c, &[&id], common::WAIT_TIMEOUT_MS).await;
    assert_eq!(standing.updates.len(), 1);
    assert_eq!(standing.updates[0].event_type, EventType::Escalated);

    cancel(&c, &id).await;
    h.shutdown().await;
}

#[tokio::test]
async fn cancel_quiet_wait_agent_on_shared_connection_resumes_subagent_and_keeps_concurrent_requests()
 {
    let env = Env::new();
    env.simple("claude-a", 2, &idle_script());
    env.simple("claude-b", 2, &idle_script());
    let h = env.start().await;
    let orch = Arc::new(env.client(&h).await);

    // Spawn subagent
    let sub_id = spawn(&orch, env.params("claude-a")).await;
    wait_state(&orch, &sub_id, RunState::Running).await;

    // Connect subagent on its own client (as_run)
    let sub_client = Arc::new(env.as_run(&h, &sub_id).await);

    // Subagent spawns child
    let child_id = spawn(&sub_client, env.params("claude-b")).await;
    wait_state(&orch, &child_id, RunState::Running).await;

    // Subagent quiet-waits on child with a large timeout (30 seconds)
    let sub_c = sub_client.clone();
    let c_id = child_id.clone();
    let wait_task = tokio::spawn(async move {
        sub_c
            .call::<_, WaitResult>(
                METHOD_WAIT_AGENT,
                WaitParams {
                    runs: vec![c_id],
                    include_progress: false,
                    timeout_ms: Some(30_000),
                    verbose: false,
                },
            )
            .await
    });

    // Verify subagent transitioned to Waiting because of wait_agent
    wait_state(&orch, &sub_id, RunState::Waiting).await;

    // Start another concurrent request on the SHARED sub_client connection
    let other_client = sub_client.clone();
    let other_child = child_id.clone();
    let other_req = tokio::spawn(async move {
        other_client
            .call::<_, RunView>(
                METHOD_GET_RUN,
                GetRunParams {
                    run: other_child,
                    diff: false,
                    diff_stat: false,
                    verbose: false,
                },
            )
            .await
    });
    let replacement_client = sub_client.clone();
    let replacement_child = child_id.clone();
    let replacement = tokio::spawn(async move {
        replacement_client
            .call::<_, WaitResult>(
                METHOD_WAIT_AGENT,
                WaitParams {
                    runs: vec![replacement_child],
                    include_progress: false,
                    timeout_ms: Some(30_000),
                    verbose: false,
                },
            )
            .await
    });
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Drop the quiet-wait future while the wait is active
    wait_task.abort();
    let _ = wait_task.await;

    // The other request on the shared connection succeeds and is unaffected
    let view = other_req.await.unwrap().unwrap();
    assert_eq!(view.run_id, child_id);

    tokio::time::sleep(Duration::from_millis(100)).await;
    let parent: RunView = orch
        .call(
            METHOD_GET_RUN,
            GetRunParams {
                run: sub_id.clone(),
                diff: false,
                diff_stat: false,
                verbose: false,
            },
        )
        .await
        .unwrap();
    assert_eq!(parent.state, RunState::Waiting);
    assert!(!replacement.is_finished());
    replacement.abort();
    let _ = replacement.await;

    // Subagent state resumes to Running (WaitGuard ended cleanly)
    wait_state(&orch, &sub_id, RunState::Running).await;

    // Watched child was not cancelled
    let child_view: RunView = orch
        .call(
            METHOD_GET_RUN,
            GetRunParams {
                run: child_id.clone(),
                diff: false,
                diff_stat: false,
                verbose: false,
            },
        )
        .await
        .unwrap();
    assert_eq!(child_view.state, RunState::Running);

    cancel(&orch, &sub_id).await;
    cancel(&orch, &child_id).await;
    h.shutdown().await;
}
