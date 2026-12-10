use super::*;

// ------------------------------------------------------------- resume details

#[tokio::test]
async fn a_resumed_worktree_run_gets_its_worktree_back_from_its_branch() {
    let env = Env::new();
    let marker = env.dir.path().join("resume.cwd");
    let resume = script(
        &[
            expect("again"),
            json!({"shell": format!("pwd > {}", marker.display())}),
        ]
        .into_iter()
        .chain(turn())
        .collect::<Vec<_>>(),
    );
    env.account(
        "claude-a",
        2,
        &ok_script(&[commit_step()]),
        Some(&resume),
        None,
    );
    let h = env.start().await;
    let c = env.client(&h).await;
    let mut p = env.params("claude-a");
    p.isolation = Some(Isolation::Worktree);
    let id = spawn(&c, p).await;
    let v = wait_state(&c, &id, RunState::Succeeded).await;
    let wt = v.worktree.clone().unwrap();
    // The directory is lost (the branch, with the work, stays).
    git(&env.repo, &["worktree", "remove", "--force", &wt]);
    assert!(!Path::new(&wt).exists());

    send(&c, &id, "again", None).await;
    common::poll_until(
        Duration::from_millis(25),
        || async {
            (marker.exists() && view(&c, &id).await.state == RunState::Succeeded).then_some(())
        },
        || {
            format!(
                "resumed run {id} did not finish within {:?}",
                common::WAIT_TIMEOUT
            )
        },
    )
    .await;
    let ran_in = std::fs::read_to_string(&marker).unwrap();
    assert_eq!(
        Path::new(ran_in.trim()).canonicalize().unwrap(),
        Path::new(&wt).canonicalize().unwrap(),
        "resumed in its own worktree, not the original directory"
    );
    h.shutdown().await;
}

#[tokio::test]
async fn an_auto_removed_worktree_is_recreated_at_its_base_for_a_resume() {
    let env = Env::new();
    let marker = env.dir.path().join("untouched.cwd");
    let resume = script(
        &[
            expect("again"),
            json!({"shell": format!("pwd > {}", marker.display())}),
        ]
        .into_iter()
        .chain(turn())
        .collect::<Vec<_>>(),
    );
    // No commits: the worktree and its branch are removed when the run finishes.
    env.account("claude-a", 2, &ok_script(&[]), Some(&resume), None);
    let h = env.start().await;
    let c = env.client(&h).await;
    let mut p = env.params("claude-a");
    p.isolation = Some(Isolation::Worktree);
    let id = spawn(&c, p).await;
    let v = wait_state(&c, &id, RunState::Succeeded).await;
    let (wt, branch) = (v.worktree.clone().unwrap(), v.branch.clone().unwrap());
    // The state is visible a moment before the wrap-up removes the worktree.
    common::poll_until(
        Duration::from_millis(25),
        || async {
            (!Path::new(&wt).exists() && git(&env.repo, &["branch", "--list", &branch]).is_empty())
                .then_some(())
        },
        || {
            format!(
                "untouched worktree {wt} and branch {branch} were not removed within {:?}",
                common::WAIT_TIMEOUT
            )
        },
    )
    .await;
    assert!(
        !Path::new(&wt).exists(),
        "the untouched worktree was removed"
    );
    assert!(git(&env.repo, &["branch", "--list", &branch]).is_empty());

    send(&c, &id, "again", None).await;
    common::poll_until(
        Duration::from_millis(25),
        || async {
            (marker.exists() && view(&c, &id).await.state == RunState::Succeeded).then_some(())
        },
        || {
            format!(
                "resumed run {id} did not finish within {:?}",
                common::WAIT_TIMEOUT
            )
        },
    )
    .await;
    let ran_in = std::fs::read_to_string(&marker).unwrap();
    // (It is removed again once this untouched run finishes, so compare the text.)
    assert_eq!(ran_in.trim(), wt);
    h.shutdown().await;
}

#[tokio::test]
async fn a_run_that_cannot_be_resumed_keeps_its_state() {
    let env = Env::new();
    env.account("claude-a", 2, &ok_script(&[]), None, None);
    let h = env.start().await;
    let c = env.client(&h).await;
    let mut p = env.params("claude-a");
    p.isolation = Some(Isolation::Worktree);
    let id = spawn(&c, p).await;
    let v = wait_state(&c, &id, RunState::Succeeded).await;
    // The wrap-up removes the untouched worktree just after the state changes.
    let wt = v.worktree.unwrap();
    common::poll_until(
        Duration::from_millis(25),
        || async { (!Path::new(&wt).exists()).then_some(()) },
        || {
            format!(
                "untouched worktree {wt} was not removed within {:?}",
                common::WAIT_TIMEOUT
            )
        },
    )
    .await;
    // Worktree and branch are gone, and the base commit cannot be found.
    env.store()
        .patch_run(
            &id,
            &so_store::RunPatch {
                worktree_base: Some(Some("0000000000000000000000000000000000000001".into())),
                ..so_store::RunPatch::default()
            },
        )
        .unwrap();
    let e = c
        .call::<_, AckResult>(
            METHOD_SEND_MESSAGE,
            SendMessageParams {
                run: id.clone(),
                text: "again".into(),
                kind: None,
            },
        )
        .await
        .unwrap_err();
    match e {
        ClientError::Rpc(r) => assert!(r.message.contains("no longer exists"), "{}", r.message),
        other => panic!("{other:?}"),
    }
    // Not failed, not reopened.
    let v = view(&c, &id).await;
    assert_eq!(v.state, RunState::Succeeded);
    assert_eq!(count(&v, EventType::AttemptStarted), 1);
    h.shutdown().await;
}

#[tokio::test]
async fn a_reject_right_after_the_gate_resumes_cleanly() {
    let env = Env::new();
    // The process lingers for a while after its input closes, so the teardown at the gate
    // takes time.
    let first = script(
        &[expect(PROMPT)]
            .into_iter()
            .chain(turn())
            .chain([json!({"sleep_ms": 800})])
            .collect::<Vec<_>>(),
    );
    let resume = script(
        &[expect("redo"), json!({"sleep_ms": 1500})]
            .into_iter()
            .chain(turn())
            .collect::<Vec<_>>(),
    );
    env.account("claude-a", 2, &first, Some(&resume), None);
    let h = env.start().await;
    // The gate stays busy announcing for 800 ms after the state change.
    h.state().runs.set_gate_delay(Duration::from_millis(800));
    let c = env.client(&h).await;
    let mut p = env.params("claude-a");
    p.review = true;
    let id = spawn(&c, p).await;
    wait_state(&c, &id, RunState::PendingReview).await;
    let asked = std::time::Instant::now();
    let _: AckResult = c
        .call(
            METHOD_REJECT_RUN,
            RejectParams {
                run: id.clone(),
                feedback: "redo".into(),
            },
        )
        .await
        .unwrap();
    // The state was visible while the gate was still being announced; the reject waited.
    assert!(
        asked.elapsed() >= Duration::from_millis(400),
        "reject did not wait for the gate: {:?}",
        asked.elapsed()
    );
    // The new process is the run's live one and its attempt is open, not torn down by
    // the old process's teardown.
    assert_eq!(h.state().runs.live_count(), 1);
    let attempts = env.store().list_attempts(&id, 10).unwrap();
    assert_eq!(attempts.len(), 2);
    assert_eq!(attempts[0].outcome.as_deref(), Some("pending_review"));
    assert!(attempts[1].ended_at.is_none());
    // And it runs on to the gate again.
    let v = wait_state(&c, &id, RunState::PendingReview).await;
    // The gate is announced before the reject: pending_review, then running again.
    let moves: Vec<(String, String)> = v
        .recent_events
        .iter()
        .filter(|e| e.event_type == EventType::StateChanged)
        .map(|e| {
            (
                e.data["from"].as_str().unwrap_or("").to_string(),
                e.data["to"].as_str().unwrap_or("").to_string(),
            )
        })
        .collect();
    let gate = moves.iter().position(|m| m.1 == "pending_review").unwrap();
    let back = moves
        .iter()
        .position(|m| m == &("pending_review".to_string(), "running".to_string()))
        .unwrap();
    assert!(gate < back, "{moves:?}");
    let events: Vec<EventType> = v.recent_events.iter().map(|e| e.event_type).collect();
    let gate_at = events
        .iter()
        .position(|t| *t == EventType::StateChanged)
        .unwrap();
    let rejected_at = events
        .iter()
        .position(|t| *t == EventType::ReviewRejected)
        .unwrap();
    assert!(gate_at < rejected_at);
    let rejected = v
        .recent_events
        .iter()
        .find(|e| e.event_type == EventType::ReviewRejected)
        .unwrap();
    assert_eq!(rejected.data["actor"], "orchestrator");
    // The parent was told about the gate before the reject happened.
    let msgs = read_until_result(&c).await;
    let result = msgs
        .messages
        .iter()
        .find(|m| m.kind == MessageKind::Result)
        .unwrap();
    assert!(result.created_at <= rejected.ts);
    h.shutdown().await;
}

#[tokio::test]
async fn a_message_sent_while_the_gate_tears_the_process_down_is_not_lost() {
    let env = Env::new();
    let first = script(
        &[expect(PROMPT)]
            .into_iter()
            .chain(turn())
            .chain([json!({"sleep_ms": 1200})])
            .collect::<Vec<_>>(),
    );
    let resume = script(
        &[expect("redo"), expect("late")]
            .into_iter()
            .chain(turn())
            .collect::<Vec<_>>(),
    );
    env.account("claude-a", 2, &first, Some(&resume), None);
    let h = env.start().await;
    let c = env.client(&h).await;
    let mut p = env.params("claude-a");
    p.review = true;
    let id = spawn(&c, p).await;
    // The turn is over once its usage is reported; the process then lingers 1.2 s.
    common::poll_until(
        Duration::from_millis(10),
        || async {
            view(&c, &id)
                .await
                .recent_events
                .iter()
                .any(|e| e.event_type == EventType::Usage)
                .then_some(())
        },
        || {
            format!(
                "run {id} never reported Usage within {:?}",
                common::WAIT_TIMEOUT
            )
        },
    )
    .await;
    // The gate has taken the process out of service but the run is not yet at the gate.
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
    assert_eq!(
        view(&c, &id).await.state,
        RunState::Running,
        "still tearing down"
    );
    send(&c, &id, "late", None).await;
    wait_state(&c, &id, RunState::PendingReview).await;
    let _: AckResult = c
        .call(
            METHOD_REJECT_RUN,
            RejectParams {
                run: id.clone(),
                feedback: "redo".into(),
            },
        )
        .await
        .unwrap();
    wait_state(&c, &id, RunState::PendingReview).await;
    let launches = env.launches("claude-a");
    assert_eq!(launches.len(), 2);
    let stdin = &launches[1].1;
    assert!(stdin.iter().any(|l| l.contains("redo")));
    assert!(stdin.iter().any(|l| l.contains("late")), "{stdin:?}");
    h.shutdown().await;
}

#[tokio::test]
async fn a_message_to_a_finished_run_waits_in_the_queue_when_the_account_is_full() {
    let env = Env::new();
    let resume = script(
        &[expect("later")]
            .into_iter()
            .chain(turn())
            .collect::<Vec<_>>(),
    );
    env.account("claude-a", 1, &ok_script(&[]), Some(&resume), None);
    let h = env.start().await;
    let c = env.client(&h).await;
    let done = spawn(&c, env.params("claude-a")).await;
    wait_state(&c, &done, RunState::Succeeded).await;
    // Fill the only slot with a run that does not finish. It starts fresh, so give the
    // account a first script that idles.
    env.account("claude-a", 1, &idle_script(), Some(&resume), None);
    let blocker = spawn(&c, env.params("claude-a")).await;
    wait_state(&c, &blocker, RunState::Running).await;

    let old_token = std::fs::read_to_string(env.paths.run_dir(&done).join("rpc-token")).unwrap();
    send(&c, &done, "later", None).await;
    let v = view(&c, &done).await;
    assert_eq!(v.state, RunState::Queued, "no free slot");
    // Cancelling the blocker frees the slot: the queue resumes the finished run.
    cancel(&c, &blocker).await;
    let v = common::poll_until(
        Duration::from_millis(25),
        || async {
            let v = view(&c, &done).await;
            (v.state == RunState::Succeeded && count(&v, EventType::AttemptStarted) == 2)
                .then_some(v)
        },
        || {
            format!(
                "queued resume run {done} never reached Succeeded with 2 attempts within {:?}",
                common::WAIT_TIMEOUT
            )
        },
    )
    .await;
    assert!(
        std::fs::read_to_string(env.paths.run_dir(&done).join("rpc-token")).unwrap() != old_token
    );
    let launches = env.launches("claude-a");
    let resumed = launches
        .iter()
        .find(|(argv, _)| argv.contains(&"--resume".to_string()))
        .expect("a resumed launch");
    assert!(resumed.1.iter().any(|l| l.contains("later")));
    assert!(
        v.recent_events
            .iter()
            .any(|e| e.event_type == EventType::StateChanged
                && e.data["from"] == "succeeded"
                && e.data["to"] == "queued")
    );
    h.shutdown().await;
}

#[tokio::test]
async fn a_message_sent_while_the_harness_is_launching_is_handed_over_when_it_is_up() {
    let env = Env::new();
    env.simple("claude-a", 2, &ok_script(&[expect("late note")]));
    let h = env.start().await;
    // Hold the run between launch and go-live, so "the prompt is built and sent" is an
    // observed fact (the harness has read it) rather than a guess about timing.
    h.state().runs.set_go_live_open(false);
    let c = env.client(&h).await;
    let id = spawn(&c, env.params("claude-a")).await;
    common::poll_until(
        Duration::from_millis(25),
        || async {
            env.launches("claude-a")
                .first()
                .is_some_and(|l| !l.1.is_empty())
                .then_some(())
        },
        || {
            format!(
                "claude-a never read stdin while Starting within {:?}",
                common::WAIT_TIMEOUT
            )
        },
    )
    .await;
    assert_eq!(view(&c, &id).await.state, RunState::Starting);
    // The prompt is already built; the message misses it and waits for the process.
    send(&c, &id, "late note", None).await;
    h.state().runs.set_go_live_open(true);
    wait_state(&c, &id, RunState::Succeeded).await;
    assert!(
        env.launches("claude-a")[0]
            .1
            .iter()
            .any(|l| l.contains("late note"))
    );
    h.shutdown().await;
}
