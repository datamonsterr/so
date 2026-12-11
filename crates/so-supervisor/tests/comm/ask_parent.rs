use super::*;

// ------------------------------------------------------------------ ask_parent

#[tokio::test]
async fn ask_parent_blocks_until_answered() {
    let mut env = Env::new();
    env.config.runs.stall_ms = 400;
    env.simple("claude-a", 2, &idle_script());
    let h = env.start().await;
    let c = env.client(&h).await;
    let id = spawn(&c, env.params("claude-a")).await;
    wait_state(&c, &id, RunState::Running).await;
    let child = env.as_run(&h, &id).await;
    let asker = tokio::spawn(async move {
        child
            .call::<_, AskParentResult>(
                METHOD_ASK_PARENT,
                AskParentParams {
                    question: "which database?".into(),
                    options: Some(vec!["pg".into(), "sqlite".into()]),
                },
            )
            .await
            .unwrap()
    });
    let w = wait_for(&c, &[&id], common::WAIT_TIMEOUT_MS).await;
    assert_eq!(w.updates.len(), 1);
    assert_eq!(w.updates[0].event_type, EventType::QuestionAsked);
    assert_eq!(w.updates[0].data["question"], "which database?");
    assert_eq!(view(&c, &id).await.state, RunState::Waiting);
    // A waiting run is not stall-checked, however long it takes.
    // (three stall periods; the state is checked all along, not just at the end)
    let until = tokio::time::Instant::now() + Duration::from_millis(1200);
    while tokio::time::Instant::now() < until {
        assert_eq!(view(&c, &id).await.state, RunState::Waiting);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(!asker.is_finished());
    // The unanswered question wakes the next wait at once.
    let again = wait_for(&c, &[&id], common::WAIT_TIMEOUT_MS).await;
    assert_eq!(again.updates[0].event_type, EventType::QuestionAsked);

    send(&c, &id, "sqlite", Some(MessageKind::Answer)).await;
    let answer = tokio::time::timeout(common::WAIT_TIMEOUT, asker)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(answer.answer, "sqlite");
    assert!(!answer.timed_out);
    wait_state(&c, &id, RunState::Running).await;
    // (`question_answered` is recorded just after the run is running again.)
    let v = common::poll_until(
        Duration::from_millis(25),
        || async {
            let v = view(&c, &id).await;
            (count(&v, EventType::QuestionAnswered) == 1).then_some(v)
        },
        || {
            format!(
                "run {id} never recorded QuestionAnswered within {:?}",
                common::WAIT_TIMEOUT
            )
        },
    )
    .await;
    assert_eq!(count(&v, EventType::QuestionAsked), 1);
    // Answered: the question no longer wakes a wait.
    let quiet = wait_for(&c, &[&id], 300).await;
    assert!(quiet.timed_out && quiet.updates.is_empty(), "{quiet:?}");
    cancel(&c, &id).await;
    h.shutdown().await;
}

#[tokio::test]
async fn ask_parent_times_out() {
    let mut env = Env::new();
    env.config.runs.ask_timeout = so_core::HumanDuration::from_millis(300);
    env.simple("claude-a", 2, &idle_script());
    let h = env.start().await;
    let c = env.client(&h).await;
    let id = spawn(&c, env.params("claude-a")).await;
    wait_state(&c, &id, RunState::Running).await;
    let child = env.as_run(&h, &id).await;
    let r: AskParentResult = child
        .call(
            METHOD_ASK_PARENT,
            AskParentParams {
                question: "anyone?".into(),
                options: None,
            },
        )
        .await
        .unwrap();
    assert!(r.timed_out);
    assert_eq!(r.answer, "timeout");
    let v = wait_state(&c, &id, RunState::Running).await;
    assert_eq!(count(&v, EventType::QuestionAsked), 1);
    cancel(&c, &id).await;
    h.shutdown().await;
}
