use super::*;

// ----------------------------------------------------------------- notifications

#[tokio::test]
async fn an_unanswered_question_raises_question_waiting() {
    let mut env = Env::new();
    env.config.runs.ask_timeout = so_core::HumanDuration::from_millis(1500);
    env.simple("claude-a", 2, &idle_script());
    let h = env.start().await;
    let sent = Arc::new(Mutex::new(Vec::new()));
    h.state()
        .runs
        .set_notify_sinks(vec![Arc::new(Recorder(sent.clone()))]);
    h.state()
        .runs
        .set_question_notify_after(Duration::from_millis(200));
    let c = env.client(&h).await;
    let mut p = env.params("claude-a");
    p.name = Some("asker".into());
    let id = spawn(&c, p).await;
    wait_state(&c, &id, RunState::Running).await;
    let child = env.as_run(&h, &id).await;
    let call = tokio::spawn(async move {
        child
            .call::<_, AskParentResult>(
                METHOD_ASK_PARENT,
                AskParentParams {
                    question: "secret question text".into(),
                    options: None,
                },
            )
            .await
            .unwrap()
    });
    common::poll_until(
        Duration::from_millis(25),
        || async { (!sent.lock().unwrap().is_empty()).then_some(()) },
        || {
            format!(
                "question_waiting notification never fired within {:?}",
                common::WAIT_TIMEOUT
            )
        },
    )
    .await;
    {
        let sent = sent.lock().unwrap();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].0, "so: question_waiting_10m");
        assert!(sent[0].1.starts_with("asker"));
        assert!(
            !sent[0].1.contains("secret question"),
            "no task text in notifications"
        );
    }
    assert!(call.await.unwrap().timed_out);
    cancel(&c, &id).await;
    h.shutdown().await;
}
