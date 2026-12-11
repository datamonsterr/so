use super::*;

// ------------------------------------------------------------------- stalls

#[tokio::test]
async fn a_silent_run_is_nudged_three_times_then_escalated_and_recovers() {
    let mut env = Env::new();
    env.config.runs.stall_ms = 150;
    let steps = vec![
        expect(PROMPT),
        expect("Status?"),
        expect("Status?"),
        expect("Status?"),
        json!({"sleep_ms": 1000}),
    ];
    let steps: Vec<Value> = steps.into_iter().chain(turn()).collect();
    env.simple("claude-a", 2, &script(&steps));
    let h = env.start().await;
    let sent = Arc::new(Mutex::new(Vec::new()));
    h.state()
        .runs
        .set_notify_sinks(vec![Arc::new(Recorder(sent.clone()))]);
    let c = env.client(&h).await;
    let mut p = env.params("claude-a");
    p.name = Some("stally".into());
    let id = spawn(&c, p).await;

    wait_state(&c, &id, RunState::Stalled).await;
    wait_state(&c, &id, RunState::Escalated).await;
    // The `escalated` event and the notification follow the state change.
    let v = common::poll_until(
        Duration::from_millis(25),
        || async {
            let v = view(&c, &id).await;
            (count(&v, EventType::Escalated) == 1 && !sent.lock().unwrap().is_empty()).then_some(v)
        },
        || {
            format!(
                "run {id} never recorded Escalated with notification within {:?}",
                common::WAIT_TIMEOUT
            )
        },
    )
    .await;
    assert_eq!(count(&v, EventType::StallDetected), 1);
    assert_eq!(count(&v, EventType::NudgeSent), 3);
    assert_eq!(count(&v, EventType::Escalated), 1);
    {
        let sent = sent.lock().unwrap();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].0, "so: escalated");
        assert!(sent[0].1.starts_with("stally"));
        assert!(!sent[0].1.contains(PROMPT));
    }
    let msgs = env.store().list_messages_by_run(&id, 100).unwrap();
    assert_eq!(
        msgs.iter().filter(|m| m.kind == MessageKind::Nudge).count(),
        3
    );
    assert!(
        msgs.iter()
            .any(|m| m.kind == MessageKind::Message && m.body.contains("stalled"))
    );

    // The harness speaks again: the run is running (and then finishes).
    wait_state(&c, &id, RunState::Succeeded).await;
    let v = view(&c, &id).await;
    assert!(
        v.recent_events
            .iter()
            .any(|e| e.event_type == EventType::StateChanged
                && e.data["from"] == "escalated"
                && e.data["to"] == "running")
    );
    assert_eq!(
        env.launches("claude-a")[0]
            .1
            .iter()
            .filter(|l| l.contains("Status?"))
            .count(),
        3
    );
    h.shutdown().await;
}
