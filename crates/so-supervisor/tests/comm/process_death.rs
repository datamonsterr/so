use super::*;

// ------------------------------------------------------------ process death

#[tokio::test]
async fn a_dead_process_is_resumed_once() {
    let env = Env::new();
    let first = script(&[
        expect(PROMPT),
        json!({"stdout": first_turn()[0]}),
        json!({"exit": 1}),
    ]);
    let resume = script(
        &[expect("stopped unexpectedly")]
            .into_iter()
            .chain(turn())
            .collect::<Vec<_>>(),
    );
    env.account("claude-a", 2, &first, Some(&resume), None);
    let h = env.start().await;
    let c = env.client(&h).await;
    let id = spawn(&c, env.params("claude-a")).await;
    let w = wait_for(&c, &[&id], common::WAIT_TIMEOUT_MS).await;
    assert_eq!(w.finished, std::slice::from_ref(&id));
    let v = wait_state(&c, &id, RunState::Succeeded).await;
    assert_eq!(count(&v, EventType::AttemptStarted), 2);
    assert_eq!(env.launches("claude-a").len(), 2);
    assert!(
        env.launches("claude-a")[1]
            .0
            .contains(&"--resume".to_string())
    );
    h.shutdown().await;
}

#[tokio::test]
async fn a_second_death_fails_the_run() {
    let env = Env::new();
    let dies = script(&[
        expect(PROMPT),
        json!({"stdout": first_turn()[0]}),
        json!({"exit": 1}),
    ]);
    let dies_again = script(&[expect("stopped unexpectedly"), json!({"exit": 1})]);
    env.account("claude-a", 2, &dies, Some(&dies_again), None);
    let h = env.start().await;
    let c = env.client(&h).await;
    let id = spawn(&c, env.params("claude-a")).await;
    let v = wait_state(&c, &id, RunState::Failed).await;
    assert_eq!(count(&v, EventType::AttemptStarted), 2);
    assert_eq!(env.launches("claude-a").len(), 2);
    h.shutdown().await;
}
