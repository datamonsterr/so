use super::*;

// ------------------------------------------------------------------ nesting

#[tokio::test]
async fn a_depth_one_run_spawns_and_waits_for_a_depth_two_child() {
    let env = Env::new();
    env.simple("claude-a", 4, &idle_script());
    env.simple("claude-b", 4, &ok_script(&[]));
    let h = env.start().await;
    let c = env.client(&h).await;
    let parent = spawn(&c, env.params("claude-a")).await;
    wait_state(&c, &parent, RunState::Running).await;

    // The run's own MCP process: same session, acting for the run.
    let mine = Arc::new(env.as_run(&h, &parent).await);
    let mut p = env.params("claude-b");
    p.wait = true;
    let r: SpawnResult = mine.call(METHOD_SPAWN_AGENT, p).await.unwrap();
    assert_eq!(r.state, RunState::Succeeded);
    let kid = view(&c, &r.run_id).await;
    assert_eq!(kid.depth, 2);
    assert_eq!(kid.parent_run.as_deref(), Some(parent.as_str()));

    // Waiting on a child that is still running puts the run in `waiting`.
    env.simple("claude-c", 4, &idle_script());
    let mut p = env.params("claude-c");
    p.wait = false;
    let slow = spawn(&mine, p).await;
    wait_state(&c, &slow, RunState::Running).await;
    let waiter = {
        let (mine, slow) = (mine.clone(), slow.clone());
        tokio::spawn(async move { wait_for(&mine, &[&slow], common::WAIT_TIMEOUT_MS).await })
    };
    wait_state(&c, &parent, RunState::Waiting).await;
    // Cancelling the parent covers its subtree.
    cancel(&c, &parent).await;
    wait_state(&c, &parent, RunState::Cancelled).await;
    wait_state(&c, &slow, RunState::Cancelled).await;
    drop(waiter);
    h.shutdown().await;
}
