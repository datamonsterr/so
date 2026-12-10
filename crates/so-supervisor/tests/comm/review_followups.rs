use super::*;

// ------------------------------------------------------------ review follow-ups

#[tokio::test]
async fn a_review_run_at_the_gate_frees_its_slot_for_the_queue() {
    let env = Env::new();
    // One slot: the reviewing run, then a queued run that needs it.
    env.account("claude-a", 1, &ok_script(&[]), None, None);
    let h = env.start().await;
    let c = env.client(&h).await;
    let mut p = env.params("claude-a");
    p.review = true;
    let reviewed = spawn(&c, p).await;
    let queued = spawn(&c, env.params("claude-a")).await;
    wait_state(&c, &reviewed, RunState::PendingReview).await;
    // The queued run starts and finishes without anyone touching the reviewed one.
    wait_state(&c, &queued, RunState::Succeeded).await;
    assert_eq!(view(&c, &reviewed).await.state, RunState::PendingReview);
    h.shutdown().await;
}

#[tokio::test]
async fn a_message_to_a_run_at_the_gate_counts_as_a_rejection() {
    let env = Env::new();
    let resume = script(
        &[expect("change it")]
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
    send(&c, &id, "change it", None).await;
    let v = common::poll_until(
        Duration::from_millis(25),
        || async {
            let v = view(&c, &id).await;
            (count(&v, EventType::AttemptStarted) == 2 && v.state == RunState::PendingReview)
                .then_some(v)
        },
        || {
            format!(
                "run {id} never resumed to PendingReview with 2 attempts within {:?}",
                common::WAIT_TIMEOUT
            )
        },
    )
    .await;
    assert_eq!(count(&v, EventType::ReviewRejected), 1);
    h.shutdown().await;
}

#[tokio::test]
async fn accept_removes_a_kept_worktree_once_its_branch_is_merged() {
    let env = Env::new();
    env.simple("claude-a", 2, &ok_script(&[commit_step()]));
    let h = env.start().await;
    let c = env.client(&h).await;
    let mut p = env.params("claude-a");
    p.review = true;
    p.isolation = Some(Isolation::Worktree);
    let unmerged = spawn(&c, p.clone()).await;
    wait_state(&c, &unmerged, RunState::PendingReview).await;
    let _: AckResult = c
        .call(
            METHOD_ACCEPT_RUN,
            RunRef {
                run: unmerged.clone(),
            },
        )
        .await
        .unwrap();
    // Committed work that is neither merged nor pushed stays.
    let v = wait_state(&c, &unmerged, RunState::Succeeded).await;
    assert!(Path::new(&v.worktree.clone().unwrap()).is_dir());

    let merged = spawn(&c, p).await;
    let v = wait_state(&c, &merged, RunState::PendingReview).await;
    let (wt, branch) = (v.worktree.clone().unwrap(), v.branch.clone().unwrap());
    assert!(Path::new(&wt).is_dir());
    git(&env.repo, &["merge", "-q", "--no-edit", &branch]);
    let _: AckResult = c
        .call(
            METHOD_ACCEPT_RUN,
            RunRef {
                run: merged.clone(),
            },
        )
        .await
        .unwrap();
    let v = wait_state(&c, &merged, RunState::Succeeded).await;
    assert!(
        !Path::new(&wt).exists(),
        "merged worktree should be removed"
    );
    assert_eq!(count(&v, EventType::WorktreeRemoved), 1);
    h.shutdown().await;
}
