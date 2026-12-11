use super::*;

// -------------------------------------------------------------- review gate

#[tokio::test]
async fn review_passes_then_accept() {
    let env = Env::new();
    env.simple("claude-a", 2, &ok_script(&[]));
    let h = env.start().await;
    let c = env.client(&h).await;
    let mut p = env.params("claude-a");
    p.review = true;
    p.checks = vec!["cmd:true".into()];
    let id = spawn(&c, p).await;
    // The gate wakes wait_agent.
    let w = wait_for(&c, &[&id], common::WAIT_TIMEOUT_MS).await;
    assert!(w.finished.is_empty());
    assert_eq!(w.updates.len(), 1);
    assert_eq!(w.updates[0].data["to"], "pending_review");
    let v = wait_state(&c, &id, RunState::PendingReview).await;
    let check = v
        .recent_events
        .iter()
        .find(|e| e.event_type == EventType::CheckResult)
        .unwrap();
    assert_eq!(check.data["name"], "cmd:true");
    assert_eq!(check.data["ok"], true);
    assert!(v.result.is_some());
    let msgs = read_until_result(&c).await;
    assert!(
        msgs.messages
            .iter()
            .any(|m| m.kind == MessageKind::Result && m.body.contains("ready for review"))
    );
    // Only an accepted run succeeds.
    assert_eq!(wait_for(&c, &[&id], 200).await.updates.len(), 1);

    let _: AckResult = c
        .call(METHOD_ACCEPT_RUN, RunRef { run: id.clone() })
        .await
        .unwrap();
    let v = wait_state(&c, &id, RunState::Succeeded).await;
    assert_eq!(count(&v, EventType::ReviewAccepted), 1);
    assert!(v.result.is_some());
    // Accepting twice is an error.
    let e = c
        .call::<_, AckResult>(METHOD_ACCEPT_RUN, RunRef { run: id.clone() })
        .await
        .unwrap_err();
    assert!(matches!(e, ClientError::Rpc(_)));
    h.shutdown().await;
}

#[tokio::test]
async fn failed_shell_check_uses_the_configured_attempt_limit() {
    let env = Env::new();
    let steps: Vec<Value> = [expect(PROMPT)]
        .into_iter()
        .chain(turn())
        .chain([expect("did not pass")])
        .chain(turn())
        .chain([expect("did not pass")])
        .chain(turn())
        .collect();
    env.simple("claude-a", 2, &script(&steps));
    let h = env.start().await;
    let c = env.client(&h).await;
    let mut p = env.params("claude-a");
    p.review = true;
    p.checks = vec!["cmd:echo broken >&2; false".into()];
    let id = spawn(&c, p).await;
    let v = wait_state(&c, &id, RunState::PendingReview).await;
    assert_eq!(count(&v, EventType::CheckResult), 3);
    assert!(
        v.recent_events
            .iter()
            .all(|e| e.event_type != EventType::CheckResult || e.data["ok"] == false)
    );
    let sent: Vec<String> = env.launches("claude-a")[0]
        .1
        .iter()
        .filter(|l| l.contains("did not pass"))
        .cloned()
        .collect();
    assert_eq!(sent.len(), 2);
    assert!(sent[0].contains("broken"));
    let msgs = read_until_result(&c).await;
    let report = msgs
        .messages
        .iter()
        .find(|m| m.kind == MessageKind::Result)
        .unwrap();
    assert!(report.body.contains("checks failed") && report.body.contains("broken"));
    cancel(&c, &id).await;
    h.shutdown().await;
}

fn write_fake_gh(dir: &Path, body: &str) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let p = dir.join("gh");
    std::fs::write(&p, format!("#!/bin/sh\n{body}\n")).unwrap();
    let mut perms = std::fs::metadata(&p).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&p, perms).unwrap();
    p
}

#[tokio::test]
async fn ci_fails_twice_then_passes_continues_with_extracted_error() {
    let env = Env::new();
    let log_file = env.home.join("rust-compile.log");
    std::fs::write(&log_file, include_str!("../fixtures/ci/rust-compile.log")).unwrap();
    let count_file = env.home.join("gh-checks-count");
    let fail_json = r#"[{"name":"rust","state":"FAILURE","bucket":"fail","link":"https://github.com/org/repo/actions/runs/100/job/200","workflow":"CI"}]"#;
    let pass_json = r#"[{"name":"rust","state":"SUCCESS","bucket":"pass","link":"https://github.com/org/repo/actions/runs/100/job/200","workflow":"CI"}]"#;
    let gh = write_fake_gh(
        &env.home,
        &format!(
            r#"case "$1 $2" in
  "pr view") echo '{{"number":42}}' ;;
  "pr checks")
    n=0; [ -f "{cnt}" ] && n=$(cat "{cnt}"); n=$((n + 1)); echo "$n" > "{cnt}"
    if [ "$n" -le 2 ]; then echo '{fail}'; exit 1; else echo '{pass}'; fi ;;
  "run view") cat "{log}" ;;
  *) echo "unexpected gh $*" >&2; exit 2 ;;
esac"#,
            cnt = count_file.display(),
            fail = fail_json,
            pass = pass_json,
            log = log_file.display(),
        ),
    );
    let steps: Vec<Value> = [expect(PROMPT)]
        .into_iter()
        .chain(turn())
        .chain([expect("mismatched types")])
        .chain(turn())
        .chain([expect("mismatched types")])
        .chain(turn())
        .collect();
    env.simple("claude-a", 2, &script(&steps));
    let h = env.start().await;
    h.state().runs.set_gh_program(gh);
    let c = env.client(&h).await;
    let mut p = env.params("claude-a");
    p.isolation = Some(Isolation::Worktree);
    p.review = true;
    p.checks = vec!["ci".into()];
    let id = spawn(&c, p).await;
    let _ = wait_state(&c, &id, RunState::PendingReview).await;
    let msgs = read_until_result(&c).await;
    let v = view(&c, &id).await;
    let oks: Vec<bool> = v
        .recent_events
        .iter()
        .filter(|e| e.event_type == EventType::CheckResult)
        .map(|e| e.data["ok"].as_bool().unwrap())
        .collect();
    assert_eq!(oks, [false, false, true]);
    let state_ev = v
        .recent_events
        .iter()
        .rfind(|e| e.event_type == EventType::StateChanged && e.data["to"] == "pending_review")
        .unwrap();
    assert!(state_ev.data.get("blocked").is_none());
    let sent: Vec<String> = env.launches("claude-a")[0]
        .1
        .iter()
        .filter(|l| l.contains("did not pass"))
        .cloned()
        .collect();
    assert_eq!(sent.len(), 2);
    assert!(sent[0].contains("mismatched types"));
    let report = msgs
        .messages
        .iter()
        .find(|m| m.kind == MessageKind::Result)
        .unwrap();
    assert!(!report.body.contains("Blocked"));
    cancel(&c, &id).await;
    h.shutdown().await;
}

#[tokio::test]
async fn ci_always_fails_marks_blocked_after_attempts() {
    let env = Env::new();
    let log_file = env.home.join("rust-compile.log");
    std::fs::write(&log_file, include_str!("../fixtures/ci/rust-compile.log")).unwrap();
    let fail_json = r#"[{"name":"rust","state":"FAILURE","bucket":"fail","link":"https://github.com/org/repo/actions/runs/100/job/200","workflow":"CI"}]"#;
    let gh = write_fake_gh(
        &env.home,
        &format!(
            r#"case "$1 $2" in
  "pr view") echo '{{"number":42}}' ;;
  "pr checks") echo '{fail}'; exit 1 ;;
  "run view") cat "{log}" ;;
  *) echo "unexpected gh $*" >&2; exit 2 ;;
esac"#,
            fail = fail_json,
            log = log_file.display(),
        ),
    );
    let steps: Vec<Value> = [expect(PROMPT)]
        .into_iter()
        .chain(turn())
        .chain([expect("did not pass")])
        .chain(turn())
        .chain([expect("did not pass")])
        .chain(turn())
        .collect();
    env.simple("claude-a", 2, &script(&steps));
    let h = env.start().await;
    h.state().runs.set_gh_program(gh);
    let c = env.client(&h).await;
    let mut p = env.params("claude-a");
    p.isolation = Some(Isolation::Worktree);
    p.review = true;
    p.checks = vec!["ci".into()];
    let id = spawn(&c, p).await;
    let _ = wait_state(&c, &id, RunState::PendingReview).await;
    let msgs = read_until_result(&c).await;
    let v = view(&c, &id).await;
    assert_eq!(count(&v, EventType::CheckResult), 3);
    let state_ev = v
        .recent_events
        .iter()
        .rfind(|e| e.event_type == EventType::StateChanged && e.data["to"] == "pending_review")
        .unwrap();
    assert_eq!(state_ev.data["blocked"]["status"], "blocked");
    let blocker = state_ev.data["blocked"]["blockers"][0].as_str().unwrap();
    assert!(blocker.contains("mismatched types"), "{blocker}");
    let report = msgs
        .messages
        .iter()
        .find(|m| m.kind == MessageKind::Result)
        .unwrap();
    assert!(
        report.body.contains("Blocked after 2 attempt(s)."),
        "{}",
        report.body
    );
    cancel(&c, &id).await;
    h.shutdown().await;
}

#[tokio::test]
async fn per_spawn_check_attempts_zero_blocks_immediately() {
    let env = Env::new();
    let log_file = env.home.join("rust-compile.log");
    std::fs::write(&log_file, include_str!("../fixtures/ci/rust-compile.log")).unwrap();
    let fail_json = r#"[{"name":"rust","state":"FAILURE","bucket":"fail","link":"https://github.com/org/repo/actions/runs/100/job/200","workflow":"CI"}]"#;
    let gh = write_fake_gh(
        &env.home,
        &format!(
            r#"case "$1 $2" in
  "pr view") echo '{{"number":42}}' ;;
  "pr checks") echo '{fail}'; exit 1 ;;
  "run view") cat "{log}" ;;
  *) echo "unexpected gh $*" >&2; exit 2 ;;
esac"#,
            fail = fail_json,
            log = log_file.display(),
        ),
    );
    let steps: Vec<Value> = [expect(PROMPT)].into_iter().chain(turn()).collect();
    env.simple("claude-a", 2, &script(&steps));
    let h = env.start().await;
    h.state().runs.set_gh_program(gh);
    let c = env.client(&h).await;
    let mut p = env.params("claude-a");
    p.isolation = Some(Isolation::Worktree);
    p.review = true;
    p.checks = vec!["ci".into()];
    p.check_attempts = Some(0);
    let id = spawn(&c, p).await;
    let _ = wait_state(&c, &id, RunState::PendingReview).await;
    let msgs = read_until_result(&c).await;
    let v = view(&c, &id).await;
    assert_eq!(count(&v, EventType::CheckResult), 1);
    let sent: Vec<String> = env.launches("claude-a")[0]
        .1
        .iter()
        .filter(|l| l.contains("did not pass"))
        .cloned()
        .collect();
    assert!(sent.is_empty());
    let state_ev = v
        .recent_events
        .iter()
        .rfind(|e| e.event_type == EventType::StateChanged && e.data["to"] == "pending_review")
        .unwrap();
    assert_eq!(state_ev.data["blocked"]["status"], "blocked");
    let report = msgs
        .messages
        .iter()
        .find(|m| m.kind == MessageKind::Result)
        .unwrap();
    assert!(
        report.body.contains("Blocked after 0 attempt(s)."),
        "{}",
        report.body
    );
    cancel(&c, &id).await;
    h.shutdown().await;
}

#[tokio::test]
async fn ci_waits_for_pending_checks_then_passes() {
    let mut env = Env::new();
    env.config.review.ci_wait_secs = 5;
    let count_file = env.home.join("gh-checks-count");
    let pending_json = r#"[{"name":"rust","state":"PENDING","bucket":"pending","link":"https://github.com/org/repo/actions/runs/100/job/200","workflow":"CI"}]"#;
    let pass_json = r#"[{"name":"rust","state":"SUCCESS","bucket":"pass","link":"https://github.com/org/repo/actions/runs/100/job/200","workflow":"CI"}]"#;
    let gh = write_fake_gh(
        &env.home,
        &format!(
            r#"case "$1 $2" in
  "pr view") echo '{{"number":42}}' ;;
  "pr checks")
    n=0; [ -f "{cnt}" ] && n=$(cat "{cnt}"); n=$((n + 1)); echo "$n" > "{cnt}"
    if [ "$n" -eq 1 ]; then echo '[]';
    elif [ "$n" -eq 2 ]; then echo '{pending}'; exit 1;
    else echo '{pass}'; fi ;;
  *) echo "unexpected gh $*" >&2; exit 2 ;;
esac"#,
            cnt = count_file.display(),
            pending = pending_json,
            pass = pass_json,
        ),
    );
    let steps: Vec<Value> = [expect(PROMPT)].into_iter().chain(turn()).collect();
    env.simple("claude-a", 2, &script(&steps));
    let h = env.start().await;
    h.state().runs.set_gh_program(gh);
    h.state()
        .runs
        .set_ci_poll_interval(Duration::from_millis(20));
    let c = env.client(&h).await;
    let mut p = env.params("claude-a");
    p.isolation = Some(Isolation::Worktree);
    p.review = true;
    p.checks = vec!["ci".into()];
    let id = spawn(&c, p).await;
    let v = wait_state(&c, &id, RunState::PendingReview).await;
    let oks: Vec<bool> = v
        .recent_events
        .iter()
        .filter(|e| e.event_type == EventType::CheckResult)
        .map(|e| e.data["ok"].as_bool().unwrap())
        .collect();
    assert_eq!(oks, [true]);
    assert_eq!(std::fs::read_to_string(&count_file).unwrap().trim(), "3");
    cancel(&c, &id).await;
    h.shutdown().await;
}

#[tokio::test]
async fn pr_threads_failure_detail_is_short_form() {
    let env = Env::new();
    let threads_file = env.home.join("threads.json");
    std::fs::write(&threads_file, include_str!("../fixtures/ci/threads.json")).unwrap();
    let count_file = env.home.join("gh-threads-count");
    let ok_json = r#"{"data":{"repository":{"pullRequest":{"reviewDecision":"APPROVED","reviewThreads":{"pageInfo":{"hasNextPage":false},"nodes":[]}}}}}"#;
    let gh = write_fake_gh(
        &env.home,
        &format!(
            r#"case "$1 $2" in
  "pr view") echo '{{"number":42}}' ;;
  "api graphql")
    n=0; [ -f "{cnt}" ] && n=$(cat "{cnt}"); n=$((n + 1)); echo "$n" > "{cnt}"
    if [ "$n" -eq 1 ]; then cat "{threads}"; else echo '{ok}'; fi ;;
  *) echo "unexpected gh $*" >&2; exit 2 ;;
esac"#,
            cnt = count_file.display(),
            threads = threads_file.display(),
            ok = ok_json,
        ),
    );
    let steps: Vec<Value> = [expect(PROMPT)]
        .into_iter()
        .chain(turn())
        .chain([expect("@bob:")])
        .chain(turn())
        .collect();
    env.simple("claude-a", 2, &script(&steps));
    let h = env.start().await;
    h.state().runs.set_gh_program(gh);
    let c = env.client(&h).await;
    let mut p = env.params("claude-a");
    p.isolation = Some(Isolation::Worktree);
    p.review = true;
    p.checks = vec!["pr_threads".into()];
    let id = spawn(&c, p).await;
    let v = wait_state(&c, &id, RunState::PendingReview).await;
    let oks: Vec<bool> = v
        .recent_events
        .iter()
        .filter(|e| e.event_type == EventType::CheckResult)
        .map(|e| e.data["ok"].as_bool().unwrap())
        .collect();
    assert_eq!(oks, [false, true]);
    let sent: Vec<String> = env.launches("claude-a")[0]
        .1
        .iter()
        .filter(|l| l.contains("did not pass"))
        .cloned()
        .collect();
    assert_eq!(sent.len(), 1);
    assert!(
        sent[0].contains("crates/so-supervisor/src/runs/review.rs:274 @bob:"),
        "{}",
        sent[0]
    );
    cancel(&c, &id).await;
    h.shutdown().await;
}

#[tokio::test]
async fn child_fixes_the_check_after_the_message() {
    let env = Env::new();
    let marker = env.repo.join("fixed.marker");
    let steps: Vec<Value> = [expect(PROMPT)]
        .into_iter()
        .chain(turn())
        .chain([
            expect("did not pass"),
            json!({"shell": format!("touch {}", marker.display())}),
        ])
        .chain(turn())
        .collect();
    env.simple("claude-a", 2, &script(&steps));
    let h = env.start().await;
    let c = env.client(&h).await;
    let mut p = env.params("claude-a");
    p.review = true;
    p.checks = vec![format!("cmd:test -f {}", marker.display())];
    let id = spawn(&c, p).await;
    let v = wait_state(&c, &id, RunState::PendingReview).await;
    let oks: Vec<bool> = v
        .recent_events
        .iter()
        .filter(|e| e.event_type == EventType::CheckResult)
        .map(|e| e.data["ok"].as_bool().unwrap())
        .collect();
    assert_eq!(oks, [false, true]);
    let msgs = read_until_result(&c).await;
    assert!(
        msgs.messages
            .iter()
            .any(|m| m.body.contains("ready for review") && !m.body.contains("failed"))
    );
    cancel(&c, &id).await;
    h.shutdown().await;
}

#[tokio::test]
async fn reject_sends_feedback_on_the_same_session() {
    let env = Env::new();
    let resume = script(
        &[expect("rename it")]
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
    let native = env
        .store()
        .get_run(&id)
        .unwrap()
        .unwrap()
        .native_session_id
        .unwrap();

    let _: AckResult = c
        .call(
            METHOD_REJECT_RUN,
            RejectParams {
                run: id.clone(),
                feedback: "rename it".into(),
            },
        )
        .await
        .unwrap();
    // Running again on the resumed session, and at the gate again after its next turn.
    let v = common::poll_until(
        Duration::from_millis(25),
        || async {
            let v = view(&c, &id).await;
            (v.state == RunState::PendingReview && count(&v, EventType::AttemptStarted) == 2)
                .then_some(v)
        },
        || {
            format!(
                "rejected run {id} never reached PendingReview with 2 attempts within {:?}",
                common::WAIT_TIMEOUT
            )
        },
    )
    .await;
    assert_eq!(count(&v, EventType::ReviewRejected), 1);
    assert!(
        v.recent_events
            .iter()
            .any(|e| e.event_type == EventType::StateChanged
                && e.data["from"] == "pending_review"
                && e.data["to"] == "running")
    );
    let launches = env.launches("claude-a");
    let argv = &launches[1].0;
    let i = argv.iter().position(|a| a == "--resume").unwrap();
    assert_eq!(argv[i + 1], native);
    assert!(launches[1].1.iter().any(|l| l.contains("rename it")));
    let _: AckResult = c
        .call(METHOD_ACCEPT_RUN, RunRef { run: id.clone() })
        .await
        .unwrap();
    wait_state(&c, &id, RunState::Succeeded).await;
    h.shutdown().await;
}
