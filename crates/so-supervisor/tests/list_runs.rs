#![cfg(unix)]
#![allow(clippy::unwrap_used)]
mod common;

use std::collections::HashSet;

use chrono::{Duration as ChronoDuration, SubsecRound, Utc};
use common::*;
use serde_json::json;
use so_core::proto::{INVALID_PARAMS, ListRunsParams, ListRunsResult, METHOD_LIST_RUNS};
use so_core::{Harness, Isolation, RunState, new_id};
use so_store::{RunRow, SessionRow};
use so_supervisor::SupervisorClient;

#[allow(clippy::too_many_arguments)]
fn make_run(
    id: &str,
    session_id: &str,
    parent_run_id: Option<&str>,
    depth: i64,
    state: RunState,
    cwd: Option<&str>,
    worktree_repo: Option<&str>,
    prompt: Option<&str>,
    created_at: chrono::DateTime<Utc>,
) -> RunRow {
    RunRow {
        id: id.into(),
        session_id: session_id.into(),
        parent_run_id: parent_run_id.map(String::from),
        depth,
        name: Some(format!("name-{id}")),
        agent: None,
        choice_id: None,
        harness: Harness::Claude,
        account: Some("claude-a".into()),
        model: Some("claude-sonnet-4-6".into()),
        effort: None,
        cwd: cwd.map(String::from),
        worktree_path: None,
        branch: Some(format!("so/{id}")),
        native_session_id: None,
        state,
        review: false,
        output_schema: None,
        result_json: Some("{\"secret_body\":\"do-not-leak\"}".into()),
        checkpoints_json: None,
        report_json: None,
        error_kind: None,
        prompt: prompt.map(String::from),
        created_at,
        started_at: None,
        finished_at: None,
        isolation: Isolation::None,
        max_turns: None,
        worktree_base: None,
        worktree_repo: worktree_repo.map(String::from),
        timeout_ms: None,
    }
}

fn insert_session(store: &so_store::Store) -> String {
    let s = SessionRow {
        id: new_id(),
        kind: so_core::SessionKind::Orchestrator,
        client: "test".into(),
        cwd: None,
        account: None,
        pid: None,
        started_at: Utc::now().trunc_subsecs(6),
        ended_at: None,
        status: "active".into(),
    };
    let id = s.id.clone();
    store.insert_session(&s).unwrap();
    id
}

#[tokio::test]
async fn list_runs_filters_and_summary_redaction() {
    let env = Env::new();
    let h = env.start().await;
    let store = env.store();

    let s1 = insert_session(&store);
    let s2 = insert_session(&store);
    // Canonical base: on macOS the temp dir sits behind the /var -> /private/var symlink, and
    // runs record canonical paths.
    let base = std::fs::canonicalize(env.dir.path()).unwrap();
    let repo_dir = base.join("my-repo");
    let sub_dir = repo_dir.join("crates/app");
    let sibling_dir = base.join("my-repo-two");
    let link_dir = base.join("repo-link");
    std::fs::create_dir_all(&sub_dir).unwrap();
    std::fs::create_dir_all(&sibling_dir).unwrap();
    std::os::unix::fs::symlink(&repo_dir, &link_dir).unwrap();

    let t0 = Utc::now().trunc_subsecs(6) - ChronoDuration::seconds(60);
    let t1 = t0 + ChronoDuration::seconds(20);
    let t2 = t0 + ChronoDuration::seconds(40);

    let long_secret_prompt = format!("Bearer tok-secret-123 {} end", "a".repeat(240));
    let runs = [
        make_run(
            "r1",
            &s1,
            None,
            1,
            RunState::Running,
            Some(repo_dir.to_str().unwrap()),
            None,
            Some(&long_secret_prompt),
            t0,
        ),
        make_run(
            "r2",
            &s1,
            Some("r1"),
            2,
            RunState::Succeeded,
            Some(sub_dir.to_str().unwrap()),
            None,
            Some("child task"),
            t1,
        ),
        make_run(
            "r3",
            &s1,
            Some("r1"),
            2,
            RunState::Failed,
            Some("/tmp/elsewhere"),
            Some(repo_dir.to_str().unwrap()),
            Some("worktree repo match"),
            t1,
        ),
        make_run(
            "r4",
            &s2,
            None,
            1,
            RunState::Queued,
            Some(sibling_dir.to_str().unwrap()),
            None,
            None,
            t2,
        ),
    ];
    for r in &runs {
        store.insert_run(r).unwrap();
    }

    let inspect = env.inspect_client(&h).await;

    // Unknown fields rejected.
    let err = inspect
        .call::<_, ListRunsResult>(METHOD_LIST_RUNS, json!({"unknown": 1}))
        .await
        .unwrap_err();
    assert_eq!(rpc_code(err), INVALID_PARAMS);

    // Filter by states.
    let res = inspect
        .list_runs(&ListRunsParams {
            states: vec![RunState::Succeeded, RunState::Failed],
            ..Default::default()
        })
        .await
        .unwrap();
    let ids: Vec<_> = res.runs.iter().map(|r| r.id.as_str()).collect();
    assert_eq!(ids, vec!["r3", "r2"]);

    // Filter by session.
    let res = inspect
        .list_runs(&ListRunsParams {
            session: Some(s2.clone()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(res.runs.len(), 1);
    assert_eq!(res.runs[0].id, "r4");

    // Filter by repo with symlink + trailing dot-dot normalization: matches r1, r2, r3, not r4.
    let messy_repo = format!("{}/crates/..", link_dir.display());
    let res = inspect
        .list_runs(&ListRunsParams {
            repo: Some(messy_repo),
            ..Default::default()
        })
        .await
        .unwrap();
    let ids: Vec<_> = res.runs.iter().map(|r| r.id.as_str()).collect();
    assert_eq!(ids, vec!["r3", "r2", "r1"]);

    // Filter by parent_run + since.
    let res = inspect
        .list_runs(&ListRunsParams {
            parent_run: Some("r1".into()),
            since: Some(t1),
            ..Default::default()
        })
        .await
        .unwrap();
    let ids: Vec<_> = res.runs.iter().map(|r| r.id.as_str()).collect();
    assert_eq!(ids, vec!["r3", "r2"]);

    // Summary redacts title, truncates <=200 chars, and never leaks result_json.
    let all = inspect.list_runs(&ListRunsParams::default()).await.unwrap();
    let r1_sum = all.runs.iter().find(|r| r.id == "r1").unwrap();
    let title = r1_sum.title.as_deref().unwrap();
    assert!(title.starts_with("Bearer [REDACTED] "));
    assert!(!title.contains("tok-secret-123"));
    assert!(title.chars().count() <= 200);
    let wire = serde_json::to_string(&all).unwrap();
    assert!(!wire.contains("do-not-leak"));

    h.shutdown().await;
}

#[tokio::test]
async fn list_runs_cursor_paging_and_stable_order() {
    let env = Env::new();
    let h = env.start().await;
    let store = env.store();
    let sid = insert_session(&store);
    let base = Utc::now().trunc_subsecs(6) - ChronoDuration::seconds(100);

    // 13 runs across 4 timestamp buckets so ties on created_at are exercised.
    for i in 0..13 {
        let ts = base + ChronoDuration::seconds((i / 4) as i64 * 10);
        let r = make_run(
            &format!("run-{i:02}"),
            &sid,
            None,
            1,
            RunState::Succeeded,
            None,
            None,
            None,
            ts,
        );
        store.insert_run(&r).unwrap();
    }

    let inspect = env.inspect_client(&h).await;

    // Invalid cursor returns INVALID_PARAMS.
    let err = inspect
        .list_runs(&ListRunsParams {
            cursor: Some("not-hex".into()),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(rpc_code(err), INVALID_PARAMS);

    let mut seen = Vec::new();
    let mut cursor = None;
    let mut page_sizes = Vec::new();
    loop {
        let page = inspect
            .list_runs(&ListRunsParams {
                limit: Some(5),
                cursor: cursor.clone(),
                ..Default::default()
            })
            .await
            .unwrap();
        page_sizes.push(page.runs.len());
        seen.extend(page.runs.into_iter().map(|r| r.id));
        match page.next_cursor {
            Some(c) => cursor = Some(c),
            None => break,
        }
    }
    assert_eq!(page_sizes, vec![5, 5, 3]);
    assert_eq!(seen.len(), 13);
    assert_eq!(seen.iter().collect::<HashSet<_>>().len(), 13);
    // Bucket 3 (i=12), bucket 2 (11..8), bucket 1 (7..4), bucket 0 (3..0).
    assert_eq!(
        seen,
        vec![
            "run-12", "run-11", "run-10", "run-09", "run-08", "run-07", "run-06", "run-05",
            "run-04", "run-03", "run-02", "run-01", "run-00",
        ]
    );

    // Limit 0 clamps to 1.
    let one = inspect
        .list_runs(&ListRunsParams {
            limit: Some(0),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(one.runs.len(), 1);
    assert!(one.next_cursor.is_some());

    h.shutdown().await;
}

#[tokio::test]
async fn list_runs_visibility_inspect_session_and_run_caller() {
    let env = Env::new();
    let h = env.start().await;
    let store = env.store();

    let sess_a = env.client(&h).await;
    let sess_a_id = sess_a
        .hello("extra", "/", None, None)
        .await
        .err()
        .map(|_| ());
    let _ = sess_a_id;
    // Connect clean clients to know exact session ids.
    let ca = SupervisorClient::connect(h.socket_path()).await.unwrap();
    let ha = ca
        .hello("orch-a", env.repo.to_str().unwrap(), None, None)
        .await
        .unwrap();
    let cb = SupervisorClient::connect(h.socket_path()).await.unwrap();
    let hb = cb
        .hello("orch-b", env.repo.to_str().unwrap(), None, None)
        .await
        .unwrap();
    let inspect = env.inspect_client(&h).await;

    let t = Utc::now().trunc_subsecs(6);
    let r_a1 = make_run(
        "a-root",
        &ha.session_id,
        None,
        1,
        RunState::Running,
        None,
        None,
        None,
        t,
    );
    let r_a1_child = make_run(
        "a-child",
        &ha.session_id,
        Some("a-root"),
        2,
        RunState::Running,
        None,
        None,
        None,
        t + ChronoDuration::seconds(1),
    );
    let r_a2_sib = make_run(
        "a-sibling",
        &ha.session_id,
        None,
        1,
        RunState::Running,
        None,
        None,
        None,
        t + ChronoDuration::seconds(2),
    );
    let r_b1 = make_run(
        "b-root",
        &hb.session_id,
        None,
        1,
        RunState::Running,
        None,
        None,
        None,
        t + ChronoDuration::seconds(3),
    );
    for r in [&r_a1, &r_a1_child, &r_a2_sib, &r_b1] {
        store.insert_run(r).unwrap();
    }
    seed_run_identity(&store, &env.paths, &r_a1.id);

    // Inspect sees all 4 runs.
    let all = inspect.list_runs(&ListRunsParams::default()).await.unwrap();
    assert_eq!(
        all.runs.iter().map(|r| r.id.as_str()).collect::<Vec<_>>(),
        vec!["b-root", "a-sibling", "a-child", "a-root"]
    );

    // Session A sees only Session A runs; filtering for Session B yields an empty page.
    let a_only = ca.list_runs(&ListRunsParams::default()).await.unwrap();
    assert_eq!(
        a_only
            .runs
            .iter()
            .map(|r| r.id.as_str())
            .collect::<Vec<_>>(),
        vec!["a-sibling", "a-child", "a-root"]
    );
    let cross = ca
        .list_runs(&ListRunsParams {
            session: Some(hb.session_id.clone()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(cross.runs.is_empty());
    assert!(cross.next_cursor.is_none());

    // Run caller a-root sees only itself and its descendants.
    let run_client = SupervisorClient::connect(h.socket_path()).await.unwrap();
    hello_run(&run_client, &store, &env.paths, &r_a1.id).await;
    let sub = run_client
        .list_runs(&ListRunsParams::default())
        .await
        .unwrap();
    assert_eq!(
        sub.runs.iter().map(|r| r.id.as_str()).collect::<Vec<_>>(),
        vec!["a-child", "a-root"]
    );
    let cross_run = run_client
        .list_runs(&ListRunsParams {
            session: Some(hb.session_id.clone()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(cross_run.runs.is_empty());

    drop(sess_a);
    h.shutdown().await;
}
