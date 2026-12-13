#![cfg(unix)]
#![allow(clippy::unwrap_used)]
mod common;

use std::time::Duration;

use common::*;
use serde_json::json;
use so_core::proto::{
    CAP_EXCEEDED, METHOD_WAIT_AGENT, NOT_FOUND, NOTIFICATION_SUBSCRIPTION_EVENT, Notification,
    SubscribeParams, SubscriptionEvent, WaitParams, WaitResult,
};
use so_core::{EventType, Isolation, RunState};
use so_supervisor::SupervisorClient;
use tokio::sync::mpsc;

async fn next_sub_event(
    notes: &mut mpsc::UnboundedReceiver<Notification>,
    sub_id: &str,
) -> SubscriptionEvent {
    let deadline = tokio::time::Instant::now() + WAIT_TIMEOUT;
    loop {
        let note = tokio::time::timeout_at(deadline, notes.recv())
            .await
            .expect("timed out waiting for subscription event")
            .expect("notification channel closed");
        if note.method == NOTIFICATION_SUBSCRIPTION_EVENT {
            let ev: SubscriptionEvent = serde_json::from_value(note.params).unwrap();
            if ev.subscription_id == sub_id {
                return ev;
            }
        }
    }
}

#[tokio::test]
async fn subscribe_receives_fake_run_lifecycle_and_redacts_data() {
    let env = Env::new();
    env.account("claude-a", 4, &ok_script(&[]));
    let h = env.start().await;
    let c = env.client(&h).await;
    let mut notes = c.notifications().unwrap();

    let sub = c.subscribe(&SubscribeParams::default()).await.unwrap();
    let mut p = env.spawn_params("claude-a");
    p.isolation = Some(Isolation::None);
    p.prompt = Some(format!("{PROMPT} Bearer secret-val-999"));
    let spawned = spawn(&c, p).await;

    let mut types = Vec::new();
    let mut prev_seq = 0;
    loop {
        let ev = next_sub_event(&mut notes, &sub.subscription_id).await;
        assert!(ev.seq > prev_seq, "seq must increase");
        prev_seq = ev.seq;
        if ev.event.run_id.as_deref() == Some(spawned.run_id.as_str()) {
            let wire = serde_json::to_string(&ev.event.data).unwrap();
            assert!(!wire.contains("secret-val-999"), "leaked secret: {wire}");
            types.push(ev.event.event_type);
            if ev.event.event_type == EventType::RunFinished {
                break;
            }
        }
    }

    assert!(types.contains(&EventType::RunQueued), "{types:?}");
    assert!(types.contains(&EventType::StateChanged), "{types:?}");
    assert_eq!(*types.last().unwrap(), EventType::RunFinished);

    // Also verify redact_json on emitted event payloads containing API keys.
    h.state()
        .runs
        .emit(
            &ev_session(&c).await,
            Some(&spawned.run_id),
            EventType::Progress,
            json!({"step": "check", "token": "sk-secretkey1234567890"}),
        )
        .await;
    let redacted = loop {
        let ev = next_sub_event(&mut notes, &sub.subscription_id).await;
        if ev.event.event_type == EventType::Progress {
            break ev;
        }
    };
    assert_eq!(redacted.event.data["token"], "[REDACTED]");

    h.shutdown().await;
}

#[tokio::test]
async fn live_assistant_deltas_are_persisted_and_subscribed_before_reconcile() {
    let mut env = Env::new();
    env.config.disk.min_free_gb = 0;
    let frames = [
        json!({"type":"stream_event","event":{"type":"message_start","message":{"id":"msg-stream-4"}}}),
        json!({"type":"stream_event","event":{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"live "}}}),
        json!({"type":"stream_event","event":{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"Bearer token-secret-1234567890 tail "}}}),
        json!({"type":"stream_event","event":{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"sk-or-v1-abcdefgh123456"}}}),
        json!({"type":"stream_event","event":{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"partial"}}}),
        json!({"type":"stream_event","event":{"type":"content_block_start","index":1,"content_block":{"type":"tool_use","id":"tool-native-1","name":"Bash","input":{"command":"Bearer token-secret-1234567890"}}}}),
        json!({"type":"stream_event","event":{"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":r#"{"arg":"sk-or-v1-abcdefgh123456"}"#}}}),
        json!({"type":"stream_event","event":{"type":"content_block_stop","index":1}}),
        json!({"type":"assistant","message":{"id":"msg-stream-4","content":[{"type":"text","text":format!("live Bearer [REDACTED] tail [REDACTED]partial{}", "x".repeat(400))}]}}),
    ];
    let steps: Vec<_> = frames
        .into_iter()
        .map(|frame| json!({"stdout": frame}))
        .collect();
    env.account("claude-a", 4, &ok_script(&steps));
    let h = env.start().await;
    let c = env.client(&h).await;
    let mut notes = c.notifications().unwrap();
    let sub = c.subscribe(&SubscribeParams::default()).await.unwrap();
    let mut p = env.spawn_params("claude-a");
    p.isolation = Some(Isolation::None);
    let run = spawn(&c, p).await;
    let mut received = Vec::new();
    loop {
        let ev = next_sub_event(&mut notes, &sub.subscription_id).await;
        if ev.event.run_id.as_deref() != Some(&run.run_id) {
            continue;
        }
        received.push(ev.event);
        if received.last().unwrap().event_type == EventType::RunFinished {
            break;
        }
    }
    let delta: Vec<_> = received
        .iter()
        .filter(|e| e.event_type == EventType::AssistantDelta)
        .collect();
    let delta: Vec<_> = delta
        .iter()
        .copied()
        .filter(|e| e.data["item_id"] == "msg-stream-4")
        .collect();
    assert!(delta.len() >= 2);
    assert!(delta.iter().any(|e| e.data["text"] == "live "));
    let reconcile = received
        .iter()
        .position(|e| {
            e.event_type == EventType::AssistantMessage && e.data["item_id"] == "msg-stream-4"
        })
        .unwrap();
    assert!(
        received
            .iter()
            .position(|e| e.event_type == EventType::AssistantDelta)
            .unwrap()
            < reconcile
    );
    let streamed = delta
        .iter()
        .map(|e| e.data["text"].as_str().unwrap())
        .collect::<String>();
    assert!(
        streamed.starts_with("live "),
        "safe prefix is visible before completion"
    );
    assert!(!streamed.contains("token-secret-1234567890"));
    assert!(!streamed.contains("sk-or-v1-abcdefgh123456"));
    let final_text = received[reconcile].data["text"].as_str().unwrap();
    assert_eq!(
        final_text,
        format!(
            "live Bearer [REDACTED] tail [REDACTED]partial{}",
            "x".repeat(400)
        )
    );
    let mut replayed = String::new();
    for event in &received {
        match event.event_type {
            EventType::AssistantDelta if event.data["item_id"] == "msg-stream-4" => {
                replayed.push_str(event.data["text"].as_str().unwrap())
            }
            EventType::AssistantMessage if event.data["item_id"] == "msg-stream-4" => {
                replayed = event.data["text"].as_str().unwrap().to_owned()
            }
            _ => {}
        }
    }
    assert_eq!(replayed, final_text);
    assert!(!final_text.contains("token-secret-1234567890"));
    assert!(
        received
            .iter()
            .any(|e| e.event_type == EventType::ToolCallDelta
                && e.data["item_id"] == "tool-native-1")
    );
    assert!(received.iter().any(
        |e| e.event_type == EventType::ToolCallFinished && e.data["item_id"] == "tool-native-1"
    ));
    let session = received[0].session_id.clone();
    h.state().runs.emit(&session, Some(&run.run_id), EventType::ToolCallDelta, json!({"turn_id":"t","item_id":"tool-secret-check","name":"shell","content":{"command":"Bearer token-secret-1234567890"}})).await;
    let tool = loop {
        let ev = next_sub_event(&mut notes, &sub.subscription_id).await;
        if ev.event.run_id.as_deref() == Some(&run.run_id)
            && ev.event.event_type == EventType::ToolCallDelta
            && ev.event.data["item_id"] == "tool-secret-check"
        {
            break ev;
        }
    };
    assert_eq!(tool.event.data["content"]["command"], "Bearer [REDACTED]");
    let rows = h
        .state()
        .store
        .list_events_by_run(&run.run_id, 1000)
        .unwrap();
    for event in rows.iter().filter(|e| {
        matches!(
            e.event_type,
            EventType::AssistantDelta | EventType::AssistantMessage | EventType::ToolCallDelta
        )
    }) {
        let serialized = event.data.to_string();
        assert!(
            !serialized.contains("token-secret-1234567890"),
            "stored event leaked bearer: {serialized}"
        );
        assert!(
            !serialized.contains("sk-or-v1-abcdefgh123456"),
            "stored event leaked provider key: {serialized}"
        );
    }
    h.shutdown().await;
}

async fn ev_session(c: &SupervisorClient) -> String {
    let list = c.list_runs(&Default::default()).await.unwrap();
    list.runs[0].session_id.clone()
}

#[tokio::test]
async fn subscribe_filters_by_run_prefix_and_event_types() {
    let env = Env::new();
    env.account("claude-a", 4, &ok_script(&[]));
    let h = env.start().await;
    let c = env.client(&h).await;
    let notes = c.notifications().unwrap();

    // Seed two runs so we can filter by r1's unique prefix before spawning/emitting.
    let store = env.store();
    let r1 = insert_session_and_run(&store, 1, RunState::Running);
    // Attach subscription from inspect so we can target r1 by unique prefix.
    drop(c);
    let inspect = env.inspect_client(&h).await;
    let mut notes_i = inspect.notifications().unwrap();
    let r2 = insert_session_and_run(&store, 1, RunState::Running);
    // UUIDv7 ids created in the same millisecond share their leading characters.
    let prefix: String = r1.id[..r1.id.len() - 2].to_string();

    let sub = inspect
        .subscribe(&SubscribeParams {
            runs: Some(vec![prefix]),
            types: Some(vec![EventType::Progress, EventType::RunFinished]),
        })
        .await
        .unwrap();

    // Emit filtered-out and non-matching-run events, then matching events.
    h.state()
        .runs
        .emit(
            &r2.session_id,
            Some(&r2.id),
            EventType::Progress,
            json!({"from": "r2"}),
        )
        .await;
    h.state()
        .runs
        .emit(
            &r1.session_id,
            Some(&r1.id),
            EventType::StateChanged,
            json!({"from": "queued", "to": "running"}),
        )
        .await;
    h.state()
        .runs
        .emit(
            &r1.session_id,
            Some(&r1.id),
            EventType::Progress,
            json!({"step": "one"}),
        )
        .await;
    h.state()
        .runs
        .emit(
            &r1.session_id,
            Some(&r1.id),
            EventType::RunFinished,
            json!({"status": "succeeded"}),
        )
        .await;

    let first = next_sub_event(&mut notes_i, &sub.subscription_id).await;
    assert_eq!(first.event.run_id.as_deref(), Some(r1.id.as_str()));
    assert_eq!(first.event.event_type, EventType::Progress);

    let second = next_sub_event(&mut notes_i, &sub.subscription_id).await;
    assert_eq!(second.event.run_id.as_deref(), Some(r1.id.as_str()));
    assert_eq!(second.event.event_type, EventType::RunFinished);

    assert!(
        tokio::time::timeout(Duration::from_millis(80), notes_i.recv())
            .await
            .is_err()
    );
    drop(notes);

    h.shutdown().await;
}

#[tokio::test]
async fn unsubscribe_stops_delivery_and_cap_16_is_enforced() {
    let env = Env::new();
    let h = env.start().await;
    let inspect = env.inspect_client(&h).await;
    let mut notes = inspect.notifications().unwrap();
    let run = insert_session_and_run(&env.store(), 1, RunState::Running);

    let mut ids = Vec::new();
    for _ in 0..16 {
        let res = inspect
            .subscribe(&SubscribeParams::default())
            .await
            .unwrap();
        ids.push(res.subscription_id);
    }

    let err = inspect
        .subscribe(&SubscribeParams::default())
        .await
        .unwrap_err();
    assert_eq!(rpc_code(err), CAP_EXCEEDED);

    // Unsubscribe one -> frees slot, and stops delivery for that id.
    let removed = ids.pop().unwrap();
    assert!(inspect.unsubscribe(&removed).await.unwrap().ok);
    let err = inspect.unsubscribe(&removed).await.unwrap_err();
    assert_eq!(rpc_code(err), NOT_FOUND);

    // A 17th subscription succeeds now.
    let extra = inspect
        .subscribe(&SubscribeParams::default())
        .await
        .unwrap();
    ids.push(extra.subscription_id);

    h.state()
        .runs
        .emit(
            &run.session_id,
            Some(&run.id),
            EventType::Progress,
            json!({"step": "after"}),
        )
        .await;

    // Receive notifications for the remaining 16 subscriptions, never for `removed`.
    let mut seen_subs = Vec::new();
    for _ in 0..16 {
        let note = tokio::time::timeout(WAIT_TIMEOUT, notes.recv())
            .await
            .unwrap()
            .unwrap();
        let ev: SubscriptionEvent = serde_json::from_value(note.params).unwrap();
        assert_ne!(ev.subscription_id, removed);
        seen_subs.push(ev.subscription_id);
    }
    assert_eq!(seen_subs.len(), 16);
    assert!(
        tokio::time::timeout(Duration::from_millis(80), notes.recv())
            .await
            .is_err()
    );

    h.shutdown().await;
}

#[tokio::test]
async fn connection_close_drops_subscriber() {
    let env = Env::new();
    let h = env.start().await;

    let c = env.inspect_client(&h).await;
    let _sub = c.subscribe(&SubscribeParams::default()).await.unwrap();
    assert_eq!(h.state().runs.subscriber_count(), 1);

    drop(c);
    poll_until(
        Duration::from_millis(20),
        || async { (h.state().runs.subscriber_count() == 0).then_some(()) },
        || "subscriber was not dropped after connection close".to_string(),
    )
    .await;

    h.shutdown().await;
}

#[tokio::test]
async fn subscribe_visibility_isolates_sessions_and_run_subtrees() {
    let env = Env::new();
    env.account("claude-a", 6, &ok_script(&[]));
    let h = env.start().await;
    let store = env.store();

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

    let mut notes_a = ca.notifications().unwrap();
    let mut notes_i = inspect.notifications().unwrap();

    let _sub_a = ca.subscribe(&SubscribeParams::default()).await.unwrap();
    let sub_i = inspect
        .subscribe(&SubscribeParams::default())
        .await
        .unwrap();

    // Emit an event in session B: inspect sees it, session A does not.
    let b_run = spawn(&cb, env.spawn_params("claude-a")).await;
    loop {
        let ev = next_sub_event(&mut notes_i, &sub_i.subscription_id).await;
        if ev.event.run_id.as_deref() == Some(b_run.run_id.as_str())
            && ev.event.event_type == EventType::RunFinished
        {
            break;
        }
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(80), notes_a.recv())
            .await
            .is_err(),
        "session A must not receive session B events"
    );

    // Session A cannot explicitly subscribe to session B's run.
    let err = ca
        .subscribe(&SubscribeParams {
            runs: Some(vec![b_run.run_id.clone()]),
            types: None,
        })
        .await
        .unwrap_err();
    assert_eq!(rpc_code(err), NOT_FOUND);

    // Run caller visibility: itself + descendants spawned AFTER subscribe, not siblings/other sessions.
    let mut parent_p = env.spawn_params("claude-a");
    parent_p.isolation = Some(Isolation::None);
    let parent = insert_session_and_run_in(&store, 1, RunState::Running, &env.repo);
    // Move parent into session A so sibling tests share the same session.
    drop(parent);
    let parent_row = so_store::RunRow {
        id: so_core::new_id(),
        session_id: ha.session_id.clone(),
        parent_run_id: None,
        depth: 1,
        name: None,
        agent: None,
        choice_id: None,
        harness: so_core::Harness::Claude,
        account: None,
        model: None,
        effort: None,
        cwd: Some(env.repo.to_string_lossy().into_owned()),
        worktree_path: None,
        branch: None,
        native_session_id: None,
        state: RunState::Running,
        review: false,
        output_schema: None,
        result_json: None,
        checkpoints_json: None,
        report_json: None,
        error_kind: None,
        prompt: None,
        created_at: chrono::Utc::now(),
        started_at: None,
        finished_at: None,
        isolation: Isolation::None,
        max_turns: None,
        worktree_base: None,
        worktree_repo: None,
        timeout_ms: None,
    };
    store.insert_run(&parent_row).unwrap();
    seed_run_identity(&store, &env.paths, &parent_row.id);

    let run_c = SupervisorClient::connect(h.socket_path()).await.unwrap();
    hello_run(&run_c, &store, &env.paths, &parent_row.id).await;
    let mut notes_run = run_c.notifications().unwrap();
    let sub_run = run_c.subscribe(&SubscribeParams::default()).await.unwrap();

    // Sibling spawned in session A by orchestrator A: must NOT be seen by parent_row.
    let mut sib_p = env.spawn_params("claude-a");
    sib_p.isolation = Some(Isolation::None);
    let sib = spawn(&ca, sib_p).await;
    let _ = wait_for(&ca, &sib.run_id).await;

    // Descendant spawned by parent_row AFTER subscribe: MUST be seen by parent_row!
    let mut child_p = env.spawn_params("claude-a");
    child_p.isolation = Some(Isolation::None);
    let child = spawn(&run_c, child_p).await;

    let mut seen_child_finish = false;
    while !seen_child_finish {
        let ev = next_sub_event(&mut notes_run, &sub_run.subscription_id).await;
        let rid = ev.event.run_id.as_deref().unwrap();
        assert_ne!(rid, sib.run_id, "run caller saw sibling event");
        assert_ne!(rid, b_run.run_id, "run caller saw cross-session event");
        assert!(rid == parent_row.id || rid == child.run_id);
        if rid == child.run_id && ev.event.event_type == EventType::RunFinished {
            seen_child_finish = true;
        }
    }

    // Run caller cannot subscribe explicitly to sibling outside its subtree.
    let err = run_c
        .subscribe(&SubscribeParams {
            runs: Some(vec![sib.run_id]),
            types: None,
        })
        .await
        .unwrap_err();
    assert_eq!(rpc_code(err), so_core::proto::INVALID_PARAMS);

    let _ = hb;
    h.shutdown().await;
}

#[tokio::test]
async fn wait_agent_notifications_still_work_alongside_subscribe() {
    let env = Env::new();
    env.account("claude-a", 4, &ok_script(&[]));
    let h = env.start().await;
    let c = env.client(&h).await;
    let mut notes = c.notifications().unwrap();

    let sub = c.subscribe(&SubscribeParams::default()).await.unwrap();
    let mut p = env.spawn_params("claude-a");
    p.isolation = Some(Isolation::None);
    let r = spawn(&c, p).await;

    let wait: WaitResult = c
        .call(
            METHOD_WAIT_AGENT,
            WaitParams {
                runs: vec![r.run_id.clone()],
                timeout_ms: Some(WAIT_TIMEOUT_MS),
                include_progress: true,
                verbose: false,
            },
        )
        .await
        .unwrap();
    assert_eq!(wait.finished, vec![r.run_id.clone()]);

    let mut saw_wait_event = false;
    let mut saw_sub_event = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while !(saw_wait_event && saw_sub_event) {
        let note = tokio::time::timeout_at(deadline, notes.recv())
            .await
            .expect("missing wait_agent or subscription notification")
            .unwrap();
        if note.method == "event" && note.params["run_id"] == r.run_id {
            saw_wait_event = true;
        } else if note.method == NOTIFICATION_SUBSCRIPTION_EVENT {
            let ev: SubscriptionEvent = serde_json::from_value(note.params).unwrap();
            if ev.subscription_id == sub.subscription_id
                && ev.event.run_id.as_deref() == Some(r.run_id.as_str())
            {
                saw_sub_event = true;
            }
        }
    }
    assert!(saw_wait_event && saw_sub_event);

    h.shutdown().await;
}
