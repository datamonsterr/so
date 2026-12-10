use super::*;

#[tokio::test]
async fn primary_answer_does_not_call_the_fallback() {
    let (url, fake) = serve(vec![(200, good(), 0)]).await;
    let mut w = world(&url, true);
    with_fallback(&mut w);
    let out = route_detailed(&w.inputs(), &params("x")).await.unwrap();
    assert_eq!(out.result.source, RouteSource::Jev);
    assert_eq!(fake.hits.load(Ordering::SeqCst), 1);
    assert_eq!(
        out.result.decider_model.as_deref(),
        Some("typesafe/jev-1.14")
    );
}

#[tokio::test]
async fn unusable_primary_falls_back_to_the_fallback_model() {
    // 5xx (retried once), 404 and 400 (missing model) all hand over to the fallback.
    for (status, primary_hits) in [(500u16, 2usize), (404, 1), (400, 1)] {
        let mut script = vec![(status, json!({}), 0); primary_hits];
        script.push((200, good(), 0));
        let (url, fake) = serve(script).await;
        let mut w = world(&url, true);
        with_fallback(&mut w);
        let out = route_detailed(&w.inputs(), &params("x")).await.unwrap();
        assert_eq!(out.result.source, RouteSource::Jev, "{status}");
        assert_eq!(out.result.decider_model.as_deref(), Some("fallback/model"));
        let models = models_seen(&fake);
        assert_eq!(models.len(), primary_hits + 1);
        assert_eq!(models.last().unwrap(), "fallback/model");
        assert!(models[..primary_hits].iter().all(|m| m != "fallback/model"));
    }
}

#[tokio::test]
async fn rate_limited_primary_falls_back() {
    let (url, fake) = serve(vec![
        (429, json!({}), 0),
        (429, json!({}), 0),
        (200, good(), 0),
    ])
    .await;
    let mut w = world(&url, true);
    with_fallback(&mut w);
    let out = route_detailed(&w.inputs(), &params("x")).await.unwrap();
    assert_eq!(out.result.source, RouteSource::Jev);
    assert_eq!(models_seen(&fake).last().unwrap(), "fallback/model");
}

#[tokio::test]
async fn both_models_unusable_is_an_error_naming_both() {
    let (url, fake) = serve(vec![(503, json!({}), 0)]).await;
    let mut w = world(&url, true);
    with_fallback(&mut w);
    let e = route_detailed(&w.inputs(), &params("x")).await.unwrap_err();
    let RouterError::DeciderUnreachable(m) = e else {
        panic!("expected DeciderUnreachable, got {e:?}");
    };
    assert!(m.contains("typesafe/jev-1.14"), "{m}");
    assert!(m.contains("fallback model `fallback/model`"), "{m}");
    assert!(m.contains("HTTP 503"), "{m}");
    assert!(m.contains("router.jev.model"), "{m}");
    assert!(!m.contains("sk-test"), "{m}");
    assert_eq!(fake.hits.load(Ordering::SeqCst), 4);
}

#[tokio::test]
async fn on_unreachable_heuristic_degrades_and_records_why() {
    let (url, _) = serve(vec![(503, json!({}), 0)]).await;
    let mut w = world(&url, true);
    with_fallback(&mut w);
    w.config.router.jev.on_unreachable = OnUnreachable::Heuristic;
    let out = route_detailed(&w.inputs(), &params("x")).await.unwrap();
    assert_eq!(out.result.source, RouteSource::Heuristic);
    assert!(out.fallback_reason.unwrap().contains("decider unreachable"));
}

#[tokio::test]
async fn refused_key_is_an_error_that_says_to_check_the_key() {
    for status in [401u16, 403] {
        let (url, fake) = serve(vec![(status, json!({}), 0)]).await;
        let mut w = world(&url, true);
        with_fallback(&mut w);
        let e = route_detailed(&w.inputs(), &params("x")).await.unwrap_err();
        let m = e.to_string();
        assert!(m.contains(&status.to_string()), "{m}");
        assert!(m.contains("SO_ROUTER_TEST_KEY_UNSET"), "{m}");
        assert!(m.contains("key_file"), "{m}");
        assert!(!m.contains("sk-test"), "{m}");
        // The fallback would be refused too, so it is not asked.
        assert_eq!(fake.hits.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn missing_model_is_an_error_that_names_the_id() {
    let (url, _) = serve(vec![(400, json!({"error": "SECRET-BODY-TEXT"}), 0)]).await;
    let mut w = world(&url, true);
    w.config.router.jev.model = "acme/gone".into();
    let e = route_detailed(&w.inputs(), &params("x")).await.unwrap_err();
    let m = e.to_string();
    assert!(m.contains("`acme/gone`") && m.contains("HTTP 400"), "{m}");
    assert!(
        !m.contains("SECRET-BODY-TEXT"),
        "the response body is not echoed: {m}"
    );
}

fn env_model(name: &str) -> Option<String> {
    match name {
        "SUPERORCHESTRATOR_ROUTER_MODEL" => Some("env/model".into()),
        "SUPERORCHESTRATOR_ROUTER_FALLBACK_MODEL" => Some("none".into()),
        _ => None,
    }
}

#[tokio::test]
async fn env_model_beats_config_and_is_reported() {
    use so_core::config::ModelSource;
    let (url, fake) = serve(vec![(200, good(), 0)]).await;
    let mut w = world(&url, true);
    w.config.router.jev.model = "acme/config-model".into();
    let snap = Snapshot::collect(&w.store, &w.accounts, 15.0, chrono::Utc::now()).unwrap();
    let key_env = w.config.router.jev.key_env.clone();
    assert!(!key_env.is_empty());
    let ctx = RouteCtx {
        config: &w.config,
        catalog: &w.catalog,
        snapshot: &snap,
        http: &w.http,
        env: env_model,
        cache: None,
    };
    let out = so_router::route_with(&ctx, &params("x")).await.unwrap();
    assert_eq!(models_seen(&fake), vec!["env/model"]);
    let m = out.result.decider_models.unwrap();
    assert_eq!(
        (m.primary.as_str(), m.primary_source),
        ("env/model", ModelSource::Env)
    );
    assert_eq!(m.fallback, None);
}

#[tokio::test]
async fn rejected_answer_never_reaches_the_fallback() {
    let (url, fake) = serve(vec![(200, answer(0.4, 0.2), 0)]).await;
    let mut w = world(&url, true);
    with_fallback(&mut w);
    let out = route_detailed(&w.inputs(), &params("x")).await.unwrap();
    assert_eq!(out.result.source, RouteSource::Heuristic);
    assert_eq!(fake.hits.load(Ordering::SeqCst), 1);
    // The rejected answer still names the model that gave it.
    assert_eq!(
        out.result.decider_model.as_deref(),
        Some("typesafe/jev-1.14")
    );
}

#[tokio::test]
async fn response_model_id_is_recorded_when_given() {
    let mut body = good();
    body["model"] = json!("typesafe/jev-1.14-20261014");
    let (url, _) = serve(vec![(200, body, 0)]).await;
    let w = world(&url, true);
    let out = route_detailed(&w.inputs(), &params("x")).await.unwrap();
    assert_eq!(
        out.result.decider_model.as_deref(),
        Some("typesafe/jev-1.14-20261014")
    );
}

#[tokio::test]
async fn eval_records_decider_model_and_probabilities() {
    let (url, _) = serve(vec![(200, good(), 0)]).await;
    let mut w = world(&url, true);
    w.config.router.decider = so_core::config::Decider::Jev;
    let snap = Snapshot::collect(&w.store, &w.accounts, 15.0, chrono::Utc::now()).unwrap();
    let ctx = RouteCtx {
        config: &w.config,
        catalog: &w.catalog,
        snapshot: &snap,
        http: &w.http,
        env: |_| None,
        cache: None,
    };
    let cases =
        parse_cases(r#"{"id":"a","task":"x","expected_choices":["agy/gemini-3.8-flash-low/medium"],"reason":"r"}"#)
            .unwrap();
    let rep = evaluate(&ctx, &cases).await;
    let c = &rep.cases[0];
    assert_eq!(c.decider_model.as_deref(), Some("typesafe/jev-1.14"));
    assert_eq!(c.probabilities.len(), 5);
    assert!(c.fallback_reason.is_none());
}

#[tokio::test]
async fn eval_passes_case_agent_profile_to_route_request() {
    let (url, fake) = serve(vec![(200, good(), 0)]).await;
    let w = world(&url, true);
    let snap = Snapshot::collect(&w.store, &w.accounts, 15.0, chrono::Utc::now()).unwrap();
    let ctx = RouteCtx {
        config: &w.config,
        catalog: &w.catalog,
        snapshot: &snap,
        http: &w.http,
        env: |_| None,
        cache: None,
    };
    let cases = parse_cases(
        r#"{"id":"default-agent","task":"x","expected_choices":["agy/gemini-3.8-flash-low/medium"]}
{"id":"custom-agent","task":"y","agent":"pr-reviewer","expected_choices":["agy/gemini-3.8-flash-low/medium"]}"#,
    )
    .unwrap();
    let rep = evaluate(&ctx, &cases).await;
    assert_eq!(rep.case_count, 2);
    let seen = fake.seen.lock().unwrap();
    assert_eq!(seen.len(), 2);
    assert_eq!(seen[0].1["state"]["agent"], "worker");
    assert_eq!(seen[1].1["state"]["agent"], "pr-reviewer");
}

#[tokio::test]
async fn effort_penalty_reorders_two_choices_of_the_same_tier() {
    // Same harness, tier, cost and pool; the low-effort choice is listed first, so without
    // the effort penalty the stable sort would pick it. A pinned harness ranks by the
    // heuristic scorer alone, which is where the penalty applies.
    let mut w = world("http://127.0.0.1:1/x", false);
    w.config = cfg_with_models(&[(
        "all",
        0,
        100,
        &[
            "agy/gemini-3.8-flash-low/low",
            "agy/gemini-3.8-flash-medium/medium",
        ],
    )]);
    let mut p = params("Please look into the report");
    p.harness = Some("agy".into());
    let out = route_detailed(&w.inputs(), &p).await.unwrap();
    assert_eq!(out.result.choice_id, "agy/gemini-3.8-flash-medium/medium");
    assert!(out.result.rationale.contains("heuristic score"));
}

#[tokio::test]
async fn eval_counts_an_unreachable_decider_as_an_error_not_a_fallback() {
    let (url, _) = serve(vec![(503, json!({}), 0)]).await;
    let mut w = world(&url, true);
    w.config.router.decider = so_core::config::Decider::Jev;
    let snap = Snapshot::collect(&w.store, &w.accounts, 15.0, chrono::Utc::now()).unwrap();
    let ctx = RouteCtx {
        config: &w.config,
        catalog: &w.catalog,
        snapshot: &snap,
        http: &w.http,
        env: |_| None,
        cache: None,
    };
    let cases = parse_cases(
        r#"{"id":"a","task":"x","expected_choices":["agy/gemini-3.8-flash-low/medium"]}"#,
    )
    .unwrap();
    let rep = evaluate(&ctx, &cases).await;
    assert_eq!((rep.errors_count, rep.fallback_count), (1, 0));
    assert_eq!(rep.cases[0].error.as_deref(), Some("decider_unreachable"));
    assert_eq!(rep.sources["error"], 1);
    assert_eq!(rep.decider_models.primary, "typesafe/jev-1.14");
}

#[tokio::test]
async fn a_slow_primary_leaves_the_fallback_its_share_of_the_timeout() {
    // The primary hangs well past the 1 s timeout; it may use 3/5 of it, so the fallback
    // still answers within the one timeout.
    let (url, fake) = serve_with_delays(vec![(200, good(), 0)], vec![5000]).await;
    let mut w = world(&url, true);
    with_fallback(&mut w);
    w.config.router.jev.timeout = so_core::HumanDuration::from_secs(1);
    let t = std::time::Instant::now();
    let out = route_detailed(&w.inputs(), &params("x")).await.unwrap();
    let took = t.elapsed();
    assert_eq!(out.result.source, RouteSource::Jev);
    assert_eq!(out.result.decider_model.as_deref(), Some("fallback/model"));
    assert!(took < std::time::Duration::from_secs(1), "took {took:?}");
    assert_eq!(
        models_seen(&fake),
        vec![
            "typesafe/jev-1.14".to_string(),
            "fallback/model".to_string(),
        ]
    );
}

#[tokio::test]
async fn connection_refused_tries_the_fallback_and_names_both_models() {
    let mut w = world("http://127.0.0.1:1/decisions", true);
    with_fallback(&mut w);
    let e = route_detailed(&w.inputs(), &params("x")).await.unwrap_err();
    let m = e.to_string();
    assert!(m.contains("`typesafe/jev-1.14`"), "{m}");
    assert!(m.contains("fallback model `fallback/model`"), "{m}");
}

#[tokio::test]
async fn agy_thinking_hint_stays_routable() {
    let mut w = world("http://127.0.0.1:1/x", false);
    w.config = cfg_with_models(&[("all", 0, 100, &["agy/claude-sonnet-4-6/thinking"])]);
    let out = route_detailed(&w.inputs(), &params("rename a variable"))
        .await
        .unwrap();
    assert_eq!(out.result.choice_id, "agy/claude-sonnet-4-6/thinking");
    assert_eq!(out.result.effort.as_deref(), Some("thinking"));
}
