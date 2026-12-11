use super::*;

// ---- decision cache ----

fn enable_clef(w: &mut World, endpoint: &str) {
    w.config.set("router.decider", "clef").unwrap();
    w.config.set("router.clef.endpoint", endpoint).unwrap();
    let key_file = w._dir.path().join("cloudflare.env");
    std::fs::write(
        &key_file,
        "export CLOUDFLARE_ACCOUNT_ID='file-account'\nCLOUDFLARE_API_TOKEN=file-token\n",
    )
    .unwrap();
    w.config
        .set("router.clef.key_file", key_file.to_str().unwrap())
        .unwrap();
}

fn clef_answer(model: &str, score: f64, conf: f64) -> Value {
    let mut result = answer(score, conf);
    result["model"] = json!(model);
    result["usage"] = json!({"input_tokens": 189, "output_tokens": 7});
    json!({"result": result, "success": true, "errors": [], "messages": []})
}

fn clef_error(code: u16) -> Value {
    json!({"result": null, "success": false, "errors": [{"code": code, "message": "file-token"}]})
}

#[tokio::test]
async fn clef_flash_passes_its_default_gate_without_escalating() {
    let (url, fake) = serve(vec![(200, clef_answer("clef-flash", 1.0, 0.40), 0)]).await;
    let mut w = world(&url, false);
    enable_clef(&mut w, &url);
    let out = route_detailed(&w.inputs(), &params("scope the work"))
        .await
        .unwrap();
    assert_eq!(out.result.source, RouteSource::Clef);
    assert_eq!(out.result.decider_model.as_deref(), Some("clef-flash"));
    assert_eq!(
        out.result.decider_models.unwrap().fallback.as_deref(),
        Some("clef")
    );
    assert_eq!(out.fallback_reason, None);
    assert_eq!(fake.hits.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn clef_flash_rejection_escalates_and_sums_usage() {
    let (url, fake) = serve(vec![
        (200, clef_answer("clef-flash", 1.0, 0.21), 0),
        (200, clef_answer("clef", 2.0, 0.41), 0),
    ])
    .await;
    let mut w = world(&url, false);
    enable_clef(&mut w, &format!("{url}/{{model}}"));
    let out = route_detailed(&w.inputs(), &params("scope the work"))
        .await
        .unwrap();
    assert_eq!(out.result.source, RouteSource::Clef);
    assert_eq!(out.result.complexity, Some(50.0));
    assert_eq!(out.result.decider_model.as_deref(), Some("clef"));
    assert_eq!(out.result.usage.input_tokens, 378);
    assert_eq!(out.result.usage.output_tokens, 14);
    assert_eq!(
        out.result.usage.cost,
        189.0 * 0.038 / 1e6 + 189.0 * 0.24 / 1e6
    );
    let reason = out.fallback_reason.unwrap();
    assert_eq!(
        reason,
        "clef-flash confidence 0.21 below 0.40; escalated to clef"
    );
    assert!(out.result.rationale.contains(&reason));
    let seen = fake.seen.lock().unwrap();
    assert_eq!(seen.len(), 2);
    for ((auth, body), model) in seen.iter().zip(["clef-flash", "clef"]) {
        assert_eq!(auth, "Bearer file-token");
        assert_eq!(body["model"], model);
    }
}

#[tokio::test]
async fn both_clef_models_rejected_fall_back_to_jev_or_heuristic() {
    for key in [true, false] {
        let (clef, fake) = serve(vec![
            (200, clef_answer("clef-flash", 1.0, 0.21), 0),
            (200, clef_answer("clef", 2.0, 0.22), 0),
        ])
        .await;
        let (jev, jev_fake) = serve(vec![(200, answer(2.0, 0.9), 0)]).await;
        let mut w = world(&jev, key);
        enable_clef(&mut w, &clef);
        let out = route_detailed(&w.inputs(), &params("scope the work"))
            .await
            .unwrap();
        assert_eq!(
            out.result.source,
            if key {
                RouteSource::Jev
            } else {
                RouteSource::Clef
            }
        );
        assert_eq!(out.result.usage.input_tokens, if key { 390 } else { 378 });
        let reason = out.fallback_reason.unwrap();
        assert!(
            reason.contains("clef-flash confidence 0.21 below 0.40"),
            "{reason}"
        );
        assert!(
            reason.contains("clef confidence 0.22 below 0.40"),
            "{reason}"
        );
        if !key {
            assert_eq!(out.result.decider_model.as_deref(), Some("clef"));
            assert!(reason.contains("final step"), "{reason}");
        }
        assert_eq!(fake.hits.load(Ordering::SeqCst), 2);
        assert_eq!(jev_fake.hits.load(Ordering::SeqCst), usize::from(key));
    }
}

#[tokio::test]
async fn clef_escalates_model_errors_but_skips_auth_failures() {
    for (status, body, escalates) in [
        (400, json!({}), true),
        (404, json!({}), true),
        (200, clef_error(3042), true),
        (401, json!({}), false),
        (403, json!({}), false),
    ] {
        let (clef, fake) = serve(vec![
            (status, body, 0),
            (200, clef_answer("clef", 2.0, 0.41), 0),
        ])
        .await;
        let (jev, jev_fake) = serve(vec![(200, answer(2.0, 0.9), 0)]).await;
        let mut w = world(&jev, true);
        enable_clef(&mut w, &clef);
        let out = route_detailed(&w.inputs(), &params("scope the work"))
            .await
            .unwrap();
        assert_eq!(
            out.result.source,
            if escalates {
                RouteSource::Clef
            } else {
                RouteSource::Jev
            }
        );
        let reason = out.fallback_reason.unwrap();
        let code = if status == 200 { 3042 } else { status };
        assert!(
            reason.contains("clef-flash") && reason.contains(&code.to_string()),
            "{reason}"
        );
        assert_eq!(fake.hits.load(Ordering::SeqCst), 1 + usize::from(escalates));
        assert_eq!(
            jev_fake.hits.load(Ordering::SeqCst),
            usize::from(!escalates)
        );
    }
}

#[tokio::test]
async fn clef_escalation_can_be_disabled_by_config_or_environment() {
    let (clef, fake) = serve(vec![(200, clef_answer("clef-flash", 1.0, 0.21), 0)]).await;
    let mut w = world(&clef, false);
    enable_clef(&mut w, &clef);
    let route = params("scope the work");
    for value in ["none", "", "clef-flash"] {
        w.config.set("router.clef.escalate_model", value).unwrap();
        let out = route_detailed(&w.inputs(), &route).await.unwrap();
        assert_eq!(out.result.source, RouteSource::Clef);
        assert!(out.result.decider_models.unwrap().fallback.is_none());
    }
    assert_eq!(fake.hits.load(Ordering::SeqCst), 3);
    w.config.set("router.clef.escalate_model", "clef").unwrap();
    let inputs = RouteInputs {
        env: |name| (name == "SUPERORCHESTRATOR_CLEF_ESCALATE_MODEL").then(|| " NONE ".into()),
        ..w.inputs()
    };
    let out = route_detailed(&inputs, &route).await.unwrap();
    let models = out.result.decider_models.unwrap();
    assert!(models.fallback.is_none());
    assert_eq!(models.fallback_source, so_core::config::ModelSource::Env);
    assert_eq!(fake.hits.load(Ordering::SeqCst), 4);
    let inputs = RouteInputs {
        env: |name| (name == "SUPERORCHESTRATOR_CLEF_ESCALATE_MODEL").then(|| "unsupported".into()),
        ..w.inputs()
    };
    let err = route_detailed(&inputs, &route).await.unwrap_err();
    assert!(
        err.to_string()
            .contains("SUPERORCHESTRATOR_CLEF_ESCALATE_MODEL")
    );
    assert_eq!(fake.hits.load(Ordering::SeqCst), 4);
}

#[tokio::test]
async fn clef_routes_with_shared_payload_env_overrides_and_input_only_cost() {
    let (url, fake) = serve(vec![(200, clef_answer("clef", 3.4, 0.4), 0)]).await;
    let mut w = world(&url, false);
    enable_clef(&mut w, &url.replace("/decisions", "/{account_id}/{model}"));
    w.config.set("router.decider", "jev").unwrap();
    w.config.set("router.clef.min_confidence", "0.35").unwrap();
    let mut inputs = w.inputs();
    inputs.env = |name| {
        match name {
            "SUPERORCHESTRATOR_DECIDER" => Some("clef"),
            "SUPERORCHESTRATOR_CLEF_MODEL" => Some(" clef "),
            "CLOUDFLARE_ACCOUNT_ID" => Some("decisions"),
            "CLOUDFLARE_API_TOKEN" => Some("env-token"),
            _ => None,
        }
        .map(str::to_owned)
    };
    let out = route_detailed(&inputs, &params("scope the work"))
        .await
        .unwrap();
    let result = out.result;
    assert_eq!(serde_json::to_value(result.source).unwrap(), "clef");
    assert_eq!(result.complexity, Some(85.0));
    assert_eq!(result.confidence, Some(0.4));
    assert!(result.rationale.starts_with("Clef rated complexity 85.0"));
    assert_eq!(result.decider_model.as_deref(), Some("clef"));
    assert_eq!(result.usage.input_tokens, 189);
    assert_eq!(result.usage.output_tokens, 7);
    assert_eq!(result.usage.cost, 189.0 * 0.24 / 1_000_000.0);
    assert_eq!(out.fallback_reason, None);
    assert_eq!(fake.hits.load(Ordering::SeqCst), 1);
    let seen = fake.seen.lock().unwrap();
    assert_eq!(seen[0].0, "Bearer env-token");
    assert_eq!(
        seen[0].1,
        json!({
            "model": "clef",
            "state": {"task_content": "scope the work", "agent": "worker"},
            "questions": {"complexity": {
                "type": "score",
                "instructions": w.config.router.instruction,
                "criteria": so_core::config::COMPLEXITY_ANCHORS
            }}
        })
    );
}

#[tokio::test]
async fn clef_failure_falls_back_to_jev_then_uses_jevs_unreachable_policy() {
    let (clef, clef_fake) = serve(vec![(200, clef_error(10000), 0)]).await;
    let (jev, jev_fake) = serve(vec![(200, answer(2.0, 0.9), 0), (401, json!({}), 0)]).await;
    let mut w = world(&jev, true);
    enable_clef(&mut w, &clef);
    let route = params("fix the thing");
    let first = route_detailed(
        &RouteInputs {
            env: |_| None,
            ..w.inputs()
        },
        &route,
    )
    .await
    .unwrap();
    assert_eq!(first.result.source, RouteSource::Jev);
    let reason = first.fallback_reason.unwrap();
    assert!(
        reason.contains("Clef") && reason.contains("10000"),
        "{reason}"
    );
    assert!(!reason.contains("file-token"));
    assert!(first.result.rationale.contains("Clef"));

    w.config.router.jev.on_unreachable = OnUnreachable::Heuristic;
    let second = route_detailed(
        &RouteInputs {
            env: |_| None,
            ..w.inputs()
        },
        &route,
    )
    .await
    .unwrap();
    assert_eq!(second.result.source, RouteSource::Heuristic);
    let reason = second.fallback_reason.unwrap();
    assert!(
        reason.contains("Clef") && reason.contains("Jev"),
        "{reason}"
    );
    assert_eq!(clef_fake.hits.load(Ordering::SeqCst), 2);
    assert_eq!(jev_fake.hits.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn clef_confidence_override_does_not_change_jev_gate() {
    let (clef, _) = serve(vec![(200, clef_answer("clef-flash", 1.0, 0.2), 0)]).await;
    let (jev, _) = serve(vec![(200, answer(2.0, 0.4), 0)]).await;
    let mut w = world(&jev, true);
    enable_clef(&mut w, &clef);
    w.config.set("router.clef.min_confidence", "0.35").unwrap();
    w.config.set("router.clef.escalate_model", "none").unwrap();
    let inputs = RouteInputs {
        env: |_| None,
        ..w.inputs()
    };
    let out = route_detailed(&inputs, &params("fix the thing"))
        .await
        .unwrap();
    assert_eq!(out.result.source, RouteSource::Heuristic);
    let reason = out.fallback_reason.unwrap();
    assert!(
        reason.contains("clef-flash confidence 0.20 below 0.35")
            && reason.contains("Jev decision rejected"),
        "{reason}"
    );
    assert_eq!(out.result.usage.input_tokens, 201);
    assert_eq!(out.result.usage.cost, 0.001 + 189.0 * 0.038 / 1_000_000.0);
}

#[tokio::test]
async fn clef_unreachable_policy_applies_without_a_jev_key() {
    let (clef, fake) = serve(vec![(200, clef_error(403), 0)]).await;
    let mut w = world(&clef, false);
    enable_clef(&mut w, &clef);
    let route = params("fix the thing");
    let err = route_detailed(
        &RouteInputs {
            env: |_| None,
            ..w.inputs()
        },
        &route,
    )
    .await
    .unwrap_err();
    let RouterError::DeciderUnreachable(reason) = err else {
        panic!("{err}")
    };
    assert!(
        reason.contains("Clef") && reason.contains("403"),
        "{reason}"
    );
    assert!(!reason.contains("file-token"));
    assert_eq!(fake.hits.load(Ordering::SeqCst), 1);
    w.config
        .set("router.clef.on_unreachable", "heuristic")
        .unwrap();
    let out = route_detailed(
        &RouteInputs {
            env: |_| None,
            ..w.inputs()
        },
        &route,
    )
    .await
    .unwrap();
    assert_eq!(out.result.source, RouteSource::Heuristic);
}

async fn route_cached(
    w: &World,
    cache: Option<&so_router::DecisionCache>,
    prompt: &str,
) -> so_core::proto::RouteResult {
    let snap = Snapshot::collect(&w.store, &w.accounts, 15.0, chrono::Utc::now()).unwrap();
    let ctx = RouteCtx {
        config: &w.config,
        catalog: &w.catalog,
        snapshot: &snap,
        http: &w.http,
        env: |_| None,
        cache,
    };
    so_router::route_with(&ctx, &params(prompt))
        .await
        .unwrap()
        .result
}

#[tokio::test]
async fn a_repeated_prompt_is_answered_from_the_cache() {
    let (url, fake) = serve(vec![(200, answer(3.4, 0.9), 0)]).await;
    let w = world(&url, true);
    let cache = so_router::DecisionCache::default();
    let a = route_cached(&w, Some(&cache), "fix the thing").await;
    let b = route_cached(&w, Some(&cache), "fix the thing").await;
    assert_eq!(fake.hits.load(Ordering::SeqCst), 1);
    assert!(!a.decider_cached && a.usage.input_tokens > 0);
    assert!(b.decider_cached);
    assert_eq!(b.usage, so_core::proto::RouteUsage::default());
    assert_eq!(b.source, RouteSource::Jev);
    assert_eq!((b.complexity, &b.choice_id), (a.complexity, &a.choice_id));
    assert_eq!(b.decider_model, a.decider_model);
    assert!(
        b.rationale.contains("(cached, confidence"),
        "{}",
        b.rationale
    );
}

#[tokio::test]
async fn cache_separates_deciders_with_the_same_model_and_endpoint() {
    let (url, fake) = serve(vec![
        (200, answer(3.4, 0.9), 0),
        (200, clef_answer("clef-flash", 1.0, 0.9), 0),
        (200, clef_answer("clef", 2.0, 0.9), 0),
    ])
    .await;
    let mut w = world(&url, true);
    w.config.router.jev.model = "clef-flash".into();
    let cache = so_router::DecisionCache::default();
    let jev = route_cached(&w, Some(&cache), "same task").await;
    assert_eq!(jev.source, RouteSource::Jev);
    enable_clef(&mut w, &url);
    let clef = route_cached(&w, Some(&cache), "same task").await;
    assert_eq!(serde_json::to_value(clef.source).unwrap(), "clef");
    assert_eq!(clef.complexity, Some(25.0));
    assert_eq!(clef.usage.cost, 189.0 * 0.038 / 1_000_000.0);
    assert!(!clef.decider_cached);
    let cached = route_cached(&w, Some(&cache), "same task").await;
    assert!(cached.decider_cached);
    assert_eq!(cached.usage.cost, 0.0);
    w.config.set("router.clef.model", "clef").unwrap();
    let changed = route_cached(&w, Some(&cache), "same task").await;
    assert_eq!(changed.complexity, Some(50.0));
    assert!(!changed.decider_cached);
    assert_eq!(fake.hits.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn clef_cache_stores_accepted_escalations_and_separates_model_chains() {
    let (url, fake) = serve(vec![
        (200, clef_answer("clef-flash", 1.0, 0.21), 0),
        (200, clef_answer("clef", 2.0, 0.41), 0),
        (200, clef_answer("clef-flash", 1.0, 0.21), 0),
    ])
    .await;
    let mut w = world(&url, false);
    enable_clef(&mut w, &url);
    let cache = so_router::DecisionCache::default();
    let first = route_cached(&w, Some(&cache), "same task").await;
    assert_eq!(first.decider_model.as_deref(), Some("clef"));
    assert!(!first.decider_cached);
    let cached = route_cached(&w, Some(&cache), "same task").await;
    assert!(cached.decider_cached);
    assert_eq!(cached.usage, so_core::proto::RouteUsage::default());
    assert_eq!(cached.decider_model, first.decider_model);
    assert!(cached.rationale.contains("escalated to clef"));
    assert_eq!(fake.hits.load(Ordering::SeqCst), 2);
    w.config.set("router.clef.escalate_model", "none").unwrap();
    for _ in 0..2 {
        let rejected = route_cached(&w, Some(&cache), "same task").await;
        assert_eq!(rejected.source, RouteSource::Clef);
        assert!(!rejected.decider_cached);
    }
    assert_eq!(fake.hits.load(Ordering::SeqCst), 4);
}

#[tokio::test]
async fn default_decider_without_cloudflare_creds_falls_back_to_jev() {
    let (jev, jev_fake) = serve(vec![(200, answer(2.0, 0.9), 0)]).await;
    let w = world(&jev, true);
    assert_eq!(w.config.router.decider, so_core::config::Decider::Clef);
    let out = route_detailed(&w.inputs(), &params("scope the work"))
        .await
        .unwrap();
    assert_eq!(out.result.source, RouteSource::Jev);
    assert_eq!(jev_fake.hits.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_different_prompt_asks_again() {
    let (url, fake) = serve(vec![(200, answer(3.4, 0.9), 0)]).await;
    let w = world(&url, true);
    let cache = so_router::DecisionCache::default();
    route_cached(&w, Some(&cache), "one").await;
    let b = route_cached(&w, Some(&cache), "two").await;
    assert_eq!(fake.hits.load(Ordering::SeqCst), 2);
    assert!(!b.decider_cached);
}

#[tokio::test]
async fn a_rejected_answer_is_not_cached() {
    let (url, fake) = serve(vec![(200, answer(3.4, 0.2), 0)]).await;
    let w = world(&url, true);
    let cache = so_router::DecisionCache::default();
    let a = route_cached(&w, Some(&cache), "tweak").await;
    let b = route_cached(&w, Some(&cache), "tweak").await;
    assert_eq!(a.source, RouteSource::Heuristic);
    assert_eq!(b.source, RouteSource::Heuristic);
    assert!(!b.decider_cached);
    assert_eq!(fake.hits.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn without_a_cache_every_call_asks() {
    let (url, fake) = serve(vec![(200, answer(3.4, 0.9), 0)]).await;
    let w = world(&url, true);
    route_cached(&w, None, "same").await;
    let b = route_cached(&w, None, "same").await;
    assert!(!b.decider_cached);
    assert_eq!(fake.hits.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn clef_without_jev_accepts_escalated_answer_below_gate_and_skips_cache() {
    let (clef, fake) = serve(vec![
        (200, clef_answer("clef-flash", 1.0, 0.21), 0),
        (200, clef_answer("clef", 2.0, 0.22), 0),
        (200, clef_answer("clef-flash", 1.0, 0.21), 0),
        (200, clef_answer("clef", 2.0, 0.22), 0),
    ])
    .await;
    let mut w = world(&clef, false);
    enable_clef(&mut w, &clef);
    let cache = so_router::DecisionCache::default();
    let snap = Snapshot::collect(&w.store, &w.accounts, 15.0, chrono::Utc::now()).unwrap();
    let ctx = RouteCtx {
        config: &w.config,
        catalog: &w.catalog,
        snapshot: &snap,
        http: &w.http,
        env: |_| None,
        cache: Some(&cache),
    };
    let out = so_router::route_with(&ctx, &params("scope the work"))
        .await
        .unwrap();
    assert_eq!(out.result.source, RouteSource::Clef);
    assert_eq!(out.result.decider_model.as_deref(), Some("clef"));
    assert_eq!(out.result.complexity, Some(50.0));
    assert_eq!(out.result.usage.input_tokens, 378);
    assert!(!out.result.decider_cached);
    let reason = out.fallback_reason.unwrap();
    assert!(
        reason.contains("clef-flash confidence 0.21 below 0.40")
            && reason.contains("clef confidence 0.22 below 0.40")
            && reason.contains("final step"),
        "{reason}"
    );
    assert!(out.result.rationale.contains("final step"));

    // Below-gate final answers are not cached, so a Jev key appearing later is not bypassed.
    let second = so_router::route_with(&ctx, &params("scope the work"))
        .await
        .unwrap();
    assert!(!second.result.decider_cached);
    assert_eq!(fake.hits.load(Ordering::SeqCst), 4);
}

#[tokio::test]
async fn clef_without_jev_and_escalation_disabled_accepts_primary_below_gate() {
    let (clef, fake) = serve(vec![(200, clef_answer("clef-flash", 1.0, 0.21), 0)]).await;
    let mut w = world(&clef, false);
    enable_clef(&mut w, &clef);
    w.config.set("router.clef.escalate_model", "none").unwrap();
    let out = route_detailed(&w.inputs(), &params("scope the work"))
        .await
        .unwrap();
    assert_eq!(out.result.source, RouteSource::Clef);
    assert_eq!(out.result.decider_model.as_deref(), Some("clef-flash"));
    assert_eq!(out.result.complexity, Some(25.0));
    assert_eq!(out.result.usage.input_tokens, 189);
    let reason = out.fallback_reason.unwrap();
    assert!(
        reason.contains("clef-flash confidence 0.21 below 0.40") && reason.contains("final step"),
        "{reason}"
    );
    assert_eq!(fake.hits.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn clef_without_jev_and_invalid_escalate_answer_falls_back_to_heuristic() {
    let invalid = json!({"result": {"model": "clef", "answers": {}}, "success": true});
    let (clef, fake) = serve(vec![
        (200, clef_answer("clef-flash", 1.0, 0.21), 0),
        (200, invalid, 0),
    ])
    .await;
    let mut w = world(&clef, false);
    enable_clef(&mut w, &clef);
    let out = route_detailed(&w.inputs(), &params("scope the work"))
        .await
        .unwrap();
    assert_eq!(out.result.source, RouteSource::Heuristic);
    assert_eq!(fake.hits.load(Ordering::SeqCst), 2);
}
