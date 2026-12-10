use super::*;

// ---- account choice ----

/// A world with two accounts per harness, named `<harness>-1` and `<harness>-2`, and every
/// harness's model listed on one level. Routing is pinned to the ref given.
fn two_account_world() -> World {
    let mut w = world("http://127.0.0.1:1/x", false);
    w.config = cfg_with_models(&[(
        "all",
        0,
        100,
        &[
            "codex/gpt-6.1-sol/high",
            "agy/gemini-3.8-flash-low/low",
            "agy/claude-sonnet-4-6/thinking",
            "opencode/opencode/muse-spark-1.3",
            "claude/claude-sonnet-5-5/medium",
        ],
    )]);
    w.accounts = Vec::new();
    for (h, bin) in [
        (Harness::Codex, "codex"),
        (Harness::Agy, "agy"),
        (Harness::Opencode, "opencode"),
        (Harness::Claude, "claude"),
    ] {
        for n in 1..=2 {
            w.accounts.push(
                AccountFile::new(&format!("{h}-{n}"), h, &format!("/h/{h}{n}"), bin).unwrap(),
            );
        }
    }
    w
}

/// Routes `p` with the snapshot adjusted by `edit`.
async fn route_edited(
    w: &World,
    p: &RouteParams,
    edit: impl FnOnce(&mut Snapshot),
) -> so_core::proto::RouteResult {
    let mut snap = Snapshot::collect(&w.store, &w.accounts, 15.0, chrono::Utc::now()).unwrap();
    edit(&mut snap);
    let ctx = RouteCtx {
        config: &w.config,
        catalog: &w.catalog,
        snapshot: &snap,
        http: &w.http,
        env: |_| None,
        cache: None,
    };
    so_router::route_with(&ctx, p).await.unwrap().result
}

fn account_mut<'a>(snap: &'a mut Snapshot, name: &str) -> &'a mut so_router::AccountState {
    snap.accounts
        .iter_mut()
        .find(|a| a.file.name == name)
        .unwrap()
}

fn set_score(snap: &mut Snapshot, account: &str, pool: &str, score: Option<f64>) {
    account_mut(snap, account)
        .pools
        .get_mut(pool)
        .unwrap()
        .score = score;
}

#[tokio::test]
async fn the_rationale_ends_with_the_account_and_why_for_every_harness() {
    let w = two_account_world();
    for (model, harness, pool) in [
        ("codex/gpt-6.1-sol/high", "codex", "default"),
        ("agy/gemini-3.8-flash-low/low", "agy", "gemini"),
        ("agy/claude-sonnet-4-6/thinking", "agy", "claude"),
        ("opencode/opencode/muse-spark-1.3", "opencode", "default"),
        ("claude/claude-sonnet-5-5/medium", "claude", "default"),
    ] {
        let (a, b) = (format!("{harness}-1"), format!("{harness}-2"));
        let r = route_edited(&w, &pin(model), |s| {
            set_score(s, &a, pool, Some(30.0));
            set_score(s, &b, pool, Some(80.0));
        })
        .await;
        assert_eq!(r.account, b, "{model}");
        assert_eq!(r.ranked_accounts, [b.clone(), a.clone()], "{model}");
        assert!(
            r.rationale
                .ends_with(&format!("account {b}: most headroom (80%).")),
            "{}",
            r.rationale
        );
    }
}

#[tokio::test]
async fn account_ties_break_by_load_then_priority_then_least_recently_used() {
    let w = two_account_world();
    let p = pin("codex/gpt-6.1-sol/high");
    // Equal headroom: the account with fewer active runs.
    let r = route_edited(&w, &p, |s| {
        account_mut(s, "codex-1").active = 1;
    })
    .await;
    assert_eq!(r.account, "codex-2");
    assert!(
        r.rationale
            .ends_with("account codex-2: fewest active runs (0)."),
        "{}",
        r.rationale
    );
    // Equal headroom and load: the higher account priority.
    let r = route_edited(&w, &p, |s| {
        account_mut(s, "codex-2").file.priority = 5;
    })
    .await;
    assert_eq!(r.account, "codex-2");
    assert!(
        r.rationale.ends_with("account codex-2: higher priority."),
        "{}",
        r.rationale
    );
    // Equal on all of those: the one used least recently (never used goes first).
    let r = route_edited(&w, &p, |s| {
        account_mut(s, "codex-1").last_attempt = Some(chrono::Utc::now());
    })
    .await;
    assert_eq!(r.account, "codex-2");
    assert!(
        r.rationale
            .ends_with("account codex-2: least recently used."),
        "{}",
        r.rationale
    );
}

#[tokio::test]
async fn unknown_headroom_counts_as_fifty_percent_in_account_choice() {
    let w = two_account_world();
    let r = route_edited(&w, &pin("codex/gpt-6.1-sol/high"), |s| {
        set_score(s, "codex-1", "default", Some(30.0));
        set_score(s, "codex-2", "default", None);
    })
    .await;
    assert_eq!(r.account, "codex-2");
    assert!(
        r.rationale
            .ends_with("account codex-2: most headroom (50%)."),
        "{}",
        r.rationale
    );
}

#[tokio::test]
async fn an_account_at_its_cap_or_disabled_leaves_the_only_usable_one() {
    let mut w = two_account_world();
    let p = pin("codex/gpt-6.1-sol/high");
    // codex-1 is at its cap.
    let r = route_edited(&w, &p, |s| {
        let a = account_mut(s, "codex-1");
        a.active = a.file.cap;
        set_score(s, "codex-1", "default", Some(99.0));
    })
    .await;
    assert_eq!(r.account, "codex-2");
    assert!(
        r.rationale
            .ends_with("account codex-2: the only usable account."),
        "{}",
        r.rationale
    );
    // codex-2 is disabled: it is not in the snapshot at all.
    w.accounts
        .iter_mut()
        .find(|a| a.name == "codex-2")
        .unwrap()
        .enabled = false;
    let r = route_edited(&w, &p, |_| {}).await;
    assert_eq!(r.account, "codex-1");
    assert!(
        r.rationale
            .ends_with("account codex-1: the only usable account."),
        "{}",
        r.rationale
    );
}

#[tokio::test]
async fn agy_gemini_and_claude_pools_are_ranked_separately() {
    let w = two_account_world();
    let edit = |s: &mut Snapshot| {
        set_score(s, "agy-1", "gemini", Some(90.0));
        set_score(s, "agy-1", "claude", Some(10.0));
        set_score(s, "agy-2", "gemini", Some(20.0));
        set_score(s, "agy-2", "claude", Some(70.0));
    };
    let r = route_edited(&w, &pin("agy/gemini-3.8-flash-low/low"), edit).await;
    assert_eq!(r.account, "agy-1");
    assert!(
        r.rationale.ends_with("account agy-1: most headroom (90%)."),
        "{}",
        r.rationale
    );
    let r = route_edited(&w, &pin("agy/claude-sonnet-4-6/thinking"), edit).await;
    assert_eq!(r.account, "agy-2");
    assert!(
        r.rationale.ends_with("account agy-2: most headroom (70%)."),
        "{}",
        r.rationale
    );
    // An exhausted claude pool on agy-2 leaves agy-1 for claude models only.
    let r = route_edited(&w, &pin("agy/claude-sonnet-4-6/thinking"), |s| {
        edit(s);
        let p = account_mut(s, "agy-2").pools.get_mut("claude").unwrap();
        p.available = false;
        p.status = so_core::HeadroomStatus::Exhausted;
    })
    .await;
    assert_eq!(r.account, "agy-1");
    assert!(
        r.rationale
            .ends_with("account agy-1: the only usable account."),
        "{}",
        r.rationale
    );
    let r = route_edited(&w, &pin("agy/gemini-3.8-flash-low/low"), |s| {
        edit(s);
        let p = account_mut(s, "agy-2").pools.get_mut("claude").unwrap();
        p.available = false;
    })
    .await;
    assert_eq!(r.ranked_accounts, ["agy-1", "agy-2"]);
}

#[tokio::test]
async fn reserved_account_requires_an_account_pin() {
    let mut w = world("http://localhost", false);
    w.config.orchestrator.reserved_accounts = vec!["codex-a".into()];
    w.config.router.levels = vec![level("all", 0, 100, &[CODEX_BIG])];
    let mut p = params("implement a feature");
    assert!(route_detailed(&w.inputs(), &p).await.is_err());
    p.harness = Some("codex".into());
    assert!(route_detailed(&w.inputs(), &p).await.is_err());
    p.account = Some("codex-a".into());
    assert_eq!(
        route_detailed(&w.inputs(), &p)
            .await
            .unwrap()
            .result
            .account,
        "codex-a"
    );
}

#[tokio::test]
async fn task_family_precedence_preferred_model_wins_and_surfaces_in_rationale_and_metadata() {
    let (url, _) = serve(vec![(
        200,
        answer_with_family(3.4, 0.9, "code_review", 0.85),
        0,
    )])
    .await;
    let mut w = world(&url, true);
    let choice_fast: Choice = AGY_FAST.parse().unwrap();
    let mut high_level = level("high", 63, 100, &[CODEX_BIG, AGY_FAST]);
    high_level
        .families
        .insert(so_core::config::TaskFamily::CodeReview, vec![choice_fast]);
    w.config.router.levels = vec![high_level];

    let out = route_detailed(&w.inputs(), &params("review this PR"))
        .await
        .unwrap();
    let r = out.result;
    assert_eq!(r.source, RouteSource::Jev);
    assert_eq!(r.choice_id, AGY_FAST);
    assert_eq!(r.task_family, Some(so_core::config::TaskFamily::CodeReview));
    assert!(
        r.rationale.contains("preferred for code_review"),
        "rationale: {}",
        r.rationale
    );
    assert!(
        r.rationale.contains("task family `code_review`"),
        "rationale: {}",
        r.rationale
    );
}

#[tokio::test]
async fn task_family_multiple_preferred_models_preserves_order() {
    let (url, _) = serve(vec![(
        200,
        answer_with_family(3.4, 0.9, "planning", 0.9),
        0,
    )])
    .await;
    let mut w = world(&url, true);
    let choice_fast: Choice = AGY_FAST.parse().unwrap();
    let choice_small: Choice = CODEX_SMALL.parse().unwrap();
    let mut high_level = level("high", 63, 100, &[CODEX_BIG, AGY_FAST, CODEX_SMALL]);
    high_level.families.insert(
        so_core::config::TaskFamily::Planning,
        vec![choice_small.clone(), choice_fast.clone()],
    );
    w.config.router.levels = vec![high_level];

    // First preferred model (CODEX_SMALL) wins over CODEX_BIG and AGY_FAST
    let out = route_detailed(&w.inputs(), &params("architect the system"))
        .await
        .unwrap();
    assert_eq!(out.result.choice_id, CODEX_SMALL);
    assert_eq!(
        out.result.task_family,
        Some(so_core::config::TaskFamily::Planning)
    );
    assert!(out.result.rationale.contains("preferred for planning"));

    // When CODEX_SMALL is excluded, second preferred (AGY_FAST) wins
    let mut p = params("architect the system");
    p.exclude = vec![CODEX_SMALL.into()];
    let out2 = route_detailed(&w.inputs(), &p).await.unwrap();
    assert_eq!(out2.result.choice_id, AGY_FAST);
    assert!(out2.result.rationale.contains("preferred for planning"));
}

#[tokio::test]
async fn task_family_fallback_when_preferred_model_ineligible() {
    let (url, _) = serve(vec![(
        200,
        answer_with_family(3.4, 0.9, "debugging", 0.9),
        0,
    )])
    .await;
    let mut w = world(&url, true);
    let choice_fast: Choice = AGY_FAST.parse().unwrap();
    let mut high_level = level("high", 63, 100, &[CODEX_BIG, CODEX_SMALL, AGY_FAST]);
    high_level
        .families
        .insert(so_core::config::TaskFamily::Debugging, vec![choice_fast]);
    w.config.router.levels = vec![high_level];

    // Exclude the preferred model AGY_FAST; CODEX_BIG and CODEX_SMALL remain eligible (>1 choice)
    let mut p = params("debug crash");
    p.exclude = vec![AGY_FAST.into()];
    let out = route_detailed(&w.inputs(), &p).await.unwrap();
    // Falls back to level ordering (CODEX_BIG)
    assert_eq!(out.result.choice_id, CODEX_BIG);
    assert_eq!(
        out.result.task_family,
        Some(so_core::config::TaskFamily::Debugging)
    );
    assert!(out.result.rationale.contains("first in the level"));
}

#[tokio::test]
async fn task_family_fallback_on_missing_or_unknown_family_data() {
    // Decider returns unknown family string
    let mut resp = answer(3.4, 0.9);
    resp["answers"]["task_family"] = json!({
        "type": "choice",
        "choice": "unrecognized_family_data",
        "confidence": 0.5
    });
    let (url, _) = serve(vec![(200, resp, 0)]).await;
    let mut w = world(&url, true);
    let choice_fast: Choice = AGY_FAST.parse().unwrap();
    let mut high_level = level("high", 63, 100, &[CODEX_BIG, AGY_FAST]);
    high_level
        .families
        .insert(so_core::config::TaskFamily::CodeReview, vec![choice_fast]);
    w.config.router.levels = vec![high_level];

    let out = route_detailed(&w.inputs(), &params("some prompt"))
        .await
        .unwrap();
    // Falls back to level ordering (CODEX_BIG) with no task_family metadata
    assert_eq!(out.result.choice_id, CODEX_BIG);
    assert_eq!(out.result.task_family, None);
    assert!(out.result.rationale.contains("first in the level"));
    assert!(!out.result.rationale.contains("task family"));
}

#[tokio::test]
async fn task_family_unconfigured_other_falls_back_to_level_order() {
    let (url, _) = serve(vec![(200, answer_with_family(3.4, 0.9, "other", 0.9), 0)]).await;
    let mut w = world(&url, true);
    let high_level = level("high", 63, 100, &[CODEX_BIG, AGY_FAST]);
    w.config.router.levels = vec![high_level];

    let out = route_detailed(&w.inputs(), &params("general work"))
        .await
        .unwrap();
    assert_eq!(out.result.choice_id, CODEX_BIG);
    assert_eq!(
        out.result.task_family,
        Some(so_core::config::TaskFamily::Other)
    );
    assert!(out.result.rationale.contains("first in the level"));
}

#[tokio::test]
async fn pinned_and_single_choice_preserve_legacy_behavior_and_no_decider_call() {
    // When pinned, decider should not be called
    let (url, fake) = serve(vec![]).await;
    let w = world(&url, true);
    let mut p = params("implement feature");
    p.model = Some(CODEX_BIG.into());
    let out = route_detailed(&w.inputs(), &p).await.unwrap();
    assert_eq!(out.result.source, RouteSource::Pinned);
    assert_eq!(out.result.choice_id, CODEX_BIG);
    assert_eq!(out.result.task_family, None);
    assert_eq!(fake.hits.load(Ordering::SeqCst), 0);

    // Single eligible choice should not call decider
    let mut w_single = world(&url, true);
    w_single.config.router.levels = vec![level("high", 0, 100, &[CODEX_BIG])];
    let out_single = route_detailed(&w_single.inputs(), &params("test"))
        .await
        .unwrap();
    assert_eq!(out_single.result.choice_id, CODEX_BIG);
    assert_eq!(fake.hits.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn task_family_pref_outside_level_models_preserves_canonical_level_ordering() {
    let (url, _) = serve(vec![(
        200,
        answer_with_family(3.4, 0.9, "code_review", 0.9),
        0,
    )])
    .await;
    let mut w = world(&url, true);
    // Level models only lists CODEX_BIG and AGY_FAST
    let mut high_level = level("high", 63, 100, &[CODEX_BIG, AGY_FAST]);
    // Preferred model CODEX_SMALL is outside the level's models
    let choice_outside: Choice = CODEX_SMALL.parse().unwrap();
    high_level.families.insert(
        so_core::config::TaskFamily::CodeReview,
        vec![choice_outside],
    );
    w.config.router.levels = vec![high_level];

    let out = route_detailed(&w.inputs(), &params("review this code"))
        .await
        .unwrap();
    // Falls back to canonical level order: CODEX_BIG wins, CODEX_SMALL is never selected
    assert_eq!(out.result.choice_id, CODEX_BIG);
    assert_eq!(
        out.result.task_family,
        Some(so_core::config::TaskFamily::CodeReview)
    );
    assert!(out.result.rationale.contains("first in the level"));
}

#[tokio::test]
async fn task_family_unavailable_preferred_candidate_preserves_canonical_fallback() {
    let (url, _) = serve(vec![(
        200,
        answer_with_family(3.4, 0.9, "debugging", 0.9),
        0,
    )])
    .await;
    let mut w = world(&url, true);
    let choice_fast: Choice = AGY_FAST.parse().unwrap();
    let mut high_level = level("high", 63, 100, &[CODEX_BIG, AGY_FAST, CODEX_SMALL]);
    high_level
        .families
        .insert(so_core::config::TaskFamily::Debugging, vec![choice_fast]);
    w.config.router.levels = vec![high_level];

    // Exclude preferred candidate AGY_FAST
    let mut p = params("debug crash");
    p.exclude = vec![AGY_FAST.into()];
    let out = route_detailed(&w.inputs(), &p).await.unwrap();
    // Canonical fallback order among remaining candidates: CODEX_BIG wins
    assert_eq!(out.result.choice_id, CODEX_BIG);
    assert!(out.result.rationale.contains("first in the level"));
}

#[tokio::test]
async fn task_family_absent_question_in_decider_payload_preserves_level_ordering() {
    // Pure complexity answer without task_family question
    let resp = answer(3.4, 0.9);
    let (url, _) = serve(vec![(200, resp, 0)]).await;
    let mut w = world(&url, true);
    let choice_fast: Choice = AGY_FAST.parse().unwrap();
    let mut high_level = level("high", 63, 100, &[CODEX_BIG, AGY_FAST]);
    high_level
        .families
        .insert(so_core::config::TaskFamily::CodeReview, vec![choice_fast]);
    w.config.router.levels = vec![high_level];

    let out = route_detailed(&w.inputs(), &params("review code"))
        .await
        .unwrap();
    assert_eq!(out.result.choice_id, CODEX_BIG);
    assert_eq!(out.result.task_family, None);
    assert!(out.result.rationale.contains("first in the level"));
}

#[tokio::test]
async fn task_family_low_confidence_preserves_level_order_without_rejecting_complexity() {
    // Complexity confidence is high (0.90 >= default policy 0.45), but family confidence is low (0.20 < 0.45)
    let (url, _) = serve(vec![(
        200,
        answer_with_family(3.4, 0.9, "code_review", 0.20),
        0,
    )])
    .await;
    let mut w = world(&url, true);
    let choice_fast: Choice = AGY_FAST.parse().unwrap();
    let mut high_level = level("high", 63, 100, &[CODEX_BIG, AGY_FAST]);
    high_level
        .families
        .insert(so_core::config::TaskFamily::CodeReview, vec![choice_fast]);
    w.config.router.levels = vec![high_level];

    let out = route_detailed(&w.inputs(), &params("review code"))
        .await
        .unwrap();
    // Valid complexity is NOT rejected: source is Jev, complexity is 85.0
    assert_eq!(out.result.source, RouteSource::Jev);
    assert_eq!(out.result.complexity, Some(85.0));
    // Low-confidence task_family is dropped: ordinary level ordering preserved (CODEX_BIG wins)
    assert_eq!(out.result.task_family, None);
    assert_eq!(out.result.choice_id, CODEX_BIG);
    assert!(out.result.rationale.contains("first in the level"));
    assert!(!out.result.rationale.contains("preferred for code_review"));
}

#[tokio::test]
async fn task_family_zero_confidence_preserves_level_order() {
    let (url, _) = serve(vec![(
        200,
        answer_with_family(3.4, 0.9, "code_review", 0.0),
        0,
    )])
    .await;
    let mut w = world(&url, true);
    let choice_fast: Choice = AGY_FAST.parse().unwrap();
    let mut high_level = level("high", 63, 100, &[CODEX_BIG, AGY_FAST]);
    high_level
        .families
        .insert(so_core::config::TaskFamily::CodeReview, vec![choice_fast]);
    w.config.router.levels = vec![high_level];

    let out = route_detailed(&w.inputs(), &params("review code"))
        .await
        .unwrap();
    assert_eq!(out.result.source, RouteSource::Jev);
    assert_eq!(out.result.complexity, Some(85.0));
    assert_eq!(out.result.task_family, None);
    assert_eq!(out.result.choice_id, CODEX_BIG);
    assert!(out.result.rationale.contains("first in the level"));
}

#[tokio::test]
async fn task_family_missing_confidence_and_no_probabilities_preserves_level_order() {
    let mut resp = answer(3.4, 0.9);
    resp["answers"]["task_family"] = json!({
        "type": "choice",
        "choice": "code_review"
    });
    let (url, _) = serve(vec![(200, resp, 0)]).await;
    let mut w = world(&url, true);
    let choice_fast: Choice = AGY_FAST.parse().unwrap();
    let mut high_level = level("high", 63, 100, &[CODEX_BIG, AGY_FAST]);
    high_level
        .families
        .insert(so_core::config::TaskFamily::CodeReview, vec![choice_fast]);
    w.config.router.levels = vec![high_level];

    let out = route_detailed(&w.inputs(), &params("review code"))
        .await
        .unwrap();
    assert_eq!(out.result.source, RouteSource::Jev);
    assert_eq!(out.result.complexity, Some(85.0));
    assert_eq!(out.result.task_family, None);
    assert_eq!(out.result.choice_id, CODEX_BIG);
    assert!(out.result.rationale.contains("first in the level"));
}

#[tokio::test]
async fn task_family_invalid_confidence_preserves_level_order() {
    let mut resp = answer(3.4, 0.9);
    resp["answers"]["task_family"] = json!({
        "type": "choice",
        "choice": "code_review",
        "confidence": -0.5
    });
    let (url, _) = serve(vec![(200, resp, 0)]).await;
    let mut w = world(&url, true);
    let choice_fast: Choice = AGY_FAST.parse().unwrap();
    let mut high_level = level("high", 63, 100, &[CODEX_BIG, AGY_FAST]);
    high_level
        .families
        .insert(so_core::config::TaskFamily::CodeReview, vec![choice_fast]);
    w.config.router.levels = vec![high_level];

    let out = route_detailed(&w.inputs(), &params("review code"))
        .await
        .unwrap();
    assert_eq!(out.result.source, RouteSource::Jev);
    assert_eq!(out.result.complexity, Some(85.0));
    assert_eq!(out.result.task_family, None);
    assert_eq!(out.result.choice_id, CODEX_BIG);
    assert!(out.result.rationale.contains("first in the level"));
}

#[tokio::test]
async fn task_family_choice_probability_used_when_confidence_key_missing() {
    let mut resp = answer(3.4, 0.9);
    resp["answers"]["task_family"] = json!({
        "type": "choice",
        "choice": "code_review",
        "probabilities": {
            "code_review": 0.88,
            "other": 0.12
        }
    });
    let (url, _) = serve(vec![(200, resp, 0)]).await;
    let mut w = world(&url, true);
    let choice_fast: Choice = AGY_FAST.parse().unwrap();
    let mut high_level = level("high", 63, 100, &[CODEX_BIG, AGY_FAST]);
    high_level
        .families
        .insert(so_core::config::TaskFamily::CodeReview, vec![choice_fast]);
    w.config.router.levels = vec![high_level];

    let out = route_detailed(&w.inputs(), &params("review code"))
        .await
        .unwrap();
    assert_eq!(out.result.source, RouteSource::Jev);
    assert_eq!(out.result.complexity, Some(85.0));
    assert_eq!(
        out.result.task_family,
        Some(so_core::config::TaskFamily::CodeReview)
    );
    // Choice probability >= policy threshold allows preferred model to win
    assert_eq!(out.result.choice_id, AGY_FAST);
    assert!(out.result.rationale.contains("preferred for code_review"));
}
