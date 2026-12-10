use super::*;

// ---- levels ----
// These tests set their own custom levels; none of them relies on the default levels.

/// Routes with `headroom` (account -> remaining %) and `active` (account -> runs) overridden
/// in the snapshot.
async fn route_with_state(
    w: &World,
    headroom: &[(&str, f64)],
    active: &[(&str, u32)],
    p: &RouteParams,
) -> so_core::proto::RouteResult {
    let mut snap = Snapshot::collect(&w.store, &w.accounts, 15.0, chrono::Utc::now()).unwrap();
    for a in &mut snap.accounts {
        for (name, pct) in headroom {
            if a.file.name == *name {
                a.pools.values_mut().for_each(|p| p.score = Some(*pct));
            }
        }
        for (name, n) in active {
            if a.file.name == *name {
                a.active = *n;
            }
        }
    }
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

/// A world whose decider answers `score` and whose levels are `levels`.
async fn scored(score: f64, levels: Vec<Level>) -> World {
    let (url, _) = serve(vec![(200, answer(score, 0.9), 0)]).await;
    let mut w = world(&url, true);
    w.config.router.levels = levels;
    w
}

async fn pick(score: f64, levels: Vec<Level>) -> so_core::proto::RouteResult {
    let w = scored(score, levels).await;
    route_detailed(&w.inputs(), &params("x"))
        .await
        .unwrap()
        .result
}

#[tokio::test]
async fn the_score_lands_in_the_level_that_contains_it() {
    let levels = || {
        vec![
            level("low", 0, 39, &[AGY_FAST]),
            level("high", 40, 100, &[CODEX_BIG]),
        ]
    };
    for (score, want, lvl, c) in [
        (0.4, AGY_FAST, "low", 10.0),
        (1.56, AGY_FAST, "low", 39.0),
        (1.6, CODEX_BIG, "high", 40.0),
        (4.0, CODEX_BIG, "high", 100.0),
    ] {
        let r = pick(score, levels()).await;
        assert_eq!(
            (r.choice_id.as_str(), r.level.as_deref(), r.complexity),
            (want, Some(lvl), Some(c)),
            "{score}"
        );
        assert_eq!(r.source, RouteSource::Jev);
    }
}

#[tokio::test]
async fn a_listed_model_without_an_account_is_skipped() {
    // The world has no opencode account, so the first listed model cannot run.
    let levels = vec![level(
        "all",
        0,
        100,
        &["opencode/opencode/muse-spark-1.3", CODEX_BIG],
    )];
    assert_eq!(pick(2.0, levels).await.choice_id, CODEX_BIG);
}

#[tokio::test]
async fn a_gap_goes_to_the_nearest_level_and_ties_to_the_higher() {
    let levels = || {
        vec![
            level("low", 0, 20, &[AGY_FAST]),
            level("high", 60, 100, &[CODEX_BIG]),
        ]
    };
    // 35 is 14 from low (which ends at 21) and 25 from high; 45 is 24 and 15; 40.5 is 19.5
    // from both.
    for (score, want) in [(1.4, "low"), (1.8, "high"), (1.62, "high")] {
        let r = pick(score, levels()).await;
        assert_eq!(r.level.as_deref(), Some(want), "{score}");
    }
}

#[tokio::test]
async fn list_order_beats_headroom() {
    let w = scored(3.6, vec![level("high", 0, 100, &[CODEX_BIG, AGY_FAST])]).await;
    // agy-fast has far more headroom, but codex-big is listed first.
    let r = route_with_state(&w, &[("agy-a", 99.0), ("codex-a", 5.0)], &[], &params("x")).await;
    assert_eq!(r.choice_id, CODEX_BIG);
    assert!(
        r.rationale.contains("first in the level"),
        "{}",
        r.rationale
    );
    assert_eq!(r.alternatives[0].choice_id, AGY_FAST);
    // Swapping the list swaps the pick, whatever the load.
    let w = scored(3.6, vec![level("high", 0, 100, &[AGY_FAST, CODEX_BIG])]).await;
    let r = route_with_state(
        &w,
        &[("agy-a", 5.0), ("codex-a", 99.0)],
        &[("agy-a", 1)],
        &params("x"),
    )
    .await;
    assert_eq!(r.choice_id, AGY_FAST);
    // When the first listed model cannot run, the next listed one wins.
    let mut p = params("x");
    p.exclude = vec![AGY_FAST.into()];
    let r = route_with_state(&w, &[], &[], &p).await;
    assert_eq!(r.choice_id, CODEX_BIG);
    assert!(
        r.rationale.contains("the only eligible choice"),
        "{}",
        r.rationale
    );
}

#[tokio::test]
async fn a_tier_level_ranks_by_headroom_then_load_then_config_order() {
    // The models are listed on a low level; the high level has a tier and no list.
    let mut levels = vec![
        level(
            "listed",
            0,
            9,
            &[CODEX_SMALL, "agy/gemini-3.8-flash-high/high"],
        ),
        level("tiered", 10, 100, &[]),
    ];
    levels[1].tier = Some(LevelTier::Mid);
    let w = scored(3.6, levels).await;
    let p = params("x");
    let r = route_with_state(&w, &[("agy-a", 90.0), ("codex-a", 20.0)], &[], &p).await;
    assert_eq!(r.choice_id, "agy/gemini-3.8-flash-high/high");
    assert!(r.rationale.contains("headroom"), "{}", r.rationale);
    let r = route_with_state(&w, &[("agy-a", 20.0), ("codex-a", 90.0)], &[], &p).await;
    assert_eq!(r.choice_id, CODEX_SMALL);
    // Equal headroom: fewest active runs.
    let r = route_with_state(
        &w,
        &[("agy-a", 50.0), ("codex-a", 50.0)],
        &[("agy-a", 1), ("codex-a", 0)],
        &p,
    )
    .await;
    assert_eq!(r.choice_id, CODEX_SMALL);
    // Equal headroom and load: config order, which is the order the models are listed in.
    let r = route_with_state(&w, &[("agy-a", 50.0), ("codex-a", 50.0)], &[], &p).await;
    assert_eq!(r.choice_id, CODEX_SMALL);
}

#[tokio::test]
async fn a_level_without_an_eligible_choice_falls_to_the_next_level() {
    // Complexity 55: the mid level lists nothing and has no tier. Low is 16 away, high 25.
    let mid_empty = vec![
        level("low", 0, 39, &[AGY_FAST]),
        level("mid", 40, 79, &[]),
        level("high", 80, 100, &[CODEX_BIG]),
    ];
    let r = pick(2.2, mid_empty.clone()).await;
    assert_eq!(r.choice_id, AGY_FAST);
    assert_eq!(r.level.as_deref(), Some("low"));
    assert!(
        r.rationale
            .contains("maps to level `mid`; no eligible choice there; used level `low`"),
        "{}",
        r.rationale
    );
    // Complexity 60: high is 20 away, low 21.
    assert_eq!(pick(2.4, mid_empty).await.choice_id, CODEX_BIG);
    // A listed model that is not eligible (claude ranks last) counts as none.
    let r = pick(
        3.6,
        vec![
            level("low", 0, 39, &[AGY_FAST]),
            level("high", 80, 100, &[CLAUDE_X]),
        ],
    )
    .await;
    assert_eq!(
        (r.choice_id.as_str(), r.level.as_deref()),
        (AGY_FAST, Some("low"))
    );
}

#[tokio::test]
async fn an_empty_model_list_uses_the_level_tier() {
    // Models are listed on a level that the score does not reach; `any` has only a tier.
    let mut levels = vec![
        level("listed", 0, 9, &[AGY_FAST, CODEX_BIG]),
        level("any", 10, 100, &[]),
    ];
    levels[1].tier = Some(LevelTier::High);
    assert_eq!(pick(0.4, levels.clone()).await.choice_id, CODEX_BIG);
    levels[1].tier = Some(LevelTier::Fast);
    assert_eq!(pick(3.6, levels).await.choice_id, AGY_FAST);
}

#[tokio::test]
async fn heuristic_complexity_picks_the_level_when_there_is_no_key() {
    let mut w = world("http://127.0.0.1:1/x", false);
    w.config.router.levels = vec![
        level("easy", 0, 39, &[AGY_FAST]),
        level("hard", 80, 100, &[CODEX_BIG]),
    ];
    let hard = route_detailed(&w.inputs(), &params("Refactor the architecture"))
        .await
        .unwrap()
        .result;
    assert_eq!(
        (
            hard.choice_id.as_str(),
            hard.level.as_deref(),
            hard.complexity
        ),
        (CODEX_BIG, Some("hard"), Some(85.0))
    );
    assert_eq!(hard.source, RouteSource::Heuristic);
    // Mid (55) sits in the gap: 16 from easy, 25 from hard.
    let mid = route_detailed(&w.inputs(), &params(&"a".repeat(400)))
        .await
        .unwrap()
        .result;
    assert_eq!(
        (mid.choice_id.as_str(), mid.level.as_deref()),
        (AGY_FAST, Some("easy"))
    );
}

#[tokio::test]
async fn fractional_and_boundary_complexity_follow_the_half_open_spans() {
    let levels = || {
        vec![
            level("low", 0, 39, &[AGY_FAST]),
            level("mid", 40, 79, &[CODEX_SMALL]),
            level("high", 80, 100, &[CODEX_BIG]),
        ]
    };
    for (score, c, want) in [
        (1.56, 39.0, "low"),
        (1.58, 39.5, "low"),
        (1.6, 40.0, "mid"),
        (3.196, 79.9, "mid"),
        (3.2, 80.0, "high"),
    ] {
        let w = scored(score, levels()).await;
        let r = route_detailed(&w.inputs(), &params("x"))
            .await
            .unwrap()
            .result;
        assert_eq!(
            (r.complexity, r.level.as_deref()),
            (Some(c), Some(want)),
            "{score}"
        );
    }
}

#[tokio::test]
async fn an_excluded_listed_model_is_skipped_for_the_next_listed_one() {
    let w = {
        let mut w = world("http://127.0.0.1:1/x", false);
        w.config.router.levels = vec![level("any", 0, 100, &[AGY_FAST, CODEX_SMALL, CODEX_BIG])];
        w
    };
    // Everything listed and eligible: the first listed wins.
    let r = route_detailed(&w.inputs(), &params("x"))
        .await
        .unwrap()
        .result;
    assert_eq!(r.choice_id, AGY_FAST);
    assert!(
        r.rationale.contains("first in the level"),
        "{}",
        r.rationale
    );
    let mut p = params("x");
    p.exclude = vec![AGY_FAST.into()];
    let r = route_detailed(&w.inputs(), &p).await.unwrap().result;
    assert_eq!(r.choice_id, CODEX_SMALL);
    assert!(r.alternatives.iter().all(|a| a.choice_id != AGY_FAST));
}

#[tokio::test]
async fn a_single_eligible_choice_skips_the_decider_even_with_levels() {
    let (url, fake) = serve(vec![(200, good(), 0)]).await;
    let mut w = world(&url, true);
    w.config.router.levels = vec![level("low", 0, 100, &[AGY_FAST, CODEX_BIG])];
    let mut p = params("x");
    p.exclude = vec![AGY_FAST.into()];
    let r = route_detailed(&w.inputs(), &p).await.unwrap().result;
    assert_eq!(r.choice_id, CODEX_BIG);
    assert_eq!(r.source, RouteSource::Heuristic);
    assert!(
        r.rationale.contains("the only eligible choice"),
        "{}",
        r.rationale
    );
    assert_eq!(fake.hits.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn pinned_calls_report_the_mapped_level_only() {
    let mut w = world("http://127.0.0.1:1/x", false);
    w.config.router.levels = vec![level("only", 0, 100, &[AGY_FAST, CODEX_BIG])];
    let mut p = params("x");
    p.harness = Some("codex".into());
    let r = route_detailed(&w.inputs(), &p).await.unwrap().result;
    assert_eq!(
        (r.source, r.choice_id.as_str()),
        (RouteSource::Pinned, CODEX_BIG)
    );
    assert_eq!(r.level.as_deref(), Some("only"));
}
