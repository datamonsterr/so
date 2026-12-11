#![allow(clippy::unwrap_used)]
//! `route` against an axum fake of the decider, a real in-memory store and account files.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use axum::Router;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::post;
pub(crate) use serde_json::{Value, json};
pub(crate) use so_core::config::{Level, LevelTier, OnUnreachable};
pub(crate) use so_core::proto::{RouteParams, RouteSource};
pub(crate) use so_core::{AccountFile, Choice, Config, Harness};
pub(crate) use so_router::eval::{evaluate, parse_cases};
pub(crate) use so_router::{
    Catalog, RouteCtx, RouteInputs, RouterError, Snapshot, config_fingerprint, route_detailed,
};
pub(crate) use so_store::Store;

#[derive(Clone)]
struct Fake {
    hits: Arc<AtomicUsize>,
    /// Status and body per hit number (0-based); the last entry repeats.
    script: Arc<Vec<(u16, Value, usize)>>,
    seen: Arc<std::sync::Mutex<Vec<(String, Value)>>>,
    /// Milliseconds to wait before answering hit number n (missing means no wait).
    delays: Arc<Vec<u64>>,
}

async fn handler(
    State(f): State<Fake>,
    headers: axum::http::HeaderMap,
    axum::Json(body): axum::Json<Value>,
) -> impl IntoResponse {
    let n = f.hits.fetch_add(1, Ordering::SeqCst);
    let auth = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    f.seen.lock().unwrap().push((auth, body));
    if let Some(ms) = f.delays.get(n) {
        tokio::time::sleep(std::time::Duration::from_millis(*ms)).await;
    }
    let (status, body, pad) = f.script[n.min(f.script.len() - 1)].clone();
    let mut text = body.to_string();
    text.push_str(&" ".repeat(pad));
    (
        StatusCode::from_u16(status).unwrap(),
        [
            ("content-type", "application/json"),
            ("retry-after", if status == 429 { "1" } else { "" }),
        ],
        text,
    )
}

async fn serve(script: Vec<(u16, Value, usize)>) -> (String, Fake) {
    serve_with_delays(script, vec![]).await
}

async fn serve_with_delays(script: Vec<(u16, Value, usize)>, delays: Vec<u64>) -> (String, Fake) {
    let fake = Fake {
        delays: Arc::new(delays),
        hits: Arc::new(AtomicUsize::new(0)),
        script: Arc::new(script),
        seen: Arc::default(),
    };
    let app = Router::new()
        .route("/decisions", post(handler))
        .route("/decisions/{model}", post(handler))
        .with_state(fake.clone());
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/decisions", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    (url, fake)
}

const AGY_FAST: &str = "agy/gemini-3.8-flash-low/medium";
const CODEX_BIG: &str = "codex/gpt-6.1-sol/medium";
const CODEX_SMALL: &str = "codex/gpt-5.3-codex/medium";
const CLAUDE_X: &str = "claude/claude-haiku-5-5/medium";

pub(crate) use so_testkit::level;

/// A config whose levels list `models` (name, min, max, refs).
fn cfg_with_models(levels: &[(&str, u8, u8, &[&str])]) -> Config {
    let mut config = Config::default();
    config.router.levels = levels
        .iter()
        .map(|(n, lo, hi, m)| level(n, *lo, *hi, m))
        .collect();
    config
}

struct World {
    _dir: tempfile::TempDir,
    config: Config,
    store: Store,
    accounts: Vec<AccountFile>,
    catalog: Catalog,
    http: reqwest::Client,
}

fn world(endpoint: &str, key: bool) -> World {
    let dir = tempfile::tempdir().unwrap();
    // Fast work goes to agy (Claude is listed too, but ranks last), hard work to codex.
    let mut config = cfg_with_models(&[
        ("low", 0, 37, &[AGY_FAST, CLAUDE_X]),
        ("high", 63, 100, &[CODEX_BIG]),
    ]);
    config.router.levels.insert(
        1,
        Level {
            name: "mid".into(),
            min: 38,
            max: 62,
            tier: Some(LevelTier::Mid),
            models: Vec::new(),
            families: std::collections::BTreeMap::new(),
        },
    );
    config.router.clef.key_file = dir
        .path()
        .join("no-cloudflare.env")
        .to_string_lossy()
        .into_owned();
    config.router.jev.endpoint = endpoint.into();
    // Tests opt in to the fallback model; the default one would add hits to every script.
    config.router.jev.fallback_model = None;
    config.router.jev.key_env = "SO_ROUTER_TEST_KEY_UNSET".into();
    if key {
        let f = dir.path().join(".env");
        std::fs::write(&f, "SO_ROUTER_TEST_KEY_UNSET=sk-test-secret\n").unwrap();
        config.router.jev.key_file = Some(f.to_string_lossy().into_owned());
    }
    let accounts = vec![
        AccountFile::new("agy-a", Harness::Agy, "/h/a", "agy").unwrap(),
        AccountFile::new("codex-a", Harness::Codex, "/h/c", "codex").unwrap(),
        AccountFile::new("claude-a", Harness::Claude, "/h/l", "claude").unwrap(),
    ];
    World {
        _dir: dir,
        config,
        store: Store::open_in_memory().unwrap(),
        accounts,
        catalog: Catalog::default_catalog(),
        http: reqwest::Client::new(),
    }
}

impl World {
    fn inputs(&self) -> RouteInputs<'_> {
        RouteInputs::new(
            &self.config,
            &self.store,
            &self.accounts,
            &self.catalog,
            &self.http,
        )
    }
}

fn params(prompt: &str) -> RouteParams {
    RouteParams {
        prompt: prompt.into(),
        ..RouteParams::default()
    }
}

fn pin(model: &str) -> RouteParams {
    RouteParams {
        model: Some(model.into()),
        ..params("x")
    }
}

/// A `score` answer with explicit probabilities.
fn answer_with(score: f64, conf: f64, probs: Value) -> Value {
    json!({"answers": {"complexity": {"type": "score", "score": score,
        "confidence": conf, "probabilities": probs, "legend": {}}},
        "usage": {"input_tokens": 12, "output_tokens": 3, "cost": 0.001}})
}

/// A valid `score` answer: the probability mass sits on the two anchors around `score`.
fn answer(score: f64, conf: f64) -> Value {
    let lo = score.floor() as usize;
    let frac = score - score.floor();
    let mut probs = serde_json::Map::new();
    for i in 0..5 {
        let p = if i == lo {
            1.0 - frac
        } else if i == lo + 1 {
            frac
        } else {
            0.0
        };
        probs.insert(i.to_string(), json!(p));
    }
    answer_with(score, conf, Value::Object(probs))
}

fn answer_with_family(score: f64, conf: f64, family: &str, family_conf: f64) -> Value {
    let mut base = answer(score, conf);
    base["answers"]["task_family"] = json!({
        "type": "choice",
        "choice": family,
        "confidence": family_conf,
        "probabilities": {
            family: family_conf,
            "other": (1.0 - family_conf).max(0.0)
        }
    });
    base
}

/// Complexity 10: the default low level, whose tier is fast, so `agy-fast`.
fn good() -> Value {
    answer(0.4, 0.9)
}

fn models_seen(fake: &Fake) -> Vec<String> {
    fake.seen
        .lock()
        .unwrap()
        .iter()
        .map(|(_, b)| b["model"].as_str().unwrap().to_string())
        .collect()
}

fn with_fallback(w: &mut World) {
    w.config.router.jev.fallback_model = Some("fallback/model".into());
}

mod account_choice;
mod decider;
mod decision_cache;
mod fallback;
mod levels;
