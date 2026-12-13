//! Provider-specific request contracts for explicit System One selections.

use std::io::Read;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use so_core::config::{COMPLEXITY_ANCHORS, Policy, SystemOne, SystemOneProvider};

use crate::decider::{
    DeciderClient, DeciderDecision, DeciderFailure, DeciderRequest, EnvFn, Failed, Validated,
    decider_task,
};

/// OpenRouter's model catalogue filtered to System One decisions.
pub async fn openrouter_models(http: &reqwest::Client) -> Result<Vec<String>, &'static str> {
    openrouter_models_at(http, "https://openrouter.ai/api/v1/models").await
}

async fn openrouter_models_at(
    http: &reqwest::Client,
    endpoint: &str,
) -> Result<Vec<String>, &'static str> {
    const FAILURE: &str = "OpenRouter Decisions catalogue unavailable";
    let mut url = reqwest::Url::parse(endpoint).map_err(|_| FAILURE)?;
    url.query_pairs_mut()
        .append_pair("output_modalities", "decisions");
    let response = http
        .get(url)
        .timeout(Duration::from_secs(10))
        .send()
        .await
        .map_err(|_| FAILURE)?;
    if !response.status().is_success() {
        return Err(FAILURE);
    }
    #[derive(serde::Deserialize)]
    struct Catalogue {
        data: Vec<Model>,
    }
    #[derive(serde::Deserialize)]
    struct Model {
        id: String,
    }
    let body = crate::http::read_capped(response, crate::decider::MAX_RESPONSE)
        .await
        .map_err(|_| FAILURE)?;
    let catalogue: Catalogue = serde_json::from_slice(&body).map_err(|_| FAILURE)?;
    let mut models: Vec<_> = catalogue.data.into_iter().map(|model| model.id).collect();
    models.sort_unstable();
    models.dedup();
    Ok(models)
}

/// An explicitly pasted key takes precedence over the provider's environment variable.
pub fn resolve_key(config: &SystemOne, env: EnvFn) -> Option<String> {
    let key = match &config.key_file {
        Some(path) => {
            let metadata = std::fs::symlink_metadata(path).ok()?;
            if !metadata.is_file() {
                return None;
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                if metadata.permissions().mode() & 0o777 != 0o600 {
                    return None;
                }
            }
            let mut key = String::new();
            std::fs::File::open(path)
                .ok()?
                .take(4097)
                .read_to_string(&mut key)
                .ok()?;
            key
        }
        None => env(config.provider.key_env())?,
    };
    let key = key.trim();
    (!key.is_empty() && key.len() <= 4096 && key.bytes().all(|b| b.is_ascii_graphic()))
        .then(|| key.to_owned())
}

pub(crate) async fn decide(
    http: &reqwest::Client,
    config: &SystemOne,
    policy: &Policy,
    timeout: Duration,
    key: &str,
    request: &DeciderRequest<'_>,
) -> Result<DeciderDecision, DeciderFailure> {
    let endpoint = config.endpoint();
    let client = DeciderClient {
        backend: config.provider.backend(),
        http,
        endpoint: &endpoint,
        key,
        policy,
        input_price_per_million: (config.provider == SystemOneProvider::Cloudflare).then_some({
            match config.model.as_str() {
                "clef" => 0.24,
                "clef-flash" => 0.038,
                "clairic" => 0.24,
                "clairic-flash" => 0.10,
                _ => 0.0,
            }
        }),
    };
    ask(client, config, request, timeout).await
}

async fn ask(
    client: DeciderClient<'_>,
    config: &SystemOne,
    request: &DeciderRequest<'_>,
    timeout: Duration,
) -> Result<DeciderDecision, DeciderFailure> {
    let result = client
        .decide_model(&config.model, request, Instant::now() + timeout)
        .await;
    result.map_err(|failure| {
        let mut failure = match failure {
            Failed::Model(failure) | Failed::Unusable(failure) => DeciderFailure {
                unreachable: true,
                ..failure
            },
            Failed::Final(failure) => failure,
            Failed::Gated(boxed) => boxed.0,
        };
        if failure.unreachable {
            failure.reason = format!(
                "decider unreachable: {} model `{}`: {}",
                config.provider.as_str(),
                config.model,
                failure.reason
            );
        }
        failure
    })
}

/// Clairic estimates a bounded value. Its interval is not a score probability distribution.
pub(crate) fn clairic_payload(model: &str, req: &DeciderRequest<'_>) -> Value {
    let anchors = COMPLEXITY_ANCHORS.join("; ");
    json!({
        "model": model,
        "state": format!("Agent: {}\nTask: {}", req.agent, decider_task(req.task)),
        "fields": {
            "complexity": {
                "type": "estimate",
                "min": 0,
                "max": 100,
                "step": 1,
                "instructions": format!(
                    "{}\nEstimate complexity on a scale from 0 to 100 using these ordered anchors: {anchors}",
                    req.routing_instruction
                ),
            }
        }
    })
}

pub(crate) fn validate_clairic(data: &Value) -> Result<Validated, String> {
    let answer = data
        .pointer("/answers/complexity")
        .filter(|answer| answer.get("type").and_then(Value::as_str) == Some("estimate"))
        .ok_or("response has no complexity estimate")?;
    let complexity = answer
        .get("median")
        .and_then(Value::as_f64)
        .filter(|value| (0.0..=100.0).contains(value))
        .ok_or("median must be between 0 and 100")?;
    Ok(Validated {
        score: complexity * (COMPLEXITY_ANCHORS.len() - 1) as f64 / 100.0,
        complexity,
        confidence: None,
        probabilities: Default::default(),
        task_family: None,
        task_family_confidence: None,
        task_family_probabilities: Default::default(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{Json, Router, extract::OriginalUri, http::HeaderMap, routing::post};
    use std::sync::{Arc, Mutex};

    #[tokio::test]
    async fn openrouter_catalogue_requests_decisions_without_a_bearer_key() {
        use axum::routing::get;
        let app = Router::new().route(
            "/api/v1/models",
            get(
                |OriginalUri(uri): OriginalUri, headers: HeaderMap| async move {
                    assert_eq!(uri.query(), Some("output_modalities=decisions"));
                    assert!(!headers.contains_key("authorization"));
                    Json(json!({"data": [
                        {"id": "liquid/d1.2", "name": "Liquid D1.2"},
                        {"id": "cloudflare/clef-flash", "name": "Clef Flash"}
                    ]}))
                },
            ),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let local = format!("http://{}/api/v1/models", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let ids = openrouter_models_at(&reqwest::Client::new(), &local)
            .await
            .unwrap();
        server.abort();
        assert_eq!(ids, ["cloudflare/clef-flash", "liquid/d1.2"]);
    }

    #[tokio::test]
    async fn each_provider_uses_its_own_endpoint_auth_and_response_contract() {
        use SystemOneProvider::*;
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .build()
            .unwrap();
        let policy = Policy::default();
        let request = DeciderRequest {
            task: "Review an implementation",
            routing_instruction: "Use the configured rubric",
            agent: "worker",
            ask_task_family: true,
        };
        let account = "0123456789abcdef0123456789abcdef";
        for (provider, model, host, path, credential, clairic) in [
            (
                OpenRouter,
                "liquid/d1.2",
                "openrouter.ai",
                "/api/alpha/decisions",
                "fixture-or-key",
                false,
            ),
            (
                TypeSafe,
                "jev-latest",
                "api.typesafe.ai",
                "/v1/systemone",
                "fixture-ts-key",
                false,
            ),
            (
                Cloudflare,
                "clef-flash",
                "api.cloudflare.com",
                "/client/v4/accounts/0123456789abcdef0123456789abcdef/ai/run/@cf/cloudflare/clef-flash",
                "fixture-cf-key",
                false,
            ),
            (
                Cloudflare,
                "clairic",
                "api.cloudflare.com",
                "/client/v4/accounts/0123456789abcdef0123456789abcdef/ai/run/@cf/cloudflare/clairic",
                "fixture-cf-key",
                true,
            ),
        ] {
            let config = SystemOne {
                provider,
                model: model.to_owned(),
                account_id: (provider == Cloudflare).then(|| account.to_owned()),
                key_file: None,
            };
            let endpoint = reqwest::Url::parse(&config.endpoint()).unwrap();
            assert_eq!(endpoint.host_str(), Some(host));
            assert_eq!(endpoint.scheme(), "https");
            assert_eq!(endpoint.path(), path);

            let state = Arc::new(Mutex::new(Vec::new()));
            let received = state.clone();
            let app = Router::new().fallback(post(
                move |OriginalUri(uri): OriginalUri,
                      headers: HeaderMap,
                      Json(body): Json<Value>| {
                    let received = received.clone();
                    async move {
                        let has_key = headers
                            .get("authorization")
                            .and_then(|val| val.to_str().ok())
                            .is_some_and(|val| val == format!("Bearer {credential}"));
                        received
                            .lock()
                            .unwrap()
                            .push((uri.path().to_owned(), has_key, body));
                        let probabilities: serde_json::Map<String, Value> = COMPLEXITY_ANCHORS
                            .iter()
                            .enumerate()
                            .map(|(i, _)| (i.to_string(), if i == 1 { json!(1) } else { json!(0) }))
                            .collect();
                        let payload = if clairic {
                            json!({"model": model, "answers": {"complexity": {
                                "type": "estimate", "median": 73, "p10": 57, "p90": 86
                            }}})
                        } else {
                            json!({"model": credential, "answers": {
                                "complexity": {
                                    "type": "score", "score": 1, "confidence": 0.95,
                                    "probabilities": probabilities
                                },
                                "task_family": {
                                    "type": "choice", "choice": "code_review", "confidence": 0.98,
                                    "probabilities": {"code_review": 0.98, (credential): 0.02}
                                }
                            }})
                        };
                        Json(if provider == Cloudflare {
                            json!({"success": true, "result": payload})
                        } else {
                            payload
                        })
                    }
                },
            ));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let local = format!(
                "http://{}{}",
                listener.local_addr().unwrap(),
                endpoint.path()
            );
            let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            let decision = ask(
                DeciderClient {
                    backend: provider.backend(),
                    http: &client,
                    endpoint: &local,
                    key: credential,
                    policy: &policy,
                    input_price_per_million: None,
                },
                &config,
                &request,
                Duration::from_secs(3),
            )
            .await
            .unwrap();
            server.abort();

            let calls = state.lock().unwrap();
            assert_eq!(calls.len(), 1);
            let (seen_path, authenticated, body) = &calls[0];
            assert_eq!(seen_path, path);
            assert!(
                *authenticated,
                "expected the selected provider authorization"
            );
            assert_eq!(body["model"], model);
            assert!(decision.model == model, "expected a safe model identifier");
            assert!(!format!("{decision:?}").contains(credential));
            if clairic {
                assert!(body["state"].as_str().unwrap().contains(request.task));
                assert_eq!(body["fields"]["complexity"]["type"], "estimate");
                assert_eq!(body["fields"]["complexity"]["min"], 0);
                assert_eq!(body["fields"]["complexity"]["max"], 100);
                assert_eq!(body["fields"]["complexity"]["step"], 1);
                assert!(body.get("questions").is_none());
                assert_eq!(decision.validated.complexity, 73.0);
                assert_eq!(decision.validated.confidence, None);
                assert!(decision.validated.probabilities.is_empty());
                assert!(decision.validated.task_family.is_none());
            } else {
                assert_eq!(body["state"]["task_content"], request.task);
                assert_eq!(body["questions"]["complexity"]["type"], "score");
                assert_eq!(body["questions"]["task_family"]["type"], "choice");
                assert_eq!(decision.validated.confidence, Some(0.95));
            }
        }
    }

    #[tokio::test]
    async fn provider_failures_never_echo_the_body_or_switch_credentials() {
        use axum::http::StatusCode;
        use std::sync::atomic::{AtomicUsize, Ordering};

        const KEY: &str = "fixture-key-in-provider-error";
        for (status, message, attempts, unreachable) in [
            (StatusCode::UNAUTHORIZED, "HTTP 401", 1, true),
            (StatusCode::BAD_REQUEST, "HTTP 400", 1, true),
            (StatusCode::INTERNAL_SERVER_ERROR, "HTTP 500", 2, true),
            (StatusCode::OK, "invalid response", 1, false),
        ] {
            let calls = Arc::new(AtomicUsize::new(0));
            let received = calls.clone();
            let app = Router::new().route(
                "/v1/systemone",
                post(move || {
                    let received = received.clone();
                    async move {
                        received.fetch_add(1, Ordering::Relaxed);
                        (status, KEY)
                    }
                }),
            );
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let local = format!("http://{}/v1/systemone", listener.local_addr().unwrap());
            let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            let config = SystemOne {
                provider: SystemOneProvider::TypeSafe,
                model: "jev-latest".into(),
                account_id: None,
                key_file: None,
            };
            let error = ask(
                DeciderClient {
                    backend: config.provider.backend(),
                    http: &reqwest::Client::new(),
                    endpoint: &local,
                    key: KEY,
                    policy: &Policy::default(),
                    input_price_per_million: None,
                },
                &config,
                &DeciderRequest {
                    task: "test",
                    routing_instruction: "rubric",
                    agent: "worker",
                    ask_task_family: false,
                },
                Duration::from_secs(3),
            )
            .await
            .unwrap_err();
            server.abort();
            assert_eq!(error.unreachable, unreachable);
            assert!(error.reason.contains(message));
            assert!(!format!("{error:?}").contains(KEY));
            assert_eq!(calls.load(Ordering::Relaxed), attempts);
        }
        assert!(
            validate_clairic(&json!({"answers": {"complexity": {
                "type": "estimate", "median": 101
            }}}))
            .is_err()
        );
    }
}
