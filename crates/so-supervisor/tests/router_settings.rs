#![cfg(unix)]
#![allow(clippy::unwrap_used)]

mod common;

use common::{Env, rpc_code};
use serde_json::{Value, json};
use so_core::proto::{
    INVALID_PARAMS, INVALID_REQUEST, PutLevelsParams, SpawnParams, SystemOnePatch,
};
use so_supervisor::{
    ClientError, Supervisor, SupervisorClient, SupervisorHandle, SupervisorOptions,
};

async fn operator(env: &Env, supervisor: &SupervisorHandle) -> SupervisorClient {
    let client = SupervisorClient::connect(supervisor.socket_path())
        .await
        .unwrap();
    client
        .hello_operator_with_paths(&env.paths, "sorcar", ".")
        .await
        .unwrap();
    client
}

async fn start_from_disk(env: &Env) -> SupervisorHandle {
    let loaded = so_core::Config::load(&env.paths).unwrap();
    Supervisor::start(
        SupervisorOptions::new(env.paths.clone(), loaded, env.sock.clone())
            .with_setup(so_supervisor::default_handlers),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn operator_replaces_levels_atomically_and_preserves_validation_errors() {
    let env = Env::new();
    let config = env.paths.config_toml();
    std::fs::create_dir_all(&env.paths.config_dir).unwrap();
    std::fs::write(
        &config,
        "# keep this comment\n[router]\ninstruction = 'before'\n",
    )
    .unwrap();
    let supervisor = env.start().await;
    let client = operator(&env, &supervisor).await;
    let initial = client.levels_get().await.unwrap();
    assert_eq!(initial.routing_instruction, "before");

    let before = std::fs::read(&config).unwrap();
    let invalid = client
        .call::<_, Value>(
            "levels_put",
            json!({"levels": [], "routing_instruction": "bad"}),
        )
        .await
        .unwrap_err();
    let ClientError::Rpc(error) = invalid else {
        panic!("{invalid:?}")
    };
    assert_eq!(error.code, INVALID_PARAMS);
    assert_eq!(error.message, "needs at least one level");

    let bad_ranges = json!({
        "levels": [
            {"name": "a", "min": 0, "max": 50, "models": ["codex/gpt-6.1-sol"]},
            {"name": "b", "min": 50, "max": 100, "models": ["codex/gpt-6.1-sol"]},
        ],
        "routing_instruction": "bad"
    });
    let bad_refs = json!({
        "levels": [{"name": "all", "min": 0, "max": 100, "models": ["invalid/model"]}],
        "routing_instruction": "bad"
    });
    for body in [bad_ranges, bad_refs] {
        let error = client
            .call::<_, Value>("levels_put", body)
            .await
            .unwrap_err();
        assert_eq!(rpc_code(error), INVALID_PARAMS);
        assert_eq!(std::fs::read(&config).unwrap(), before);
    }

    let body = json!({
        "levels": [{"name": "all", "min": 0, "max": 100, "models": ["codex/gpt-6.1-sol"]}],
        "routing_instruction": "use the new rubric"
    });
    let put = client
        .levels_put(serde_json::from_value::<PutLevelsParams>(body.clone()).unwrap())
        .await
        .unwrap();
    let put = serde_json::to_value(put).unwrap();
    assert_eq!(put["levels"][0]["models"], body["levels"][0]["models"]);
    assert_eq!(put["levels"][0]["min"], 0);
    assert_eq!(put["levels"][0]["max"], 100);
    assert_eq!(put["routing_instruction"], body["routing_instruction"]);
    assert!(
        std::fs::read_to_string(&config)
            .unwrap()
            .starts_with("# keep this comment")
    );
    assert_eq!(
        client
            .call::<_, Value>("levels_get", json!({}))
            .await
            .unwrap(),
        put
    );
    supervisor.shutdown().await;
}

#[tokio::test]
async fn router_settings_rpcs_require_an_operator_connection() {
    let env = Env::new();
    let supervisor = env.start().await;
    for client in [
        env.inspect_client(&supervisor).await,
        env.client(&supervisor).await,
    ] {
        for method in [
            "levels_get",
            "levels_put",
            "system_one_get",
            "system_one_set",
            "system_one_openrouter_models",
        ] {
            assert_eq!(
                rpc_code(
                    client
                        .call::<_, Value>(method, json!({}))
                        .await
                        .unwrap_err()
                ),
                INVALID_REQUEST
            );
        }
    }
    supervisor.shutdown().await;
}

#[tokio::test]
async fn system_one_switches_providers_without_reusing_or_disclosing_keys() {
    use std::os::unix::fs::PermissionsExt;

    const SECRET: &str = "fixture-secret-OpenRouter-1234";
    let mut env = Env::new();
    env.config.router.decider = so_core::config::Decider::Jev;
    env.config.save(&env.paths).unwrap();
    let supervisor = env.start().await;
    let client = operator(&env, &supervisor).await;
    let original: Value = client.call("system_one_get", json!({})).await.unwrap();
    assert_eq!(original["provider"], "openrouter");
    assert_eq!(original["model"], "typesafe/jev-1.14");

    let patch: SystemOnePatch = serde_json::from_value(
        json!({"provider": "openrouter", "model": "liquid/d1.2", "api_key": SECRET}),
    )
    .unwrap();
    let request = so_core::proto::Request::new(1, "system_one_set", &patch).unwrap();
    assert!(!format!("{patch:?} {request:?}").contains(SECRET));
    let set = serde_json::to_value(client.system_one_set(patch).await.unwrap()).unwrap();
    assert_eq!(set["provider"], "openrouter");
    assert_eq!(set["model"], "liquid/d1.2");
    assert_eq!(set["key_configured"], true);
    assert!(!set.to_string().contains("1234"));
    assert!(
        !std::fs::read_to_string(env.paths.config_toml())
            .unwrap()
            .contains(SECRET)
    );
    let keys = env.paths.config_dir.join("system-one");
    let file = std::fs::read_dir(&keys)
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    assert_eq!(
        std::fs::metadata(&file).unwrap().permissions().mode() & 0o777,
        0o600
    );
    assert_eq!(
        std::fs::metadata(&keys).unwrap().permissions().mode() & 0o777,
        0o700
    );
    assert!(std::fs::read_to_string(&file).unwrap().trim() == SECRET);
    let config_text = std::fs::read_to_string(env.paths.config_toml()).unwrap();
    std::fs::write(env.paths.config_toml(), "[router\n").unwrap();
    let rejected = client
        .system_one_set(SystemOnePatch {
            api_key: Some("fixture-rejected-rotation".into()),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert!(!format!("{rejected:?}").contains("fixture-rejected-rotation"));
    assert_eq!(std::fs::read_dir(&keys).unwrap().count(), 1);
    assert!(std::fs::read_to_string(&file).unwrap().trim() == SECRET);
    std::fs::write(env.paths.config_toml(), config_text).unwrap();

    client
        .system_one_set(SystemOnePatch {
            api_key: Some("fixture-rotated-key".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(!file.exists(), "the retired credential should be removed");
    assert_eq!(std::fs::read_dir(&keys).unwrap().count(), 1);

    let invalid = client
        .call::<_, Value>(
            "system_one_set",
            json!({"provider": SECRET, "api_key": SECRET}),
        )
        .await
        .unwrap_err();
    assert!(!format!("{invalid:?}").contains(SECRET));
    assert_eq!(rpc_code(invalid), INVALID_PARAMS);

    let invalid = client
        .call::<_, Value>(
            "system_one_set",
            json!({"provider": "cloudflare", "model": "clef", "account_id": "a/b", "api_key": SECRET}),
        )
        .await
        .unwrap_err();
    assert_eq!(rpc_code(invalid), INVALID_PARAMS);

    let direct: Value = client
        .call(
            "system_one_set",
            json!({"provider": "typesafe", "model": "jev-latest"}),
        )
        .await
        .unwrap();
    assert_eq!(direct["provider"], "typesafe");
    let typesafe_env_key_configured = std::env::var("TYPESAFE_API_KEY")
        .ok()
        .map(|key| key.trim().to_owned())
        .is_some_and(|key| {
            !key.is_empty() && key.len() <= 4096 && key.bytes().all(|byte| byte.is_ascii_graphic())
        });
    assert_eq!(direct["key_configured"], typesafe_env_key_configured);
    assert_eq!(std::fs::read_dir(&keys).unwrap().count(), 0);
    let cloudflare: Value = client
        .call("system_one_set", json!({
            "provider": "cloudflare", "model": "clairic", "account_id": "abcdef0123456789abcdef0123456789",
            "api_key": "fixture-cloudflare-token"
        }))
        .await
        .unwrap();
    assert_eq!(cloudflare["provider"], "cloudflare");
    assert_eq!(cloudflare["account_id"], "abcdef0123456789abcdef0123456789");
    assert_eq!(cloudflare["key_configured"], true);
    drop(client);
    supervisor.shutdown().await;
    let restarted = start_from_disk(&env).await;
    let client = operator(&env, &restarted).await;
    assert_eq!(
        client
            .call::<_, Value>("system_one_get", json!({}))
            .await
            .unwrap(),
        cloudflare
    );
    restarted.shutdown().await;
}

#[tokio::test]
async fn legacy_clef_and_direct_jev_are_read_without_rewriting_the_config() {
    use so_core::config::{Decider, SystemOneProvider};

    let mut env = Env::new();
    let cloudflare_file = env.paths.config_dir.join("legacy-cloudflare.env");
    std::fs::create_dir_all(&env.paths.config_dir).unwrap();
    std::fs::write(&cloudflare_file,
        "CLOUDFLARE_API_TOKEN=fixture-legacy-cf\nCLOUDFLARE_ACCOUNT_ID=0123456789abcdef0123456789abcdef\n",
    ).unwrap();
    env.config.router.clef.key_file = cloudflare_file.display().to_string();
    env.config.save(&env.paths).unwrap();
    let before = std::fs::read(env.paths.config_toml()).unwrap();

    let supervisor = env.start().await;
    let client = operator(&env, &supervisor).await;
    let clef = client.system_one_get().await.unwrap();
    assert_eq!(clef.provider, SystemOneProvider::Cloudflare);
    assert_eq!(clef.model, "clef-flash");
    assert!(clef.key_configured);
    assert_eq!(std::fs::read(env.paths.config_toml()).unwrap(), before);
    drop(client);
    supervisor.shutdown().await;

    let typesafe_file = env.paths.config_dir.join("legacy-typesafe.env");
    std::fs::write(&typesafe_file, "SO_FIXTURE_DIRECT_KEY=fixture-legacy-ts\n").unwrap();
    env.config.router.decider = Decider::Jev;
    env.config.router.jev.endpoint = SystemOneProvider::TYPESAFE_ENDPOINT.into();
    env.config.router.jev.key_env = "SO_FIXTURE_DIRECT_KEY".into();
    env.config.router.jev.key_file = Some(typesafe_file.display().to_string());
    env.config.router.jev.model = "jev-latest".into();
    env.config.save(&env.paths).unwrap();
    let before = std::fs::read(env.paths.config_toml()).unwrap();

    let supervisor = start_from_disk(&env).await;
    let client = operator(&env, &supervisor).await;
    let jev = client.system_one_get().await.unwrap();
    assert_eq!(jev.provider, SystemOneProvider::TypeSafe);
    assert_eq!(jev.model, "jev-latest");
    assert!(jev.key_configured);
    assert_eq!(std::fs::read(env.paths.config_toml()).unwrap(), before);
    supervisor.shutdown().await;
}

#[tokio::test]
async fn settings_change_preview_and_spawn_without_restarting_the_supervisor() {
    use so_core::config::{SystemOne, SystemOneProvider};

    let mut env = Env::new();
    env.config.router.system_one = Some(SystemOne {
        provider: SystemOneProvider::TypeSafe,
        model: "jev-previous".into(),
        account_id: None,
        // Explicitly missing so the test never uses ambient credentials or the network.
        key_file: Some(
            env.paths
                .config_dir
                .join("typesafe-missing")
                .display()
                .to_string(),
        ),
    });
    env.config.save(&env.paths).unwrap();
    let harness = env.dir.path().join("codex-route-fixture");
    so_testkit::write_executable(&harness, "#!/bin/sh\nexit 0\n");
    env.account_with_binary("codex-fixture", "codex", 2, &harness);
    let supervisor = env.start().await;
    let client = operator(&env, &supervisor).await;
    client
        .system_one_set(SystemOnePatch {
            model: Some("jev-latest".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    let replacement = json!({
        "levels": [{"name": "custom", "min": 0, "max": 100, "models": ["codex/gpt-6.1-sol", "codex/gpt-6.2-sol"]}],
        "routing_instruction": "configured rubric"
    });
    client
        .call::<_, Value>("levels_put", replacement)
        .await
        .unwrap();
    let preview: Value = client
        .call("route", json!({"prompt": "Implement a test"}))
        .await
        .unwrap();
    assert_eq!(preview["choice_id"], "codex/gpt-6.1-sol");
    assert_eq!(preview["level"], "custom");
    assert_eq!(preview["decider_models"]["primary"], "jev-latest");
    let session = env.client(&supervisor).await;
    let result = common::spawn(
        &session,
        SpawnParams {
            prompt: Some("Implement a test".into()),
            cwd: Some(env.repo.display().to_string()),
            ..Default::default()
        },
    )
    .await;
    let run = common::view(&session, &result.run_id).await;
    let decision = run
        .recent_events
        .iter()
        .find(|event| event.event_type == so_core::EventType::RouteDecision)
        .unwrap();
    assert_eq!(decision.data["level"], "custom");
    assert_eq!(decision.data["decider_models"]["primary"], "jev-latest");
    assert_eq!(decision.data["choice_id"], "codex/gpt-6.1-sol");
    supervisor.shutdown().await;
}
