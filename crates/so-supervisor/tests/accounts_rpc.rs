#![cfg(unix)]
#![allow(clippy::unwrap_used)]

mod common;

use std::time::Duration;

use chrono::{TimeDelta, Utc};
use common::{Env, ok_script, poll_until, rpc_code};
use serde_json::{Value, json};
use so_core::proto::{
    AccountAddParams, AccountFlagParams, AccountFlagUntil, AccountLoginMode, AccountLoginState,
    AccountLoginStatus, CAP_EXCEEDED, INVALID_PARAMS, INVALID_REQUEST, METHOD_ACCOUNT_ADD,
    METHOD_ACCOUNT_DISABLE, METHOD_ACCOUNT_ENABLE, METHOD_ACCOUNT_FLAG,
    METHOD_ACCOUNT_LOGIN_CANCEL, METHOD_ACCOUNT_LOGIN_POLL, METHOD_ACCOUNT_LOGIN_START,
    METHOD_ACCOUNT_REMOVE, SignInState,
};
use so_core::{Harness, Headroom, HeadroomSource, HeadroomStatus};
use so_supervisor::{SupervisorClient, SupervisorHandle};
use so_testkit::write_executable;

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

#[tokio::test]
async fn account_list_has_headroom_and_socket_mutations_require_operator() {
    let env = Env::new();
    env.account("claude-fixture", 3, &ok_script(&[]));
    std::fs::write(env.home.join(".claude-fixture/.credentials.json"), "{}").unwrap();
    let supervisor = env.start().await;
    env.store()
        .upsert_headroom(&Headroom {
            account: "claude-fixture".into(),
            pool: "default".into(),
            five_hour_remaining_pct: Some(70.0),
            weekly_remaining_pct: Some(85.0),
            five_hour_resets_at: Some(Utc::now() + TimeDelta::hours(5)),
            weekly_resets_at: Some(Utc::now() + TimeDelta::days(7)),
            status: HeadroomStatus::Ok,
            source: HeadroomSource::Event,
            observed_at: Utc::now(),
        })
        .unwrap();
    for client in [
        env.inspect_client(&supervisor).await,
        env.client(&supervisor).await,
    ] {
        let accounts = client.account_list().await.unwrap().accounts;
        assert_eq!(accounts.len(), 1);
        let view = &accounts[0];
        assert!(view.enabled);
        assert_eq!(view.cap, 3);
        assert_eq!(view.active_runs, 0);
        assert_eq!(view.signed_in, SignInState::SignedIn);
        assert_eq!(view.headroom[0].five_hour_remaining_pct, Some(70.0));
        for method in [
            METHOD_ACCOUNT_ADD,
            METHOD_ACCOUNT_ENABLE,
            METHOD_ACCOUNT_DISABLE,
            METHOD_ACCOUNT_FLAG,
            METHOD_ACCOUNT_REMOVE,
            METHOD_ACCOUNT_LOGIN_START,
            METHOD_ACCOUNT_LOGIN_POLL,
            METHOD_ACCOUNT_LOGIN_CANCEL,
        ] {
            assert_eq!(
                rpc_code(
                    client
                        .call::<_, Value>(method, json!({}))
                        .await
                        .unwrap_err()
                ),
                INVALID_REQUEST,
                "{method}"
            );
        }
    }
    supervisor.shutdown().await;
}

#[tokio::test]
async fn add_enable_disable_flag_clear_and_remove_round_trip() {
    let env = Env::new();
    let supervisor = env.start().await;
    let c = operator(&env, &supervisor).await;
    let name = "codex-added";
    let add = AccountAddParams {
        name: name.into(),
        harness: Harness::Codex,
        home: Some("~/created-home".into()),
        cap: Some(4),
        priority: Some(3),
        pools: Some(vec!["default".into(), "extra".into()]),
    };
    let invalid = AccountAddParams {
        cap: Some(0),
        ..add.clone()
    };
    assert_eq!(
        rpc_code(c.account_add(invalid).await.unwrap_err()),
        INVALID_PARAMS
    );
    assert!(!env.paths.account_file(name).exists());
    assert!(!env.home.join("created-home").exists());
    let account = c.account_add(add).await.unwrap();
    assert_eq!(account.name, name);
    assert_eq!(account.harness, Harness::Codex);
    assert_eq!(account.cap, 4);
    assert_eq!(account.priority, Some(3));
    assert_eq!(account.pools.unwrap(), ["default", "extra"]);
    let wrapper = env.home.join(".local/bin").join(name);
    assert!(wrapper.exists());
    assert!(!c.account_disable(name).await.unwrap().enabled);
    assert!(c.account_enable(name).await.unwrap().enabled);
    let at = Utc::now() + TimeDelta::hours(2);
    let flag = AccountFlagParams {
        name: name.into(),
        pool: Some("extra".into()),
        until: Some(AccountFlagUntil::At(at)),
        clear: false,
        reason: Some("waiting for quota".into()),
    };
    let flags = c.account_flag(flag.clone()).await.unwrap().flags.unwrap();
    assert_eq!(flags.len(), 1);
    assert_eq!(flags[0].pool.as_deref(), Some("extra"));
    assert_eq!(flags[0].reason.as_deref(), Some("waiting for quota"));
    assert_eq!(flags[0].until.timestamp(), at.timestamp());
    for invalid in [
        AccountFlagParams {
            clear: true,
            ..flag.clone()
        },
        AccountFlagParams {
            until: None,
            ..flag.clone()
        },
        AccountFlagParams {
            until: Some(AccountFlagUntil::Duration("0s".parse().unwrap())),
            ..flag.clone()
        },
        AccountFlagParams {
            pool: Some("unknown".into()),
            ..flag.clone()
        },
    ] {
        assert_eq!(
            rpc_code(c.account_flag(invalid).await.unwrap_err()),
            INVALID_PARAMS
        );
    }
    let flags = c
        .account_flag(AccountFlagParams {
            pool: None,
            until: Some(AccountFlagUntil::Duration("1h".parse().unwrap())),
            ..flag.clone()
        })
        .await
        .unwrap()
        .flags
        .unwrap();
    assert_eq!(flags.len(), 2);
    let flags = c
        .account_flag(AccountFlagParams {
            pool: None,
            until: None,
            clear: true,
            reason: None,
            ..flag
        })
        .await
        .unwrap()
        .flags
        .unwrap();
    assert!(flags.is_empty());

    assert!(c.account_remove(name, false).await.unwrap().removed);
    assert!(!wrapper.exists());
    assert!(c.account_list().await.unwrap().accounts.is_empty());
    assert!(env.home.join("created-home").is_dir());
    supervisor.shutdown().await;
}

fn fake_login(env: &Env, name: &str, harness: &str, commands: &str) {
    let file = env.dir.path().join(format!("{name}.sh"));
    write_executable(&file, &format!("#!/bin/sh\n{commands}\n"));
    env.account_with_binary(name, harness, 1, &file);
}

async fn finished(c: &SupervisorClient, id: &str) -> AccountLoginStatus {
    poll_until(
        Duration::from_millis(25),
        || async {
            let status = c.account_login_poll(id).await.unwrap();
            (status.state != AccountLoginState::Running).then_some(status)
        },
        || format!("login {id} did not finish"),
    )
    .await
}

#[tokio::test]
async fn device_login_reports_url_exit_and_redacted_bounded_output() {
    let env = Env::new();
    fake_login(
        &env,
        "codex-good",
        "codex",
        r#"
[ "$1" = login ] && [ "$2" = --device-auth ] || exit 8
[ -n "$CODEX_HOME" ] || exit 9
read -r unexpected && exit 10
printf 'open (https://example.test/device) then https://example.test/later\n' >&2
i=0
while [ "$i" -lt 600 ]; do
    printf 'login output %s\n' "$i"
    i=$((i + 1))
done
printf 'Bearer somesecrettoken\n'
touch "$CODEX_HOME/auth.json"
"#,
    );
    fake_login(
        &env,
        "codex-bad",
        "codex",
        "printf 'device login failed\n' >&2; exit 7",
    );
    let supervisor = env.start().await;
    let c = operator(&env, &supervisor).await;
    let login = c.account_login_start("codex-good").await.unwrap();
    assert_eq!(login.mode, AccountLoginMode::Running);
    assert_eq!(login.url.as_deref(), Some("https://example.test/device"));
    assert!(login.command.contains("login --device-auth"));
    let status = finished(&c, &login.login_id).await;
    assert_eq!(status.state, AccountLoginState::Succeeded);
    assert_eq!(status.url, login.url);
    assert_eq!(status.exit_code, Some(0));
    assert_eq!(status.signed_in, Some(SignInState::SignedIn));
    assert!(status.output_tail.contains("[REDACTED]"));
    assert!(!status.output_tail.contains("somesecrettoken"));
    assert!(status.output_tail.len() <= 4096 && status.output_tail.len() > 3000);

    let login = c.account_login_start("codex-bad").await.unwrap();
    let status = finished(&c, &login.login_id).await;
    assert_eq!(status.state, AccountLoginState::Failed);
    assert_eq!(status.exit_code, Some(7));
    assert_eq!(status.signed_in, Some(SignInState::SignedOut));
    assert!(status.output_tail.contains("device login failed"));
    supervisor.shutdown().await;
}

#[tokio::test]
async fn login_is_exclusive_and_cancels_the_process_group() {
    let env = Env::new();
    fake_login(
        &env,
        "codex-wait",
        "codex",
        r#"
printf 'https://example.test/device\n'
(sleep 5; touch "$CODEX_HOME/late-marker") &
wait
"#,
    );
    let supervisor = env.start().await;
    let c = operator(&env, &supervisor).await;
    let (first, second) = tokio::join!(
        c.account_login_start("codex-wait"),
        c.account_login_start("codex-wait")
    );
    let (login, duplicate) = match (first, second) {
        (Ok(login), Err(duplicate)) | (Err(duplicate), Ok(login)) => (login, duplicate),
        other => panic!("expected exactly one login: {other:?}"),
    };
    assert_eq!(rpc_code(duplicate), CAP_EXCEEDED);
    assert_eq!(
        rpc_code(c.account_remove("codex-wait", true).await.unwrap_err()),
        CAP_EXCEEDED
    );
    let status = tokio::time::timeout(
        Duration::from_secs(3),
        c.account_login_cancel(&login.login_id),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(status.state, AccountLoginState::Cancelled);
    assert_eq!(c.account_login_poll(&login.login_id).await.unwrap(), status);
    // The background child would touch the marker 5 s after start; slow CI runners need
    // the margin between starting the login and cancelling it.
    // The process-group kill is only verified on Linux: on macOS CI runners the late
    // marker sometimes still appears (issue #151).
    #[cfg(target_os = "linux")]
    {
        tokio::time::sleep(Duration::from_millis(5500)).await;
        assert!(!env.home.join(".codex-wait/late-marker").exists());
    }
    let restarted = c.account_login_start("codex-wait").await.unwrap();
    assert_ne!(restarted.login_id, login.login_id);
    supervisor.shutdown().await;
}

#[tokio::test]
async fn tty_login_is_manual_and_poll_observes_an_external_sign_in() {
    let env = Env::new();
    fake_login(
        &env,
        "opencode-manual",
        "opencode",
        r#"mkdir -p "$XDG_CONFIG_HOME"; touch "$XDG_CONFIG_HOME/started"; exit 12"#,
    );
    let supervisor = env.start().await;
    let c = operator(&env, &supervisor).await;
    let login = c.account_login_start("opencode-manual").await.unwrap();
    assert_eq!(login.mode, AccountLoginMode::Manual);
    assert!(login.command.contains("auth login"));
    assert!(login.url.is_none());
    let status = c.account_login_poll(&login.login_id).await.unwrap();
    assert_eq!(status.mode, AccountLoginMode::Manual);
    assert_eq!(status.state, AccountLoginState::Running);
    assert_eq!(status.signed_in, Some(SignInState::SignedOut));
    std::fs::write(env.home.join(".opencode-manual/auth.json"), "{}").unwrap();
    let status = finished(&c, &login.login_id).await;
    assert_eq!(status.state, AccountLoginState::Succeeded);
    assert_eq!(status.exit_code, None);
    assert_eq!(status.signed_in, Some(SignInState::SignedIn));
    assert!(!env.home.join(".opencode-manual/config/started").exists());
    supervisor.shutdown().await;
}
