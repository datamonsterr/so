#![cfg(target_os = "linux")]
#![allow(clippy::unwrap_used)]

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::{Command, Output};
use std::time::Duration;

use serde_json::Value;
use so_core::AccountFile;
use so_testkit::{MeshHarness, MeshMachine, mesh_bin, poll_until};

fn run(machine: &MeshMachine, program: &Path, args: &[&str]) -> Output {
    let env = machine.command();
    let home = env.get_current_dir().unwrap();
    Command::new("timeout")
        .args(["--", "30"])
        .arg(program)
        .args(args)
        .env_clear()
        .envs(env.get_envs().filter_map(|(k, v)| v.map(|v| (k, v))))
        .env(
            "PATH",
            format!("{}/.local/bin:/usr/bin:/bin", home.display()),
        )
        .current_dir(home)
        .output()
        .unwrap()
}

fn cli(machine: &MeshMachine, args: &[&str]) -> Value {
    let command = machine.command();
    let output = run(machine, Path::new(command.get_program()), args);
    assert!(
        output.status.success(),
        "{args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}

fn join(a: &MeshMachine, b: &MeshMachine) {
    let offer = cli(a, &["invite", "--json"]);
    cli(
        b,
        &[
            "join",
            offer["link"].as_str().unwrap(),
            "--name",
            "b",
            "--json",
        ],
    );
}

async fn wait_for<T>(label: &str, check: impl Fn() -> Option<T>) -> T {
    tokio::time::timeout(
        Duration::from_secs(2),
        poll_until(
            Duration::from_millis(20),
            || async { check() },
            || label.to_owned(),
        ),
    )
    .await
    .unwrap_or_else(|_| panic!("{label} did not replicate within 2 s"))
}

fn account(machine: &MeshMachine, name: &str) -> Option<AccountFile> {
    AccountFile::load(&machine.paths().account_file(name)).ok()
}

fn listed(machine: &MeshMachine, name: &str) -> Value {
    let rows = cli(machine, &["account", "list", "--json"]);
    rows.as_array()
        .unwrap()
        .iter()
        .find(|row| row["name"] == name)
        .cloned()
        .unwrap_or(Value::Null)
}

fn scan_for_credentials(dir: &Path, secret: &[u8]) {
    for entry in fs::read_dir(dir).unwrap() {
        let entry = entry.unwrap();
        let kind = entry.file_type().unwrap();
        if kind.is_dir() {
            scan_for_credentials(&entry.path(), secret);
        } else if kind.is_file() {
            let bytes = match fs::read(entry.path()) {
                Ok(bytes) => bytes,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => panic!("{}: {error}", entry.path().display()),
            };
            assert!(
                !bytes.windows(secret.len()).any(|part| part == secret),
                "credential bytes in {}",
                entry.path().display()
            );
        }
    }
}

#[tokio::test]
async fn mesh_accounts_replicate_local_mutations_with_wrappers_and_no_credentials() {
    let mut harness = MeshHarness::new(&mesh_bin(), &["a", "b"]).unwrap();
    let capture = machine_root(&harness.machines[0]).join("peer-account-history.jsonl");
    fs::write(&capture, "").unwrap();
    for machine in &mut harness.machines {
        machine.start().unwrap();
    }
    let [a, b] = harness.machines.as_slice() else {
        unreachable!()
    };
    join(a, b);

    let name = "codex-acc3";
    let legacy = machine_root(a).join("home/import-source");
    fs::create_dir(&legacy).unwrap();
    let secret = b"mesh-credential-fixture-723cdafd-7bcf-41a1-8d82-8c34bf1e81c3";
    fs::write(legacy.join("auth.json"), secret).unwrap();
    cli(a, &["account", "add", "codex", "--name", name, "--json"]);
    let replicated = wait_for("account definition", || account(b, name)).await;
    assert_eq!(listed(b, name)["holder"], "a");
    let b_command = b.command();
    let b_home = b_command.get_current_dir().unwrap();
    let credential_home = match replicated.home.strip_prefix("~/") {
        Some(relative) => b_home.join(relative),
        None => replicated.home.into(),
    };
    assert_eq!(fs::read_dir(&credential_home).unwrap().count(), 0);
    assert_eq!(
        fs::metadata(&credential_home).unwrap().permissions().mode() & 0o777,
        0o700
    );
    assert_eq!(
        fs::metadata(b.paths().account_file(name))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
    scan_for_credentials(&machine_root(b), secret);
    let sent = fs::read_to_string(&capture).unwrap();
    assert!(sent.contains(name));
    assert!(
        !sent
            .as_bytes()
            .windows(secret.len())
            .any(|bytes| bytes == secret)
    );

    // The generated wrapper invokes `so` through PATH.
    let bin = b_home.join(".local/bin");
    std::os::unix::fs::symlink(b_command.get_program(), bin.join("so")).unwrap();
    let wrapper = run(b, Path::new(name), &[]);
    assert_eq!(wrapper.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&wrapper.stderr);
    assert!(
        stderr.contains("account codex-acc3 is held by a; run: so account move codex-acc3 b"),
        "{stderr}"
    );

    cli(b, &["account", "disable", name, "--json"]);
    wait_for("disable", || account(a, name).filter(|row| !row.enabled)).await;
    cli(a, &["account", "enable", name, "--json"]);
    wait_for("enable", || account(b, name).filter(|row| row.enabled)).await;
    cli(a, &["account", "flag", name, "--hours", "1", "--json"]);
    wait_for("flag", || {
        listed(b, name)["headroom"]["default"]
            .as_str()
            .filter(|s| s.starts_with("cooldown until "))
            .map(str::to_owned)
    })
    .await;
    scan_for_credentials(&machine_root(b), secret);
    let capture_before_import = fs::read_to_string(&capture).unwrap();
    assert!(capture_before_import.contains("\"flag\""));
    assert!(
        !capture_before_import
            .as_bytes()
            .windows(secret.len())
            .any(|bytes| bytes == secret)
    );

    cli(b, &["account", "flag", name, "--clear", "--json"]);
    wait_for("clear", || {
        (listed(a, name)["headroom"]["default"] == "unknown").then_some(())
    })
    .await;

    cli(
        a,
        &[
            "account",
            "import",
            "codex-imported",
            "--harness",
            "codex",
            "--home",
            legacy.to_str().unwrap(),
            "--json",
        ],
    );
    wait_for("import", || account(b, "codex-imported")).await;
    let imported = listed(b, "codex-imported");
    assert_eq!(imported["holder"], "a");
    assert_eq!(imported["signed_in"], "yes");
    scan_for_credentials(&machine_root(b), secret);
    let sent = fs::read_to_string(&capture).unwrap();
    assert!(sent.contains("codex-imported"));
    assert!(
        !sent
            .as_bytes()
            .windows(secret.len())
            .any(|bytes| bytes == secret)
    );

    cli(b, &["account", "remove", name, "--yes", "--json"]);
    wait_for("remove", || {
        (!a.paths().account_file(name).exists()
            && !machine_root(a).join("home/.local/bin").join(name).exists())
        .then_some(())
    })
    .await;
    assert!(!bin.join(name).exists());
}

#[tokio::test]
async fn mesh_accounts_adopt_preexisting_accounts_on_both_machines() {
    let mut harness = MeshHarness::new(&mesh_bin(), &["a", "b"]).unwrap();
    for (machine, name) in harness
        .machines
        .iter()
        .zip(["codex-before-a", "codex-before-b"])
    {
        cli(
            machine,
            &["account", "add", "codex", "--name", name, "--json"],
        );
    }
    for machine in &mut harness.machines {
        machine.start().unwrap();
    }
    let [a, b] = harness.machines.as_slice() else {
        unreachable!()
    };
    join(a, b);

    for (name, holder) in [("codex-before-a", "a"), ("codex-before-b", "b")] {
        for machine in [a, b] {
            wait_for(name, || {
                let row = listed(machine, name);
                (row["holder"] == holder && row["holder_epoch"] == 1).then_some(())
            })
            .await;
        }
    }
}

#[tokio::test]
async fn mesh_accounts_replicate_http_edits_through_the_same_log() {
    let mut harness = MeshHarness::new(&mesh_bin(), &["a", "b"]).unwrap();
    for machine in &mut harness.machines {
        machine.start().unwrap();
    }
    let [a, b] = harness.machines.as_slice() else {
        unreachable!()
    };
    join(a, b);
    let ui = cli(b, &["ui", "--no-open", "--port", "0", "--json"]);
    let base = reqwest::Url::parse(ui["url"].as_str().unwrap()).unwrap();
    let token = fs::read_to_string(b.paths().config_dir.join("ui-token")).unwrap();
    let http = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let endpoint = base.join("/api/v1/accounts").unwrap();
    let added = http
        .post(endpoint)
        .bearer_auth(token.trim())
        .json(&serde_json::json!({"name": "codex-http", "harness": "codex"}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    assert_eq!(added.status(), reqwest::StatusCode::CREATED);
    assert_eq!(added.json::<Value>().await.unwrap()["holder"], "b");
    wait_for("HTTP add", || account(a, "codex-http")).await;
    http.patch(base.join("/api/v1/accounts/codex-http").unwrap())
        .bearer_auth(token.trim())
        .json(&serde_json::json!({"cap": 4, "enabled": false}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    wait_for("HTTP patch", || {
        account(a, "codex-http").filter(|row| row.cap == 4 && !row.enabled)
    })
    .await;
}

fn machine_root(machine: &MeshMachine) -> std::path::PathBuf {
    machine
        .command()
        .get_current_dir()
        .unwrap()
        .parent()
        .unwrap()
        .to_owned()
}

fn ui_session(machine: &MeshMachine) -> (reqwest::Url, String) {
    let ui = cli(machine, &["ui", "--no-open", "--port", "0", "--json"]);
    let base = reqwest::Url::parse(ui["url"].as_str().unwrap()).unwrap();
    let token = fs::read_to_string(machine.paths().config_dir.join("ui-token")).unwrap();
    (base, token)
}

#[tokio::test]
async fn mesh_accounts_concurrent_cap_and_pool_flag_edits_converge() {
    let mut harness = MeshHarness::new(&mesh_bin(), &["a", "b"]).unwrap();
    for machine in &mut harness.machines {
        machine.start().unwrap();
    }
    let [a, b] = harness.machines.as_slice() else {
        unreachable!()
    };
    join(a, b);
    let name = "codex-concurrent";
    cli(a, &["account", "add", "codex", "--name", name, "--json"]);
    wait_for(name, || account(b, name)).await;

    let (base_a, token_a) = ui_session(a);
    let (base_b, token_b) = ui_session(b);
    let http = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let edit = |base: reqwest::Url, token: String, cap: u32| {
        http.patch(base.join("/api/v1/accounts/codex-concurrent").unwrap())
            .bearer_auth(token.trim())
            .json(&serde_json::json!({"cap": cap}))
            .send()
    };
    let (aa, bb) = tokio::join!(edit(base_a, token_a, 3), edit(base_b, token_b, 4));
    aa.unwrap().error_for_status().unwrap();
    bb.unwrap().error_for_status().unwrap();
    wait_for("concurrent cap", || {
        let a = listed(a, name)["cap"].clone();
        let b = listed(b, name)["cap"].clone();
        (a == b && (a == 3 || a == 4)).then_some(())
    })
    .await;

    std::thread::scope(|scope| {
        let a = scope.spawn(|| {
            cli(
                a,
                &[
                    "account",
                    "flag",
                    name,
                    "--pool",
                    "default",
                    "--until",
                    "2090-01-01T00:00:00Z",
                    "--json",
                ],
            )
        });
        let b = scope.spawn(|| {
            cli(
                b,
                &[
                    "account",
                    "flag",
                    name,
                    "--pool",
                    "default",
                    "--until",
                    "2091-01-01T00:00:00Z",
                    "--json",
                ],
            )
        });
        a.join().unwrap();
        b.join().unwrap();
    });
    wait_for("concurrent pool flag", || {
        let a = listed(a, name)["headroom"]["default"].clone();
        let b = listed(b, name)["headroom"]["default"].clone();
        (a == b
            && a.as_str()
                .is_some_and(|value| value.starts_with("cooldown until 209")))
        .then_some(())
    })
    .await;
}

#[tokio::test]
async fn mesh_accounts_large_batch_replicates_and_budget_preserves_committed_accounts() {
    let mut harness = MeshHarness::new(&mesh_bin(), &["a", "b"]).unwrap();
    for machine in &mut harness.machines {
        machine.start().unwrap();
    }
    let [a, b] = harness.machines.as_slice() else {
        unreachable!()
    };
    join(a, b);
    cli(a, &["account", "add", "codex", "--count", "40", "--json"]);
    wait_for("40 account definitions", || {
        (AccountFile::list(&b.paths()).ok()?.len() == 40).then_some(())
    })
    .await;

    let command = a.command();
    let out = run(
        a,
        Path::new(command.get_program()),
        &["account", "add", "codex", "--count", "41", "--json"],
    );
    assert_eq!(out.status.code(), Some(1));
    let result: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert!(
        result["error"]
            .as_str()
            .is_some_and(|error| error.contains("account_budget") && error.contains("160")),
        "{result}"
    );
    assert_eq!(AccountFile::list(&a.paths()).unwrap().len(), 80);
    wait_for("partial batch definitions", || {
        (AccountFile::list(&b.paths()).ok()?.len() == 80).then_some(())
    })
    .await;
}

#[tokio::test]
async fn mesh_accounts_same_name_adopts_one_definition_and_stashes_local_conflict() {
    use so_core::Harness;

    let mut harness = MeshHarness::new(&mesh_bin(), &["a", "b"]).unwrap();
    let name = "shared-account";
    for (machine, harness, cap) in [
        (&harness.machines[0], Harness::Codex, 7),
        (&harness.machines[1], Harness::Claude, 13),
    ] {
        let home = machine_root(machine).join("home/local-credential");
        fs::create_dir(&home).unwrap();
        fs::write(home.join("credential-test"), format!("local-{harness}")).unwrap();
        let mut account =
            AccountFile::new(name, harness, home.to_str().unwrap(), harness.as_str()).unwrap();
        account.cap = cap;
        account.pools = vec![harness.to_string()];
        account.save(&machine.paths()).unwrap();
    }
    for machine in &mut harness.machines {
        machine.start().unwrap();
    }
    let [a, b] = harness.machines.as_slice() else {
        unreachable!()
    };
    join(a, b);
    wait_for("conflict projection", || {
        let won = account(a, name)?;
        let lost = account(b, name)?;
        (won.holder.as_deref() == Some("a") && lost.holder == won.holder).then_some(())
    })
    .await;
    for machine in [a, b] {
        let account = account(machine, name).unwrap();
        assert_eq!(
            (account.harness, account.cap, account.pools),
            (Harness::Codex, 7, vec!["codex".into()])
        );
    }
    let conflict = b
        .paths()
        .config_dir
        .join("mesh/conflicts/shared-account.toml");
    let original = AccountFile::load(&conflict).unwrap();
    assert_eq!((original.harness, original.cap), (Harness::Claude, 13));
    assert_eq!(
        fs::read_to_string(Path::new(&original.home).join("credential-test")).unwrap(),
        "local-claude"
    );
    assert_eq!(listed(b, name)["mesh_conflict"], conflict.to_str().unwrap());
    let command = b.command();
    let listed = run(b, Path::new(command.get_program()), &["account", "list"]);
    assert!(listed.status.success());
    assert!(String::from_utf8_lossy(&listed.stdout).contains(conflict.to_str().unwrap()));

    assert!(
        fs::read_to_string(b.log_path())
            .unwrap()
            .contains("Mesh account conflict")
    );
}

#[tokio::test]
async fn mesh_accounts_projection_is_idempotent_on_restart() {
    let mut harness = MeshHarness::new(&mesh_bin(), &["a", "b"]).unwrap();
    let [a, b] = harness.machines.as_mut_slice() else {
        unreachable!()
    };
    a.start().unwrap();
    b.start().unwrap();
    join(a, b);
    let name = "codex-idempotent";
    cli(a, &["account", "add", "codex", "--name", name, "--json"]);
    wait_for(name, || account(b, name)).await;
    let file = b.paths().account_file(name);
    let wrapper = machine_root(b).join("home/.local/bin").join(name);
    let original = [
        fs::metadata(&file).unwrap().modified().unwrap(),
        fs::metadata(&wrapper).unwrap().modified().unwrap(),
    ];
    b.start().unwrap();
    cli(b, &["machines", "--json"]);
    assert_eq!(
        original,
        [
            fs::metadata(file).unwrap().modified().unwrap(),
            fs::metadata(wrapper).unwrap().modified().unwrap()
        ]
    );
}

#[tokio::test]
async fn mesh_accounts_skip_incompatible_local_accounts_on_join_and_restart() {
    let mut harness = MeshHarness::new(&mesh_bin(), &["a", "b"]).unwrap();
    let [a, b] = harness.machines.as_mut_slice() else {
        unreachable!()
    };
    for (name, pool) in [("codex-local", "my pool"), ("codex-shared", "default")] {
        let mut account = AccountFile::new(
            name,
            so_core::Harness::Codex,
            &format!("~/.{name}"),
            "codex",
        )
        .unwrap();
        account.pools = vec![pool.into()];
        account.save(&b.paths()).unwrap();
    }
    let local_path = b.paths().account_file("codex-local");
    let original = fs::read(&local_path).unwrap();
    a.start().unwrap();
    b.start().unwrap();
    let offer = cli(a, &["invite", "--json"]);
    let result = cli(
        b,
        &[
            "join",
            offer["link"].as_str().unwrap(),
            "--name",
            "b",
            "--json",
        ],
    );
    let reason = result["skipped_accounts"]["codex-local"].as_str().unwrap();
    assert!(reason.contains("pools"), "{reason}");
    wait_for("compatible definition", || account(a, "codex-shared")).await;
    assert!(account(a, "codex-local").is_none());
    assert_eq!(listed(b, "codex-local")["mesh_not_shared"], reason);
    assert_eq!(listed(b, "codex-local")["holder"], Value::Null);
    assert_eq!(fs::read(&local_path).unwrap(), original);

    b.start().unwrap();
    let machines = cli(b, &["machines", "--json"]);
    assert!(
        machines
            .as_array()
            .unwrap()
            .iter()
            .any(|row| row["name"] == "a")
    );
    assert_eq!(listed(b, "codex-local")["mesh_not_shared"], reason);
    assert_eq!(fs::read(local_path).unwrap(), original);
}

#[tokio::test]
async fn mesh_accounts_skipped_local_account_is_not_overwritten_by_a_same_name_definition() {
    let mut harness = MeshHarness::new(&mesh_bin(), &["a", "b"]).unwrap();
    let name = "shared-name";
    let [a, b] = harness.machines.as_mut_slice() else {
        unreachable!()
    };
    let home = machine_root(b).join("home/skipped-credential");
    fs::create_dir(&home).unwrap();
    fs::write(home.join("credential-test"), "keep-me").unwrap();
    for (machine, home, pool, cap) in [
        (&*a, "~/.shared-name", "default", 7),
        (&*b, home.to_str().unwrap(), "my pool", 13),
    ] {
        let mut account = AccountFile::new(name, so_core::Harness::Codex, home, "codex").unwrap();
        account.pools = vec![pool.into()];
        account.cap = cap;
        account.save(&machine.paths()).unwrap();
    }
    let local_path = b.paths().account_file(name);
    let original = fs::read(&local_path).unwrap();
    a.start().unwrap();
    b.start().unwrap();
    join(a, b);
    // The log is synced whole, so this later definition arriving proves the earlier one did.
    cli(
        a,
        &["account", "add", "codex", "--name", "after-join", "--json"],
    );
    wait_for("later definition", || account(b, "after-join")).await;

    assert_eq!(fs::read(&local_path).unwrap(), original);
    assert_eq!(
        fs::read_to_string(home.join("credential-test")).unwrap(),
        "keep-me"
    );
    let row = listed(b, name);
    assert!(row["mesh_not_shared"].as_str().is_some(), "{row}");
    assert_eq!(row["holder"], Value::Null);
    assert_eq!(account(b, name).unwrap().cap, 13);
}

#[tokio::test]
async fn mesh_accounts_fixing_a_skipped_account_shares_it_without_restart() {
    let mut harness = MeshHarness::new(&mesh_bin(), &["a", "b"]).unwrap();
    let [a, b] = harness.machines.as_mut_slice() else {
        unreachable!()
    };
    let mut local =
        AccountFile::new("fixable", so_core::Harness::Codex, "~/.fixable", "codex").unwrap();
    local.pools = vec!["my pool".into()];
    local.save(&b.paths()).unwrap();
    a.start().unwrap();
    b.start().unwrap();
    join(a, b);
    assert!(listed(b, "fixable")["mesh_not_shared"].as_str().is_some());
    let (base, token) = ui_session(b);
    reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap()
        .patch(base.join("/api/v1/accounts/fixable").unwrap())
        .bearer_auth(token.trim())
        .json(&serde_json::json!({"pools": ["default"]}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    wait_for("fixed account", || account(a, "fixable")).await;
    assert!(
        listed(b, "fixable")
            .get("mesh_not_shared")
            .is_none_or(Value::is_null)
    );
}

#[tokio::test]
async fn mesh_accounts_wire_pool_validation_does_not_restrict_standalone_patches() {
    let mut harness = MeshHarness::new(&mesh_bin(), &["a", "b"]).unwrap();
    for machine in &mut harness.machines {
        machine.start().unwrap();
    }
    let [a, b] = harness.machines.as_slice() else {
        unreachable!()
    };
    let name = "codex-pools";
    cli(a, &["account", "add", "codex", "--name", name, "--json"]);
    let (base, token) = ui_session(a);
    let http = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let endpoint = base.join("/api/v1/accounts/codex-pools").unwrap();
    let patch = |value| {
        http.patch(endpoint.clone())
            .bearer_auth(token.trim())
            .json(&serde_json::json!({"pools": [value]}))
            .send()
    };

    patch("my pool").await.unwrap().error_for_status().unwrap();
    assert_eq!(account(a, name).unwrap().pools, ["my pool"]);
    patch("default").await.unwrap().error_for_status().unwrap();
    join(a, b);
    wait_for("joined account", || account(b, name)).await;
    let response = patch("my pool").await.unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::UNPROCESSABLE_ENTITY);
    assert!(
        response.json::<Value>().await.unwrap()["error"]["message"]
            .as_str()
            .is_some_and(|message| message.contains("pools"))
    );
    assert_eq!(account(a, name).unwrap().pools, ["default"]);
    assert_eq!(account(b, name).unwrap().pools, ["default"]);
}
