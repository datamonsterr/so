//! `account add|import|login|list|remove|enable|disable|flag`.

use std::io::Write;
use std::os::fd::AsFd;
use std::path::Path;
use std::process::{Command, ExitCode, Stdio};

use anyhow::{Context, Result, bail};
use chrono::{DateTime, Duration, Utc};
use dialoguer::{Confirm, Input};
use serde_json::{Value, json};
use so_accounts::tooling::{SystemExec, ToolState, check_account, prepare_account};
use so_accounts::{HostEnv, ImportCandidate, ScanReport, manage, scan_new_report};
use so_core::proto::{
    METHOD_MESH_ACCOUNT, METHOD_MESH_ACCOUNT_MOVE, MeshAccountMove, MeshAccountMoveResult,
    MeshAccountMutation, MeshAccountResult,
};
use so_core::{AccountFile, Config, Harness, Paths};
use so_store::Store;
use so_supervisor::services::accounts::{FlagAction, apply_flag, flag_pools};

use crate::cli::{
    AccountAdd, AccountCmd, AccountFlag, AccountImport, AccountMove, AccountRemove, AccountTools,
};
use crate::ctx::{Ctx, interactive, stdin_is_tty};
use crate::exit::CliError;
use crate::views::{collect_views, views_json, write_views_table};

pub fn run(ctx: &Ctx, cmd: AccountCmd) -> Result<ExitCode> {
    match cmd {
        AccountCmd::Add(a) => add(ctx, a),
        AccountCmd::Import(a) => import(ctx, a),
        AccountCmd::Login { name } => login(ctx, &name),
        AccountCmd::List => {
            print_accounts(ctx)?;
            Ok(ExitCode::SUCCESS)
        }
        AccountCmd::Remove(a) => remove(ctx, a),
        AccountCmd::Enable { name } => set_enabled(ctx, &name, true),
        AccountCmd::Disable { name } => set_enabled(ctx, &name, false),
        AccountCmd::Flag(a) => flag(ctx, a),
        AccountCmd::Tools(a) => tools(ctx, a),
        AccountCmd::Move(a) => move_account(ctx, a),
    }
}

fn parse_harness(s: &str) -> Result<Harness> {
    s.parse::<Harness>()
        .map_err(|_| anyhow::anyhow!("unknown harness `{s}` (codex, agy, opencode or claude)"))
}

fn load_account(paths: &Paths, name: &str) -> Result<AccountFile> {
    let file = paths.account_file(name);
    if !file.exists() {
        return Err(CliError::not_found(format!("account `{name}` not found")).into());
    }
    Ok(AccountFile::load(&file)?)
}

fn mesh_mutation(
    ctx: &Ctx,
    cfg: &Config,
    action: MeshAccountMutation,
) -> Result<Option<MeshAccountResult>> {
    if !cfg.mesh.enabled {
        return Ok(None);
    }
    let result: Option<MeshAccountResult> = super::runs::runtime()?.block_on(async {
        super::mesh::operator(ctx)
            .await?
            .call(METHOD_MESH_ACCOUNT, action)
            .await
            .map_err(super::runs::rpc)
    })?;
    if let Some(result) = &result {
        for warning in &result.warnings {
            eprintln!("warning: {warning}");
        }
    }
    Ok(result)
}

fn mesh_home(home: &str) -> Result<String> {
    if home == "~" || home.starts_with("~/") || Path::new(home).is_absolute() {
        return Ok(home.to_owned());
    }
    Ok(std::path::absolute(home)?.to_string_lossy().into_owned())
}

fn import_account(
    ctx: &Ctx,
    cfg: &Config,
    host: &HostEnv,
    name: &str,
    harness: Harness,
    home: &str,
) -> Result<AccountFile> {
    if let Some(result) = mesh_mutation(
        ctx,
        cfg,
        MeshAccountMutation::Import {
            name: name.to_owned(),
            harness,
            home: if cfg.mesh.enabled {
                mesh_home(home)?
            } else {
                home.to_owned()
            },
        },
    )? {
        return result
            .created
            .into_iter()
            .next()
            .context("no account was imported");
    }
    Ok(manage::import(&ctx.paths, cfg, host, name, harness, home)?)
}

fn add(ctx: &Ctx, a: AccountAdd) -> Result<ExitCode> {
    let harness = parse_harness(&a.harness)?;
    if a.name.is_some() && a.count > 1 {
        return Err(CliError::new(
            crate::exit::USAGE,
            "--name names one account; drop it to create several with --count",
        )
        .into());
    }
    let cfg = ctx.config()?;
    let host = ctx.host()?;
    let (created, error) = if let Some(result) = mesh_mutation(
        ctx,
        &cfg,
        MeshAccountMutation::Add {
            harness,
            name: a.name.clone(),
            count: a.count,
            home: if cfg.mesh.enabled {
                a.home.as_deref().map(mesh_home).transpose()?
            } else {
                a.home.clone()
            },
            cap: None,
            priority: None,
            pools: None,
        },
    )? {
        (result.created, result.error.map(anyhow::Error::msg))
    } else if let Some(name) = &a.name {
        (
            vec![manage::add(
                &ctx.paths,
                &cfg,
                &host,
                harness,
                name,
                a.home.as_deref(),
            )?],
            None,
        )
    } else {
        let batch = manage::add_numbered(&ctx.paths, &cfg, &host, harness, a.count);
        (batch.created, batch.error.map(anyhow::Error::from))
    };
    if created.is_empty() {
        return Err(error.unwrap_or_else(|| anyhow::anyhow!("no account was created")));
    }
    ctx.refresh_skill();
    let logins = created
        .iter()
        .map(|acc| login_json(acc, &host))
        .collect::<Result<Vec<_>>>()?;
    let accounts: Vec<Value> = created
        .iter()
        .zip(&logins)
        .map(|(acc, login)| {
            json!({
                "name": acc.name, "harness": acc.harness.as_str(),
                "home": acc.home, "login": login,
            })
        })
        .collect();
    // The first account's fields stay at the top level for single-account callers.
    let mut out = accounts[0].clone();
    out["ok"] = json!(error.is_none());
    out["accounts"] = json!(accounts);
    if let Some(e) = &error {
        out["error"] = json!(e.to_string());
    }
    let do_login = a.login && interactive();
    ctx.emit(&out, |w| {
        for (acc, login) in created.iter().zip(&logins) {
            writeln!(
                w,
                "added account {} ({}) at {}",
                acc.name, acc.harness, acc.home
            )?;
            if do_login {
                continue;
            }
            // codex and opencode sign in through `account login`; claude and agy
            // sign in inside their wrapper, which `account login` cannot drive
            // without a terminal.
            let via_cli = matches!(acc.harness, Harness::Codex | Harness::Opencode);
            write_login_hint(w, login, via_cli)?;
        }
        Ok(())
    })?;
    let mut failed = false;
    if let Some(e) = error {
        // With --json the object above already carries the error.
        if ctx.json {
            return Ok(ExitCode::FAILURE);
        }
        eprintln!("error: {e}");
        failed = true;
    }
    if do_login {
        // A failed sign-in does not stop the remaining accounts.
        for acc in &created {
            if !run_login(ctx, acc, &host)? {
                eprintln!(
                    "sign-in failed for {}; retry: so account login {}",
                    acc.name, acc.name
                );
                failed = true;
            }
        }
    }
    Ok(if failed {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    })
}

/// The login command for an account as `{ command, cli, note }`; `cli` is the
/// `superorchestrator account login` form.
pub(crate) fn login_json(account: &AccountFile, host: &HostEnv) -> Result<Value> {
    let plan = manage::login_command(account, host, stdin_is_tty())?;
    let env: Vec<String> = plan.env.iter().map(|(k, v)| format!("{k}={v}")).collect();
    let command = if env.is_empty() {
        plan.argv.join(" ")
    } else {
        format!("{} {}", env.join(" "), plan.argv.join(" "))
    };
    Ok(json!({
        "command": command,
        "cli": format!("so account login {}", account.name),
        "note": plan.note,
    }))
}

pub(crate) fn write_login_hint(
    w: &mut dyn Write,
    login: &Value,
    via_cli: bool,
) -> std::io::Result<()> {
    let key = if via_cli { "cli" } else { "command" };
    if let Some(c) = login[key].as_str() {
        writeln!(w, "to sign in, run: {c}")?;
    }
    if let Some(n) = login["note"].as_str() {
        writeln!(w, "note: {n}")?;
    }
    Ok(())
}

fn import(ctx: &Ctx, a: AccountImport) -> Result<ExitCode> {
    let cfg = ctx.config()?;
    let host = ctx.host()?;
    if a.scan {
        return import_scan(ctx, &cfg, &host);
    }
    let (Some(name), Some(harness), Some(home)) = (a.name, a.harness, a.home) else {
        bail!("`account import <name>` needs --harness and --home (or use --scan)");
    };
    let acc = import_account(ctx, &cfg, &host, &name, parse_harness(&harness)?, &home)?;
    ctx.refresh_skill();
    ctx.emit_ok(
        json!({ "name": acc.name, "harness": acc.harness.as_str(), "home": acc.home }),
        &format!(
            "imported account {} ({}) from {}",
            acc.name, acc.harness, acc.home
        ),
    )?;
    Ok(ExitCode::SUCCESS)
}

fn describe(c: &ImportCandidate, host: &HostEnv) -> String {
    format!("{} ({}) at {}", c.name, c.harness, host.tildify(&c.home))
}

/// What `ask_and_import` did.
pub(crate) struct Imported {
    pub names: Vec<String>,
    pub failed: bool,
}

/// Asks about each candidate (`--yes` takes them all) and imports the ones taken. A failed
/// import is reported on stderr and skipped. Shared by `account import --scan` and `setup`.
pub(crate) fn ask_and_import(
    ctx: &Ctx,
    cfg: &Config,
    host: &HostEnv,
    found: &[ImportCandidate],
) -> Result<Imported> {
    let mut out = Imported {
        names: Vec::new(),
        failed: false,
    };
    for c in found {
        let take = ctx.yes
            || Confirm::new()
                .with_prompt(format!("import {}?", describe(c, host)))
                .default(true)
                .interact()?;
        if !take {
            continue;
        }
        let home = host.tildify(&c.home);
        match import_account(ctx, cfg, host, &c.name, c.harness, &home) {
            Ok(acc) => out.names.push(acc.name),
            Err(e) => {
                eprintln!("could not import {}: {e}", c.name);
                out.failed = true;
            }
        }
    }
    if !out.names.is_empty() {
        ctx.refresh_skill();
    }
    Ok(out)
}

pub fn import_scan(ctx: &Ctx, cfg: &Config, host: &HostEnv) -> Result<ExitCode> {
    let ScanReport {
        candidates: found,
        duplicates,
        ..
    } = scan_new_report(&ctx.paths, host)?;
    let candidates = |found: &[ImportCandidate]| -> Vec<Value> {
        found
            .iter()
            .map(|c| json!({ "name": c.name, "harness": c.harness.as_str(), "home": host.tildify(&c.home) }))
            .collect()
    };
    let write_hints = |w: &mut dyn Write| {
        duplicates.iter().try_for_each(|d| {
            writeln!(
                w,
                "  {} ({}) at {} matches Orca at {}. You can update the SO account home to share credentials.",
                d.name,
                d.harness,
                host.tildify(&d.current_home),
                host.tildify(&d.orca_home),
            )
        })
    };
    let duplicate_json: Vec<_> = duplicates
        .iter()
        .map(|d| {
            json!({
                "name": d.name,
                "harness": d.harness.as_str(),
                "current_home": host.tildify(&d.current_home),
                "orca_home": host.tildify(&d.orca_home),
            })
        })
        .collect();
    if found.is_empty() || (!ctx.yes && !interactive()) {
        ctx.emit(
            &json!({
                "ok": true, "imported": [], "candidates": candidates(&found), "duplicates": duplicate_json,
            }),
            |w| {
                if found.is_empty() {
                    writeln!(w, "no new accounts found")?;
                } else {
                    writeln!(
                        w,
                        "found {} importable account(s); pass --yes to import them:",
                        found.len()
                    )?;
                    found
                        .iter()
                        .try_for_each(|c| writeln!(w, "  {}", describe(c, host)))?;
                }
                write_hints(w)
            },
        )?;
        return Ok(ExitCode::SUCCESS);
    }
    let Imported { names, failed } = ask_and_import(ctx, cfg, host, &found)?;
    ctx.emit(
        &json!({ "ok": !failed, "imported": names, "duplicates": duplicate_json }),
        |w| {
            names.iter().try_for_each(|n| writeln!(w, "imported {n}"))?;
            write_hints(w)
        },
    )?;
    Ok(if failed {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    })
}

fn login(ctx: &Ctx, name: &str) -> Result<ExitCode> {
    let account = load_account(&ctx.paths, name)?;
    let host = ctx.host()?;
    let tty = stdin_is_tty();
    manage::login_command(&account, &host, tty)?; // fails early when the harness binary is missing
    let runnable = tty || account.harness == Harness::Codex;
    if !runnable {
        let login = login_json(&account, &host)?;
        ctx.emit(&json!({ "ok": true, "name": name, "login": login }), |w| {
            write_login_hint(w, &login, false)
        })?;
        return Ok(ExitCode::SUCCESS);
    }
    if !run_login(ctx, &account, &host)? {
        return Ok(ExitCode::FAILURE);
    }
    ctx.emit_ok(
        json!({ "name": name }),
        &format!("login finished for {name}"),
    )?;
    Ok(ExitCode::SUCCESS)
}

/// Runs the account's login command on the terminal. `Ok(false)` when it exited non-zero.
pub fn run_login(ctx: &Ctx, account: &AccountFile, host: &HostEnv) -> Result<bool> {
    let account = load_account(&ctx.paths, &account.name)?;
    let plan = manage::login_command(&account, host, stdin_is_tty())?;
    if let Some(note) = &plan.note
        && !ctx.json
    {
        println!("note: {note}");
    }
    let (program, args) = plan.argv.split_first().context("empty login command")?;
    let mut cmd = Command::new(program);
    cmd.args(args).envs(plan.env.iter().map(|(k, v)| (k, v)));
    if ctx.json {
        // Keep stdout for the JSON result; the harness talks on stderr.
        cmd.stdout(Stdio::from(std::io::stderr().as_fd().try_clone_to_owned()?));
    }
    let status = cmd
        .status()
        .with_context(|| format!("could not run `{program}`"))?;
    Ok(status.success())
}

fn remove(ctx: &Ctx, a: AccountRemove) -> Result<ExitCode> {
    let cfg = ctx.config()?;
    let host = ctx.host()?;
    load_account(&ctx.paths, &a.name)?;
    if !ctx.yes {
        if !interactive() {
            bail!(
                "refusing to remove `{}` without confirmation; pass --yes",
                a.name
            );
        }
        let typed: String = Input::new()
            .with_prompt(format!("type the account name `{}` to confirm", a.name))
            .interact_text()?;
        if typed.trim() != a.name {
            bail!("name did not match; nothing removed");
        }
    }
    if mesh_mutation(
        ctx,
        &cfg,
        MeshAccountMutation::Remove {
            name: a.name.clone(),
            purge: a.purge,
        },
    )?
    .is_none()
    {
        manage::remove(&ctx.paths, &cfg, &host, &a.name, a.purge)?;
    }
    ctx.refresh_skill();
    ctx.emit_ok(
        json!({ "name": a.name, "purged": a.purge }),
        &format!("removed account {}", a.name),
    )?;
    Ok(ExitCode::SUCCESS)
}

fn set_enabled(ctx: &Ctx, name: &str, enabled: bool) -> Result<ExitCode> {
    if mesh_mutation(
        ctx,
        &ctx.config()?,
        MeshAccountMutation::Patch {
            name: name.to_owned(),
            enabled: Some(enabled),
            cap: None,
            priority: None,
            pools: None,
        },
    )?
    .is_none()
    {
        manage::set_enabled(&ctx.paths, &ctx.host()?, name, enabled)?;
    }
    ctx.refresh_skill();
    let word = if enabled { "enabled" } else { "disabled" };
    ctx.emit_ok(
        json!({ "name": name, "enabled": enabled }),
        &format!("{word} {name}"),
    )?;
    Ok(ExitCode::SUCCESS)
}

fn flag(ctx: &Ctx, a: AccountFlag) -> Result<ExitCode> {
    let account = load_account(&ctx.paths, &a.name)?;
    let pools = flag_pools(&account, a.pool.as_deref());
    let apply = |until| -> Result<()> {
        if mesh_mutation(
            ctx,
            &ctx.config()?,
            MeshAccountMutation::Flag {
                name: a.name.clone(),
                pool: a.pool.clone(),
                until,
                reason: None,
            },
        )?
        .is_none()
        {
            let store = Store::open(ctx.paths.state_db()).context("could not open state.db")?;
            apply_flag(
                &store,
                &a.name,
                &pools,
                until.map_or(FlagAction::Clear, FlagAction::Until),
                None,
            )?;
        }
        Ok(())
    };
    if a.clear {
        apply(None)?;
        ctx.emit_ok(
            json!({ "name": a.name, "pools": pools, "until": null }),
            &format!("cleared cooldown on {}", a.name),
        )?;
        return Ok(ExitCode::SUCCESS);
    }
    let until: DateTime<Utc> = match (&a.until, a.hours) {
        (Some(s), _) => DateTime::parse_from_rfc3339(s)
            .with_context(|| format!("`{s}` is not an RFC 3339 time"))?
            .with_timezone(&Utc),
        (None, Some(h)) if h.is_finite() && h > 0.0 => Duration::try_seconds((h * 3600.0) as i64)
            .and_then(|duration| Utc::now().checked_add_signed(duration))
            .context("--hours is out of range")?,
        _ => bail!("--hours must be a positive number"),
    };
    apply(Some(until))?;
    ctx.emit_ok(
        json!({ "name": a.name, "pools": pools, "until": until.to_rfc3339() }),
        &format!("{} in cooldown until {}", a.name, until.to_rfc3339()),
    )?;
    Ok(ExitCode::SUCCESS)
}

/// What a person can do about a refused move, appended to its fixed error code.
fn move_hint(message: &str) -> &'static str {
    match message {
        "holder_unreachable" => {
            "; the Machine that holds the account is not reachable. If it is gone for good, \
             run again with --force (its login is discarded and you sign in again)"
        }
        "account_busy" => {
            "; a run, session or sign-in is using the account. Try again when it ends"
        }
        "outcome_unknown" => {
            "; the Holder did not answer in time and the move may still finish. Check `so account list` before trying again"
        }
        "not_signed_in" => {
            "; the account has no login to move. Sign in with `so account login` first"
        }
        "epoch_limit" => "; the account has been moved too often to move again",
        "move_in_progress" => "; another move of this account is under way. Try again shortly",
        _ => "",
    }
}

fn move_account(ctx: &Ctx, a: AccountMove) -> Result<ExitCode> {
    if !ctx.config()?.mesh.enabled {
        bail!("Mesh is not enabled; join or start a Mesh first");
    }
    let result: MeshAccountMoveResult = super::runs::runtime()?
        .block_on(async {
            super::mesh::operator(ctx)
                .await?
                .call(
                    METHOD_MESH_ACCOUNT_MOVE,
                    MeshAccountMove {
                        name: a.name.clone(),
                        machine: a.machine.clone(),
                        force: a.force,
                    },
                )
                .await
                .map_err(super::runs::rpc)
        })
        .map_err(|error| {
            let message = error.to_string();
            anyhow::anyhow!(
                "could not move {}: {message}{}",
                a.name,
                move_hint(&message)
            )
        })?;
    ctx.refresh_skill();
    ctx.emit(&result, |w| {
        if result.forced {
            writeln!(
                w,
                "{} now belongs to {} (epoch {}); its old login is discarded.",
                result.name, result.machine, result.holder_epoch
            )?;
            writeln!(
                w,
                "to sign in, run on {}: so account login {}",
                result.machine, result.name
            )
        } else {
            writeln!(
                w,
                "moved {} to {} (epoch {})",
                result.name, result.machine, result.holder_epoch
            )
        }
    })?;
    Ok(ExitCode::SUCCESS)
}

fn tools(ctx: &Ctx, a: AccountTools) -> Result<ExitCode> {
    let cfg = ctx.config()?;
    let host = ctx.host()?;
    let account = load_account(&ctx.paths, &a.name)?;
    let status = if a.apply {
        prepare_account(&account, &host, &cfg.context_tools, &SystemExec)?
    } else {
        check_account(&account, &host, &cfg.context_tools)
    };
    let ok = matches!(status.tokimi, ToolState::Ok | ToolState::Unmanaged)
        && matches!(status.otherskill, ToolState::Ok | ToolState::Unmanaged);
    ctx.emit(
        &json!({
            "name": account.name,
            "ok": ok,
            "applied": a.apply,
            "tokimi": status.tokimi.to_string(),
            "otherskill": status.otherskill.to_string(),
            "status": status.to_string(),
        }),
        |w| writeln!(w, "{}: {status}", account.name),
    )?;
    if ok {
        Ok(ExitCode::SUCCESS)
    } else {
        Ok(ExitCode::from(crate::exit::FAILURE))
    }
}

pub fn print_accounts(ctx: &Ctx) -> Result<()> {
    let views = collect_views(ctx)?;
    ctx.emit(&views_json(&views), |w| write_views_table(w, &views))
}
