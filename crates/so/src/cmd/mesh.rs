use std::process::ExitCode;

use anyhow::{Context, Result, bail};
use dialoguer::Confirm;
use serde_json::{Value, json};
use so_core::Paths;
use so_core::proto::{
    METHOD_MESH_DISCONNECT, METHOD_MESH_INVITE, METHOD_MESH_JOIN, METHOD_MESH_MACHINES, MachineRow,
    MeshInviteResult, MeshJoinParams,
};
use so_supervisor::{SupervisorClient, spawn_daemon_process};

use crate::cli::JoinArgs;
use crate::ctx::Ctx;
use crate::output::write_table;

use super::runs::{self, connect, rpc, runtime};

pub(super) async fn operator(ctx: &Ctx) -> Result<SupervisorClient> {
    linux()?;
    let exe = std::env::current_exe().context("could not find this executable")?;
    let socket = Paths::client_socket_path()?;
    let (client, _) = SupervisorClient::connect_or_spawn_operator(
        &socket,
        &ctx.paths,
        || spawn_daemon_process(&exe, &ctx.paths.config_dir),
        "cli",
        "",
    )
    .await
    .context("could not reach the supervisor")?;
    Ok(client)
}

fn linux() -> Result<()> {
    if !cfg!(target_os = "linux") {
        bail!("Mesh requires Linux");
    }
    Ok(())
}

pub(crate) fn invite(ctx: &Ctx) -> Result<()> {
    let invite: MeshInviteResult = runtime()?.block_on(async {
        operator(ctx)
            .await?
            .call(METHOD_MESH_INVITE, Value::Null)
            .await
            .map_err(rpc)
    })?;
    ctx.emit(&invite, |w| {
        writeln!(w, "{}", invite.link)?;
        writeln!(w, "Code: {}", invite.code)?;
        writeln!(w, "Expires in 10 minutes")
    })
}

pub(crate) fn join(ctx: &Ctx, args: JoinArgs) -> Result<ExitCode> {
    let params = if args.run.starts_with("so://") {
        MeshJoinParams {
            link: Some(args.run),
            code: None,
            name: args.name,
        }
    } else if so_core::proto::is_invite_code(&args.run) {
        MeshJoinParams {
            link: None,
            code: Some(args.run),
            name: args.name,
        }
    } else {
        if args.name.is_some() {
            bail!("--name requires a Mesh Invite link or code");
        }
        return runs::join(ctx, &args.run, args.exec);
    };
    if args.exec {
        bail!("--exec is for joining a run");
    }
    let result: Value = runtime()?.block_on(async {
        operator(ctx)
            .await?
            .call(METHOD_MESH_JOIN, params)
            .await
            .map_err(rpc)
    })?;
    ctx.emit(&result, |w| {
        writeln!(
            w,
            "Joined the Mesh of {}",
            result["name"].as_str().unwrap_or("the inviting Machine")
        )?;
        if let Some(skipped) = result["skipped_accounts"].as_object() {
            for (account, reason) in skipped {
                if let Some(reason) = reason.as_str() {
                    writeln!(
                        w,
                        "Account {account} stays local. Mesh did not share it because {reason}."
                    )?;
                }
            }
        }
        Ok(())
    })?;
    Ok(ExitCode::SUCCESS)
}

pub(crate) fn set(ctx: &Ctx, name: &str, field: &str, value: &str) -> Result<()> {
    let value = match field {
        "priority" => json!(value.parse::<i32>()?),
        "enabled" => json!(value.parse::<bool>()?),
        "cap" => json!(value.parse::<u32>()?),
        "description" => json!(value),
        _ => bail!("expected cap, priority, enabled or description"),
    };
    let result: Value = runtime()?.block_on(async {
        operator(ctx)
            .await?
            .call(
                so_core::proto::METHOD_MACHINE_SET,
                json!({"machine":name,"field":field,"value":value}),
            )
            .await
            .map_err(rpc)
    })?;
    ctx.emit(&result, |w| {
        writeln!(w, "Updated {name} {field}")?;
        Ok(())
    })
}

pub(crate) fn machines(ctx: &Ctx) -> Result<()> {
    linux()?;
    let rows: Vec<MachineRow> = runtime()?.block_on(async {
        connect(ctx)
            .await?
            .call(METHOD_MESH_MACHINES, Value::Null)
            .await
            .map_err(rpc)
    })?;
    ctx.emit(&rows, |w| {
        let data = rows
            .iter()
            .map(|row| {
                vec![
                    row.name.clone(),
                    row.endpoint_id.chars().take(12).collect(),
                    if row.is_self {
                        "self".into()
                    } else {
                        String::new()
                    },
                    row.status.clone(),
                    row.runs
                        .zip(row.cap)
                        .map_or_else(|| "-".into(), |(runs, cap)| format!("{runs}/{cap}")),
                    row.held_accounts
                        .map_or_else(|| "-".into(), |n| n.to_string()),
                    row.so_version.clone(),
                    row.status_age_s
                        .map_or_else(|| "-".into(), |seconds| format!("{seconds}s")),
                ]
            })
            .collect::<Vec<_>>();
        write_table(
            w,
            &[
                "NAME",
                "ENDPOINT ID",
                "SELF",
                "STATUS",
                "RUNS/CAP",
                "HELD ACCOUNTS",
                "SO",
                "STATUS AGE",
            ],
            &data,
        )
    })
}

pub(crate) fn disconnect(ctx: &Ctx, name: &str) -> Result<()> {
    if !ctx.yes
        && !Confirm::new()
            .with_prompt(format!("Disconnect {name} from the Mesh?"))
            .default(false)
            .interact()?
    {
        return Ok(());
    }
    let result: Value = runtime()?.block_on(async {
        operator(ctx)
            .await?
            .call(METHOD_MESH_DISCONNECT, json!({"name": name}))
            .await
            .map_err(rpc)
    })?;
    ctx.emit(&result, |w| {
        writeln!(w, "Disconnected {name}")?;
        if result["remote_removed"] == false {
            writeln!(
                w,
                "Could not confirm membership removal on the other Machine"
            )?;
        }
        Ok(())
    })
}
