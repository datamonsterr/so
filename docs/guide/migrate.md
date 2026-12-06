# Migrating from the old tooling

`so migrate` replaces the older local tooling: the `orchestrate` scripts and skill, `coding-agent-management`, `check-account-usage`, `add-agy-worker` and agent-dispatcher's `jev-router-mcp`. Skip this page if you never used them.

## Dry run first

```sh
so migrate
```

This prints the plan and changes nothing. Read it. Then apply it:

```sh
so migrate --apply
```

`--apply` shows the plan again and asks you to confirm. Pass `--yes` to skip the question. Before it changes anything, it checks that the plan is still the same. If your system changed in between, it stops and shows the new plan.

## What it does

1. Backs up everything it touches to `~/.config/so/legacy-backup/<timestamp>/`, mirroring the original paths.
2. Links credential homes found by [account scan](accounts.md#setup) to the lowest available `<harness>-N` names. It rewrites wrappers for those accounts and redirects existing legacy wrappers when their legacy command names are available.
3. Imports cooldowns from `~/.local/state/coding-agent/.state/*/*.meta` as flags on the accounts associated with the legacy homes. With no known source mapping, it checks for an existing SO account with the same name.
4. Removes `~/.claude/orchestrator/`, `~/.claude/orchestrator-state*.json`, `~/.claude/skills/coding-agent-management/`, `~/.local/bin/check-account-usage`, `~/.local/bin/add-agy-worker`, and the `jev-router-mcp` entries in the Codex, agy and OpenCode configs.
5. Rewrites the delegation rule in `~/.claude/CLAUDE.md`, so implementation goes through the SO tools and skill, not the `orchestrate` skill. Only the first line that names the old skill is replaced. Other such lines stay and are listed for you to edit. Lines with a prohibition ("never", "don't") are left alone. A diff is shown first.

If it finds any legacy artifact, it also runs `init` and `install`. On a clean machine it says so and points you to `so install`.

## Safety

- Accounts link directly to their credential homes. The scan reads identity and plan metadata for account matching and filtering.
- Claude Code's own `~/.claude.json` is not backed up, because `claude mcp add` edits it and it holds account data.
- A second `--apply` finds nothing to do and writes nothing.

## Environment variables

The old scripts ran harnesses in your shell environment. Supervisor-launched runs now start with an allowlisted environment, so API keys, `GH_TOKEN`, `SSH_AUTH_SOCK` and corporate CA variables are not inherited. If a migrated account needs one, list its name in `pass_env` (per account, or `accounts.pass_env` in `config.toml` for all), then restart the supervisor. `so doctor` warnings about common names that are set but not passed. See [accounts](accounts.md#inherited-environment).

## Undo

Copy files back from `legacy-backup/<timestamp>/`. Paths inside mirror the originals.
