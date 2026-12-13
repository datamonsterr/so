# SO specification

Status: accepted for implementation · 2026-10-22 · @datamonsterr

SO is one Rust binary (`so`; deprecated alias `superorchestrator` kept for one release). It works as a CLI, as a stdio MCP server, as a per-user supervisor and as a local web UI. An orchestrator such as Claude Code uses it to delegate work to Codex, Antigravity (agy), OpenCode or another Claude, across many logged-in accounts. Every delegation is recorded so it can be traced, joined and debugged.

Terms used here are defined in [CONTEXT.md](CONTEXT.md). Architectural decisions are recorded in [docs/adr/](docs/adr/).

## 1. Goals and non-goals

### Goals

- Delegate work from any orchestrator to any harness and account through MCP tools. The router picks the account, model and effort, or the caller names them.
- Route by real usage. Read each account's 5-hour and weekly headroom, count active runs, and fail over when an account is exhausted.
- Manage many accounts per harness. Each account has a credential home under `$HOME`, a wrapper command on `PATH`, and the harness's own login flow.
- Let parent and child talk while a run is in progress. Allow nested runs up to depth 2.
- Make every run joinable with the harness's own CLI, live where the harness supports it, so a person can step in.
- Give each subagent the features of a native Claude Code subagent: agent files, tools, skills, MCP servers, memory, isolation, structured output. Also run Claude Code style workflow scripts.
- Provide a self-hosted web UI with account configuration, a usage dashboard, a session list, and a per-session timeline of all runs.
- Replace the existing local tooling: the `orchestrate` scripts, `coding-agent-management`, `check-account-usage`, and agent-dispatcher's `jev-router-mcp`.

### Non-goals (v1)

- Windows support. Linux (Ubuntu, Arch) is first class. macOS is supported, but agy there has only a single account (see 6.4).
- tmux workers or any visible terminal driven by SO.
- Forking or reading the orchestrator's own conversation.
- Mid-run user input inside workflow scripts. This matches Claude Code.
- Remote or multi-user hosting of the UI. The UI binds to loopback by default. Several machines joined into a Mesh (22) are supported, each showing the others in its own loopback UI.
- PTY-driven TUIs. All harnesses are driven through their structured interfaces.

## 2. Platform and dependencies

| Item | Choice |
|---|---|
| Language | Rust (stable, 2024 edition), tokio |
| Supervisor transport | Unix sockets on Linux and macOS. The supervisor listener, library client and detached autostart also support Windows named pipes ([ADR-0021](docs/adr/0021-windows-named-pipe-transport.md)). Harness execution and release packaging are scoped to Linux and macOS. |
| MCP | Official Rust SDK `rmcp` 3.x, targeting MCP spec `2026-07-28` and negotiating down to `2025-11-25`. Features: tools, tasks, progress, elicitation. |
| Storage | SQLite through `rusqlite`, WAL mode ([ADR-0002](docs/adr/0002-sqlite-is-the-system-of-record.md)) |
| HTTP (UI and API) | `axum`, server-sent events for live updates |
| Frontend | React + Vite + TypeScript, built at release time and embedded with `rust-embed` |
| Workflows | QuickJS through `rquickjs` |
| CLI | `clap`; `dialoguer` for prompts in plain commands; `ratatui` with `crossterm` for the terminal UI |
| HTTP client | `reqwest` (OpenRouter, models.dev) |
| Process isolation | agy accounts select their state with `--gemini_dir`; supervised agy runs use `bwrap` (Linux, optional) only for `--die-with-parent --new-session` |
| Distribution | GitHub `datamonsterr/so`. Release binaries built by cargo-dist for linux x86_64/aarch64 and macOS aarch64/x86_64. An `install.sh` curl installer, with `cargo install` as a fallback. |

Before coding against `rmcp`, `axum`, `rquickjs` or any harness protocol, check the current documentation. The flags in this spec were checked against codex-cli 0.163.0, Claude Code 2.1.308, opencode 1.18.35 and agy 1.4.4 on 2026-10-22.

## 3. Architecture

```
 Claude Code / Codex / any MCP client (orchestrator, depth 0)
        │ stdio
        ▼
 so mcp ─────────────── unix socket ────► so daemon (supervisor)
 (thin client, one per                     │  owns all harness processes
  orchestrator connection)                 │  routes, enforces caps, watches stalls
                                           │  serves web UI + JSON API on 127.0.0.1:7878
                                           ├─► codex app-server (per run, account CODEX_HOME)
                                           ├─► opencode serve   (per run, account XDG dirs)
                                           ├─► claude -p stream-json (per run, CLAUDE_CONFIG_DIR)
                                           └─► [bwrap …] agy -p= stream-json (per run, --gemini_dir)
                                                 │
                                each child has its own so mcp,
                                with a run id and secret token, so it can
                                message its parent and spawn children
                                           │
                                    state.db (SQLite, WAL)
 wrapper codex-acc2 ─► so exec ────────────┘ (records interactive sessions)
```

### 3.1 Processes

- **`so mcp`.** A stdio MCP server started by the MCP client. It is a thin client: each tool call is forwarded to the supervisor over `$XDG_RUNTIME_DIR/so.sock` (falling back to a live `superorchestrator.sock`; on macOS, `~/Library/Caches/superorchestrator/sock`). If no supervisor is running, it starts one and waits up to 5 s for the socket. At startup it opens a **session**. A session has no run id. A spawned run instead supplies `SO_RUN_ID` and `SO_RUN_TOKEN` (with `SUPERORCHESTRATOR_*` fallback) in `hello` to attach to its existing session. The supervisor requires the matching per-run token before binding run identity and depth; missing or incorrect tokens are refused. Legacy tokenless runs receive a token before their next launch, including queued first starts and failover attempts.
- **Supervisor (`so daemon`).** One per user ([ADR-0001](docs/adr/0001-per-user-supervisor-owns-runs.md)). It holds a single-instance lock file and provisions the Operator token before binding the socket (section 20). It owns every run's harness process, the router, caps, the usage probes, stall detection, notifications and the web UI. It exits after `supervisor.idle_exit` (default 10 min) with no active runs, managed account logins, connected `mcp` clients or open UI streams. On restart it reconciles `state.db`: runs marked active whose process is gone are resumed from their native session when the harness supports resume, and marked `failed` otherwise.
- **Windows supervisor endpoint.** The local pipe is `\\.\pipe\so-<process token user SID>`. `SO_SOCKET` or its legacy alias `SUPERORCHESTRATOR_SOCKET` can supply a full local pipe name. External clients resolve it with `so_supervisor::transport::Endpoint::for_client()` and use the same supervisor JSON-RPC framing and hello exchange. `spawn_daemon_process()` starts the supplied daemon executable detached from the caller's console.
- **`so exec <account> -- <args>`.** Called by wrappers. It writes a session row (kind `interactive`) and a pid, sets the account's environment, then `exec`s the real binary. If `state.db` is unavailable, it still launches the binary. It never blocks on the supervisor.
- **`so ui`.** Ensures the supervisor runs and opens the browser at the UI URL. `ui --install-service` writes a systemd user unit (Linux) or a launchd agent (macOS) that keeps the supervisor running.

### 3.2 Modules (Cargo workspace)

| Crate | Responsibility |
|---|---|
| `so-core` | Config loading, paths, glossary types (Session, Run, Account, Choice), errors |
| `so-store` | SQLite schema, migrations, queries, event append |
| `so-harness` | One driver per harness: launch, event parsing, message injection, usage extraction, cancel, resume, join command |
| `so-accounts` | Account files, credential homes, wrappers, login flows, sign-in check, import |
| `so-usage` | Active probes, passive capture, local ledger, headroom per (account, pool) |
| `so-router` | Catalog, levels and model refs, heuristic scorer, Jev decider, account selection, failover |
| `so-agents` | Agent file parsing and per-harness materialisation |
| `so-workflow` | QuickJS runtime, script API, result cache |
| `so-supervisor` | Run lifecycle, caps, stall watcher, notifications, socket API |
| `so-mcp` | rmcp server, tool definitions, tasks and progress |
| `so-web` | axum API, SSE, embedded frontend |
| `so` | Binary: clap CLI and terminal UI |
| `web/` | React frontend source |

## 4. Harness drivers

Each driver implements: `launch(run) -> Handle`, an `events()` stream normalised to the event types in section 12, `send(message)`, `cancel()`, `resume(native_session_id)`, `join_command(run) -> argv`, and `classify_error(text) -> {quota, rate_limit, auth, config, other}`; the agy result parser also yields `refused` (a provider safety-filter refusal), which no error text classifies.

| Harness | Launch | Native session id | Live message to child | Join |
|---|---|---|---|---|
| codex | `codex app-server --listen ws://127.0.0.1:<port> --ws-auth …`, one per run, with the account's `CODEX_HOME`. The supervisor starts a thread with `cwd`, `model`, `model_reasoning_effort`, sandbox `danger-full-access` and approval `never`. | thread id from `thread/started` | `turn/start` when idle, `turn/steer` while a turn runs, `turn/interrupt` to cancel | Live: `codex-acc2 resume --remote ws://127.0.0.1:<port> --remote-auth-token-env SO_WS_TOKEN <thread>`. After the run: `codex-acc2 resume <thread>`. |
| opencode | `opencode serve --hostname 127.0.0.1 --port 0`, one per run, with `OPENCODE_SERVER_PASSWORD` and the account's XDG dirs. A session is created with `POST /session`. | opencode session id | `POST /session/{id}/prompt_async`. Cancel: `POST /session/{id}/abort`. Events: `GET /event` (SSE). | Live: `opencode attach <url> --session <id>`. After the run: `opencode-acc1 --session <id>`. |
| claude | `claude -p --input-format stream-json --output-format stream-json --dangerously-skip-permissions --session-id <uuid> --mcp-config <run>/mcp.json --append-system-prompt-file <run>/system.md`, with the account's `CLAUDE_CONFIG_DIR` | the `--session-id` uuid | NDJSON user message on stdin | After the run pauses or ends: `claude-acc1 --resume <uuid>`, from the run's cwd |
| agy | `[bwrap --die-with-parent --new-session --bind / / --dev-bind /dev /dev --] agy --gemini_dir=<run>/gemini -p= --input-format stream-json --output-format stream-json --dangerously-skip-permissions --model M --effort E` | conversation id from the stream | NDJSON user message on stdin | After the run pauses or ends: `agy-acc1 --conversation <id>` |

Rules:

- **Full permissions.** Children run with every tool allowed. The run's system instructions (section 7.4) tell the child never to wait for a person, and to use `ask_parent` instead.
- **Structured output.** Use `codex` `outputSchema` on the turn, `claude --json-schema` and `agy --json-schema`. opencode has no schema option: SO validates the final message and re-prompts up to 5 times.
- **Model and effort.** Codex uses `model` plus `model_reasoning_effort`. agy uses `--model` plus `--effort` (low, medium, high, xhigh, max). Claude uses `--model` plus `--effort`. OpenCode uses the model id plus a provider `variant`, where the model has one.
- **`join`.** `so join <run>` prints the join command, or runs it with `--exec`. Co-drive: the child keeps working while a person is attached, and both see the same native session. The timeline records `user_joined` and `user_left` where the harness reports them, otherwise `join_command_issued`.
- **Spikes (M3).** These need checking on a real machine before the driver is final:
  - How agy loads per-run MCP servers without `--mcp-config` (candidates: `agy mcp add` scoped to the run's `.gemini`, or a project-scope config in the run cwd).
  - The agy conversation id field in `stream-json`.
  - How opencode takes per-run MCP and agent config (`OPENCODE_CONFIG` or the project `opencode.json`).
  - The Codex `thread/start` parameter names in the app-server schema (`codex app-server generate-json-schema`).
  - Whether `claude --max-turns` exists in the installed version.

## 5. Accounts

### 5.1 Model

An account is one login for one harness. It is defined by `~/.config/so/accounts/<name>.toml`:

```toml not-config
name = "codex-acc2"
harness = "codex"            # codex | agy | opencode | claude
home = "~/.codex-acc2"       # credential home
binary = "codex"             # resolved on PATH at launch; absolute path allowed
priority = 0                 # tie-breaker inside a harness, higher first
cap = 2                      # max concurrent runs, interactive sessions included
enabled = true
pools = ["default"]          # agy: ["gemini", "claude"]
```

Account names match `^[a-z][a-z0-9-]{1,31}$`. The name doubles as the wrapper command name, so it must not shadow a real binary (`codex`, `agy`, `opencode`, `claude`).

### 5.2 Credential homes and environment

| Harness | Default home for `add` | Selected by |
|---|---|---|
| codex | `~/.<name>` | `CODEX_HOME=<home>` |
| opencode | `~/.<name>` | `XDG_CONFIG_HOME=<home>/config`, `XDG_DATA_HOME=<home>/data`, `XDG_STATE_HOME=<home>/state` |
| claude | `~/.<name>` | `CLAUDE_CONFIG_DIR=<home>` |
| agy | `~/.<name>` holding `.gemini/` | `--gemini_dir=<home>/.gemini` (a per-run gemini dir for supervised runs), with `HOME` unchanged ([ADR-0003](docs/adr/0003-agy-accounts-isolate-gemini-dir.md), [ADR-0005](docs/adr/0005-agy-runs-use-per-run-gemini-dir.md)) |

Credential homes live in `$HOME`, so a person can log in with the normal CLI through the wrapper. SO only links to them.

### 5.3 Wrappers

`so account add` and `import` write `~/.local/bin/<name>` (configurable with `accounts.wrapper_dir`):

```sh
#!/bin/sh
exec so exec codex-acc2 -- "$@"
```

`exec` applies the environment from 5.2, records an interactive session, and execs the binary. Wrappers that already exist and are not owned by SO are moved to `~/.config/so/wrappers.bak/` first. A wrapper owned by SO carries a marker comment.

### 5.4 Commands

- `account add <harness> --name <name> [--home PATH]`: creates the home, writes the toml and the wrapper, then runs the login.
- `account import <name> --harness H --home PATH`: links an existing home without copying credentials.
- `account import --scan`: detects the existing layout and offers an import for each account found:
  - `~/.codex`, `~/.codex-accN`
  - `~/.agent-farm/profiles/agy_worker_N/.gemini`
  - `~/.local/share/opencode`
  - `~/.claude`
- `account login <name>`: runs the harness's login with the account's environment. Codex uses `codex login --device-auth` when no TTY is attached. Other harnesses print the command to run in a terminal.
- `account list`: shows name, harness, signed in, enabled, cap, active runs, and headroom per pool.
- `account remove <name>`: asks the user to type the name, unless `--yes` is passed. Removes the toml and the wrapper. Deletes the credential home only with `--purge`.
- `account enable|disable <name>`
- `account flag <name> [--pool P] --until <time>|--hours N|--clear`: manual cooldown.

Local clients can also list and manage accounts through the supervisor socket (section 13.2). Socket account removal takes `purge` and treats the authenticated call as confirmation. Sign-in starts independently through `account_login_start`.

The sign-in check only tests that the harness's auth file exists. Auth file contents are never read into prompts or logs, never printed and never served.

## 6. Usage and headroom

### 6.1 Sources

| Source | Harness | When |
|---|---|---|
| Active probe: app-server `account/rateLimits/read` (no inference) | codex | Before routing, if the cached value is older than `usage.probe_ttl` (default 5 min) |
| Active probe: `agy --gemini_dir=… --print /usage`, parsed per pool (`gemini`, `claude`) and window (`five_hour`, `weekly`) | agy | Same |
| Passive capture: rate-limit fields in run events | codex | During every run |
| Local ledger: runs and tokens in a rolling 5 h and 7 d window | all | Always. The only source for opencode and claude. |

### 6.2 Headroom record

Headroom is recorded per (account, pool) with these fields:
- `five_hour_remaining_pct`, `five_hour_resets_at`
- `weekly_remaining_pct`, `weekly_resets_at`
- `status` (`ok`, `low`, `exhausted`, `unknown`)
- `source` (`probe`, `event`, `ledger`), `observed_at`

`status = low` when either window is below `usage.low_pct` (default 15). An account or pool is skipped by the router when its status is `exhausted`, it is flagged, or its active run count is at its cap.

### 6.3 Exhaustion

When a run fails with a quota, rate-limit or auth error (`classify_error`), the (account, pool) is marked exhausted until the reported reset time. When no reset time is known, it is marked for `usage.default_cooldown` (default 5 h). The run then fails over (section 8.5).

### 6.4 macOS

agy multi-account is Linux-only until it is checked on a Mac (ADR-0005). On macOS, SO allows only one enabled agy account, and it uses the real `~/.gemini`. `doctor` reports this.

## 7. Runs

### 7.1 States

```
queued ─► starting ─► running ⇄ waiting
                         │  ⇄ stalled ─► escalated
                         ▼
                 pending_review ─► succeeded
                         │ reject_run
                         └────────► running
 any active state ─► failed | cancelled
```

- `waiting`: blocked in `wait_agent` on its children, or blocked in `ask_parent`.
- `stalled`: no event for `runs.stall_ms` (default 300 000).
- `escalated`: still stalled after 3 nudges.
- `pending_review`: only when the spawn set `review: true`. Otherwise a finished run goes straight to `succeeded`.

### 7.2 Spawn options

`spawn_agent` takes:

| Field | Meaning |
|---|---|
| `prompt` | Task brief (required unless `agent` supplies one) |
| `agent` | Agent profile name (section 10). Any profile runs on any model. |
| `harness` | `auto` (default), or a harness name |
| `account` | Account name, or omitted for the router's choice |
| `model`, `effort` | Overrides. `model` takes a plain model name or a model ref `harness/model[/effort]` (8.2), which also sets harness and effort. |
| `cwd` | Working directory, default the caller's cwd. For subagents, canonical resolution must remain inside the calling run's worktree/cwd. |
| `isolation` | `worktree` (default) or `none` |
| `machine` | Mesh Machine name; omitted for Machine routing (22.7) |
| `output_schema` | JSON Schema for the final result |
| `checkpoints` | Optional list of 1 to 20 `{id, text}` completion criteria. See 7.8. |
| `prose_result` | `true` keeps the final message in free prose instead of the terse RunReport JSON |
| `review` | `true` puts the run in `pending_review` |
| `checks` | Verify steps run before `pending_review`: `"ci"`, `"pr_threads"`, `"cmd:<shell command>"`. Only orchestrators (depth 0, no calling run) may supply `cmd:`; subagents may use only `ci` and `pr_threads`. |
| `wait` | `true` blocks until the run finishes (an MCP task when the client supports tasks) |
| `max_turns`, `timeout` | Budget. Claude uses the CLI flag where available. Other harnesses get a turn or time budget enforced by SO. |
| `name` | Short label for the UI |

Model selection order: call argument, then agent file, then `config.toml` default, then router.

### 7.3 Worktree isolation

Worktree isolation is the default. The supervisor creates `git worktree add -b <branch_prefix><slug>-<id> <dir> HEAD`, where:
- `dir = worktrees.dir` with `{repo_parent}` and `{repo}` expanded; default `{repo_parent}/{repo}-worktrees/<slug>-<id>`
- `branch_prefix` defaults to `so/`

Rules:
- When the cwd's tree is dirty, the parent is warned that uncommitted changes are not carried over.
- When `cwd` is not a git repository, isolation falls back to `none`, with a warning.
- `accept_run` with `merge: true` lands the branch in the base checkout (7.5).
- After the run: a worktree with no commits and a clean tree is removed. Otherwise it is kept until `accept_run`, after which it is removed when its branch is merged or pushed, or until `so worktrees prune`.

### 7.4 Child instructions

Every run gets a system addendum, appended in each harness's own way. It covers:
- its run id, depth and parent
- that it must never wait for a person
- to use `ask_parent` for decisions and blockers
- to call `report_progress(step, status)` at each step
- to finish with a terse, single-object RunReport JSON (no prose or code fence), unless `output_schema` (matching that schema) or `prose_result: true` (free prose) is set
- that it may call `spawn_agent` only when its depth is below 2

The child's MCP config adds `so mcp`, with `SO_RUN_ID` and `SO_SOCKET` (plus `SUPERORCHESTRATOR_*` compatibility vars) set.

### 7.5 Review gate

A run with `review: true`:
1. Runs its `checks` when it finishes:
   - `ci`: `gh pr checks` green for the linked PR
   - `pr_threads`: no unresolved review threads and no outstanding `CHANGES_REQUESTED`
   - `cmd:`: the command exits 0 in the run cwd
2. Enters `pending_review` when the checks pass. Failed checks are sent back to the child as a continue message up to `check_attempts` times (per-spawn `check_attempts` or `review.check_attempts`, default 2); after the last attempt the run enters `pending_review` marked blocked and is reported to the parent.
3. Waits at the review gate. The parent or an Operator connection reviews the work with `get_run(run, diff: true)` (7.5 notes). `accept_run` marks it `succeeded`. `reject_run(feedback)` sends the feedback on the same native session and returns the run to `running`.

Notes on the implementation:
- `cmd:<shell>` runs with `sh -c` in the run's worktree (or cwd) with a 10 minute limit, in its own process group (killed whole on timeout or cancel), with at most 64 KiB of output kept. The command is chosen by the orchestrator in the `checks` of its `spawn_agent` call; it is never built from task text or run output. It runs with the daemon's privileges, outside the harness sandbox, so treat `checks` like any command you would run yourself.
- `ci` and `pr_threads` use `gh` against the pull request of the run's branch. `ci` polls every 30 s while checks are pending or empty (up to `review.ci_wait_secs`), and is green when every check is SUCCESS, SKIPPED or NEUTRAL. On failure it extracts a short summary (rules, then Clairic fallback, then log tail) for up to 3 failed Actions jobs. `pr_threads` reports unresolved threads in short form.
- At `pending_review` the harness process is stopped and its slot is freed; the native session stays so `reject_run` (or `send_message`, which counts as a rejection) can resume it. A resume claims a slot like a new start; with none free the run goes back to `queued` and resumes when one frees. A worktree run resumes in its worktree. If the directory is gone it is recreated from the run's branch; if the branch went with an untouched worktree, it is recreated at the run's base commit. A run that still cannot be resumed keeps its state and the caller gets the error.
- `accept_run` removes the run's worktree and branch when the branch is merged into the repository's `HEAD` or contained in a remote branch, and the tree is clean (7.3). Otherwise the worktree stays until `worktrees prune`.
- `get_run` with `diff: true` adds `diff = {base, branch, stat, patch, truncated}` for a run with a worktree: `base` is the merge base of the run's branch, `patch` is `git diff <base>` of the worktree (committed and uncommitted changes) plus untracked files, cut at 64 KiB (`truncated: true`). It is absent for a run without a worktree, and carries `error` instead (with empty fields) when it cannot be made, so `get_run` itself does not fail. Git runs with `--no-ext-diff --no-textconv` and is stopped at the cap rather than read to the end; at most 100 untracked files are listed (`(+N more files)` after that); binary files show as git's `Binary files ... differ`. The web API's run view omits it.
- `accept_run(run, merge)` with `merge: true` also lands the work. The run must have a worktree branch; the base checkout (the repository the run was spawned from) must be on the branch it was on at spawn (recorded in `worktree_created.base_branch`; for older runs, any branch that contains the run's base commit) with no changes to tracked files (untracked files are fine). Work the run left uncommitted in its worktree (tracked or untracked, `.gitignore` respected) is first committed there with `git add -A` and the message `<run title> (<short run id>)` (the title is sanitised like the merge commit's), using the repository's git identity or `-c user.name=so -c user.email=so@localhost` when it has none; the repository's hooks run for it under the same no-prompt environment and 120 second limit as the merge, and a hook failure or timeout fails the call with the hook's output, leaves the run `pending_review` and merges nothing. The result's `note` then starts `committed uncommitted work as <sha>`. The branch is merged with `git merge` (fast-forward when possible, otherwise a merge commit with the message `merge: <run title> (<short run id>)`), then the worktree and branch are removed as above. On a refusal or a conflict (the merge is aborted) the call fails with an `INVALID_REQUEST` error that names the branch and, for a conflict, the files; nothing changes and the run stays `pending_review`. With isolation `none`, or when the run has no branch left, `merge` is a successful no-op with `merged: false` and a `note`. The result is `{ok, merged, branch?, merge_command?, note?}`; when the work is not merged and its branch exists, `branch` and `merge_command` (`git -C <repo> merge <branch>`) say how to land it. Details: the merge is refused while a merge, rebase, cherry-pick or revert is in progress in the base checkout (it is never aborted, because it is the person's); only a merge this call started is aborted, and nothing is ever reset or discarded: after a killed merge the error says what state the checkout is in and gives `git -C <repo> status`, `merge --abort` and `reset --merge` to inspect or undo it (a stale `index.lock` is removed only when it is newer than the merge and no other git process runs, otherwise reported). A `send_message` to a run at the gate takes the same per-run turn as accept and reject. Merges into one repository run one at a time, and `accept_run` and `reject_run` of one run take turns (the second sees the new state). The merge runs in its own task, so a dropped request cannot leave it half done. **Hooks:** the repository's own git hooks run (`pre-merge-commit`, `post-merge`, signing), because the merge happens in the person's repository. The merge has no stdin, `GIT_EDITOR=true`, `GIT_TERMINAL_PROMPT=0` and `GIT_ASKPASS`/`SSH_ASKPASS=true`, and a 120 second limit; on a timeout the process group is killed and the error says `merge timed out (hooks or signing?)`. A hook that refuses the merge gives an error with the hook's output, and the merge is undone. A held `index.lock` gives `another git operation is running in <repo>; try again`. A run whose base checkout was on a detached `HEAD` is never merged: the error gives the command to run by hand. The result's `note` says whether the merge was a fast-forward or a merge commit. Nothing is merged without the flag, and nothing is pushed. The web UI accepts without `merge`.
- Failed checks are sent to the child up to `check_attempts` times. If they still fail after the last attempt (or `check_attempts = 0`), the run goes to `pending_review` with `blocked: {status, blockers}` in `state_changed`, and the parent gets a `result` message listing the failed checks and a `Blocked after <attempts> attempt(s).` line.

### 7.6 Stall handling

When a run is `stalled`:
1. The supervisor sends a nudge message ("Status? Continue, or call ask_parent if blocked.").
2. Up to 3 nudges are sent, `stall_ms` apart.
3. After that the run is `escalated`: the parent gets a message, the UI highlights the run, and a notification fires.

### 7.6.1 Advisor

A run that needs help gets a hint from an **advisor run** ([ADR-0018](docs/adr/0018-advisor-consults-top-level-model.md), config `[advisor]`). The advisor is an internal run named `advisor: <run name>`, a child of the stuck run, in the stuck run's worktree (`isolation: none`), told to stay read-only, with a prose result and `advisor.timeout`. Its model is `advisor.model`, or the first model of the highest level (by `max`) that starts; routing and reserved accounts apply as for any run. Advisor runs cannot consult an advisor.

Triggers, each counted against `advisor.max_consults` per run (a failed consult counts too):
- **Stall**: after the 3rd unanswered nudge the run stays `stalled`, the advisor is consulted, and its hint is sent as an `Advisor hint: …` nudge. Still no event one `stall_ms` later, or the consult failed: `escalated` as above.
- **Checks**: when failed checks reach `advisor.check_trigger_after` attempts and attempts remain, the hint is appended to the check-failure message.
- **Rejected**: on the `advisor.reject_trigger`-th `reject_run` the feedback is sent at once; the hint follows as a message when it arrives.
- **Error**: a process that died is resumed once after a consult, with the hint in the resume prompt.
- **Asked**: the child tool `ask_advisor(question)` blocks (state `waiting`) and returns `{hint}`, or an error when the advisor is disabled, has no model or the consults are used up.

Each consult emits `advisor_requested{trigger, detail}` and then `advisor_answered{advisor_run, chars}` or `advisor_failed{advisor_run?, reason}`, and the parent gets a one-line message. Without an answer the behaviour is as if there were no advisor.

A run whose process died unexpectedly is resumed once from its native session, if the harness supports resume. Otherwise it is marked `failed`.

### 7.7 Limits

- Depth: the orchestrator is 0, and runs exist at depth 1 and 2. Fixed at 2, not configurable. `spawn_agent` from a depth-2 run returns an error.
- Caps: per account `cap` (default 2), and `limits.global_cap` (default 16) over all active runs. Spawns over a cap are `queued`, in FIFO order per session.
- `limits.max_children` per run (default 8).
- `cancel_agent` cancels the run and all of its descendants.

### 7.8 Run report

`spawn_agent` accepts an optional `checkpoints` list of 1 to 20
`{id, text}` objects. Each id must be unique and contain 1 to 40 characters from
`[A-Za-z0-9_.-]`. Each text must contain 1 to 500 characters. Invalid checkpoints
return `INVALID_REQUEST`. The supervisor records the list in `runs.checkpoints_json`
and appends a **Definition of done** list to the subagent prompt, with one
`- <id>: <text>` entry per checkpoint. By default, subagents are instructed to make their final message a single terse RunReport JSON object with no prose or code fence; `output_schema` keeps its schema instructions and `prose_result: true` restores the free-prose final-result instruction.

The supervisor stores the run report in `runs.report_json`. Both columns are
nullable JSON text. The full run view includes the checkpoints and report.

| Field | Meaning |
|---|---|
| `status` | Required. One of `done`, `blocked`, `partial`, `failed` or `unknown`. A subagent report may use the first four. |
| `checkpoints` | List of `{id, met: bool, evidence}` with string ids and evidence capped at 200 characters. |
| `blockers` | List of strings. |
| `pr_url` | Pull request URL string or null. |
| `tests` | Object with non-negative integer `passed` and `failed` counts, or null. |
| `changed_files` | List of path strings. |
| `next` | Next action string or null. |
| `notes` | String capped at 500 characters, or null. |
| `source` | Set by the supervisor to `child`, `clairic`, `none` or `gate`. |

Omitted lists default to empty and omitted nullable fields default to null.
Extra fields from a subagent are ignored. Recognized fields must have their stated
types. Truncated evidence and notes end in `…` within their respective caps.

When a run succeeds, fails or enters `pending_review`, the supervisor builds
the report in this order.

1. `child` uses a valid report from the subagent's structured final result or
   final text. Text JSON accepts the same Markdown code fences as `output_schema`.
2. `clairic` extracts fields from the final message and checkpoints using
   Cloudflare Workers AI (`@cf/cloudflare/clairic`). Input text over 6000
   characters keeps its first 1500 and last 4500 characters, with an omission
   marker between.
3. `none` records `status: unknown` when extraction is disabled or fails open
   because of missing credentials, an error, a timeout or low confidence.
   The raw final result stays in `result_json`.

The `gate` source is set by the review gate when checks keep failing. It records
`status: blocked` and lists the blockers.

`[report]` configures `extract` (`"clairic"` or `"off"`), `key_file`
(`"~/.config/so/cloudflare.env"`), `model`, `timeout` (`"15s"`)
and `min_confidence` (`0.6`). Each extraction logs a `report_extracted` event
with `source`, `model`, `input_tokens`, `cost_usd`, `ms` and optional `error`.

`get_run`, `wait_agent` and `spawn_agent(wait: true)` return the report by
default. An unknown report also carries the raw result capped at 600 characters,
with `result_truncated: true` when it exceeds the cap. `verbose: true` returns
the full result. The CLI's `runs show` prints both the full result and report.

## 8. Routing

### 8.1 Catalog

`~/.config/so/models.toml` lists known models per harness, with `tier` (`high`, `mid`, `fast`), supported efforts, `pool` (agy), and `cost` (`free`, `included`, `paid`). A default catalog ships in the binary. `so models refresh` collects models from:
- codex app-server `model/list`
- `opencode models`, plus free models from models.dev, cached 24 h
- `agy models`
- documented Claude model list when an enabled Claude account exists

The catalog is used only for discovery, validation, tiers and the free flag. `models refresh` reports listed models that the catalog does not know and catalog models that no level lists, and never edits config.

### 8.2 Models and levels

The routable set is the models listed on levels in `config.toml`. Each listed model is a model ref, a single string that binds harness, model and effort, so the router can never produce an unsupported combination. A ref has the form `harness/model[/effort]`:

- `harness` is `codex`, `agy`, `opencode` or `claude`.
- For `codex`, `agy` and `claude` the last segment is the effort when the harness accepts it: `claude` takes low, medium, high, xhigh and max; `agy` takes low, medium, high, xhigh, max and thinking; `codex` takes minimal, low, medium, high, xhigh, max, ultra and persistent. Otherwise the whole rest is the model and there is no effort.
- For `opencode` the rest is `provider/model[/variant]`. Two segments mean no effort, three or more mean the last one is the effort: `opencode/opencode/muse-spark-1.3` and `opencode/openai/gpt-5/high`.
- For legacy configs, `agy/claude-sonnet-4-6/thinking` and `agy/claude-sonnet-4-6` are valid. `agy/claude-sonnet-4-6/high` is rejected at load, because `high` is not an agy effort for that model.

The ref string is the id everywhere: `choice_id` in runs, the `route_decision` event, route results and `list_harnesses`.

```toml
[[router.levels]]
name = "complex"
min = 63
max = 87
models = ["agy/claude-sonnet-5-5-high/high", "opencode/opencode/muse-spark-1.3", "codex/gpt-6.1-sol/high"]
```

A level lists its models in preference order: the first eligible one is preferred. `tier` (`high`, `mid` or `fast`) applies only when `models` is empty, and a level needs one of the two. Duplicate refs in one level are rejected. A model is enabled by being listed; there is no separate switch, and models carry no role, description or priority.

A file that still has `[[choices]]` at the top level, or `choices = [...]` on a level, fails to load with this message: `[[choices]] is no longer read: list models on each [[router.levels]] entry as harness/model/effort, e.g. models = ["codex/gpt-6.3-astra/medium"] (docs/guide/routing.md)`. There is no compatibility mode; the message is the migration guide.

`init` seeds five levels, with these models in order:

- trivial (0-12): `agy/gemini-4-hydrogen-low/low`, `agy/gemini-4-hydrogen-medium/medium`
- simple (13-37): `agy/gemini-4-hydrogen-medium/medium`, `codex/gpt-6-luna/medium`, `opencode/opencode/deepseek-v4.1-flash-free`
- moderate (38-62): `codex/gpt-6-luna/medium`, `agy/gemini-4-hydrogen-high/high`, `codex/gpt-6.3-astra/low`
- complex (63-87): `codex/gpt-6.3-astra/medium`, `agy/claude-sonnet-5-5-high/high`
- expert (88-100): `codex/gpt-6.3-astra/high`, `codex/gpt-6.3-astra/medium`, `agy/claude-sonnet-5-5-high/high`

Claude is not seeded. Codex models are seeded, so they start routing when a codex account is added. A Claude model routes only when a level lists it, for example `claude/claude-sonnet-5-5/medium`, and it still ranks last unless the call names it (8.4).

### 8.2.1 Level insights and suggestions

`GET /api/v1/routing/insights` returns `InsightsReport`: generation time, history run count, per-level insights, suggestions and unassigned catalog models. History is mapped to the levels in effect now by complexity. Outcomes are rejected (any review rejection), accepted, failed, succeeded or other; other outcomes are excluded from rates. A bad outcome is rejected, failed, escalated or failed over.

Per-level insights include complexity min/median/max and 10-point buckets, outcome counts and rates, failover and escalation rates, median duration, per-model success rate, and up to three examples nearest the level centre plus two within five points of a boundary. If history has fewer than three examples, bundled eval examples fill the set and are labelled `eval`.

`so levels suggest [--json] [--apply ID]` reports deterministic suggestions. A success rate is the share of counted runs (outcome not other) that are not bad. The rules:

- `shift-boundary`: when at least five runs in the five-point band below a level's upper bound have a bad rate of at least 50% (BAD_RATE, a clear majority), move that bound down five points. The next level's `min` moves down five too, only when it was `max + 1` (gaps are kept). Skipped when the new `max` would fall below the level's `min`.
- `promote-model`: when each compared model has at least five runs and a later model's success rate is at least 20 percentage points higher (PROMOTE_MARGIN, a gap larger than noise at small samples), move it ahead of the earlier one.
- `assign-model`: append an unlisted catalog model to a level of its tier. A level's tier is its `tier`, else the majority catalog tier of its listed models (ties go to the higher tier). Tier-only levels are skipped. At most `MAX_ASSIGN_PER_LEVEL` (3) per level, ranked by: harness already listed in some level, then free catalog cost, then ref id. When models were cut, the last suggestion's rationale says how many.
- `close-gap`: extend a level to cover uncovered complexity.
- `remove-empty`: with at least two levels, remove a level that lists models when none are in the catalog. Its range goes to the lower neighbour (its `max` extended), or to the next level up (its `min` extended) when it is the lowest.

Every suggestion includes its stable id, rationale, full proposed `levels` and diff, and is omitted if validation fails. `--apply ID` writes through the existing levels edit path and requires a supervisor restart. The web Insights panel applies with `PUT /api/v1/levels`; the TUI Levels tab offers apply with confirmation.

### 8.3 Decision procedure (`route`)

1. **Eligible models.** Keep the models listed on levels whose harness has at least one enabled account with headroom for the model's pool and below its cap. Accounts in `orchestrator.reserved_accounts` do not count unless the call pins `account`; a model reachable only through reserved accounts is dropped, and `list_harnesses` reports it with `why: "account reserved"` (reserved rows carry `reserved: true`). There is no role filter. Drop the models the call excludes (`exclude`, a list of model refs). Claude rank (8.4) applies.
2. **Complexity.** The router needs one number, complexity from 0 to 100, to pick a level. It comes from the first source below that applies.
   - **Decider.** If an OpenRouter key is configured (`router.jev.key_env`, default `OPENROUTER_API_KEY`, or `router.jev.key_file`) and more than one model is eligible, call `POST https://openrouter.ai/api/alpha/decisions` with model `router.jev.model` (default `typesafe/jev-1.14`). The model is any OpenRouter model id, set in `config.toml` or by `SO_ROUTER_MODEL` (with `SUPERORCHESTRATOR_ROUTER_MODEL` fallback); the environment beats the config, which beats the default, and an empty value counts as unset. `router.jev.fallback_model` (default `typesafe/jev-1.13`, env `SO_ROUTER_FALLBACK_MODEL`, `none` disables it) is tried only when the primary model is unusable: a transport error, a timeout, HTTP 429 or 5xx, or HTTP 400/404 for a missing model. A 429, 5xx, 408 or refused connection is retried once first; a timeout is not retried, because it uses up the time left for that model. Other 4xx responses, invalid or oversized bodies and a disallowed endpoint (plain http to a non-loopback host) are not about the model: they go to the heuristic. A refused key (401/403) and a rejected answer never reach the fallback. Both calls together stay within `router.jev.timeout`; with a fallback the primary may use 3/5 of it. `route --explain`, `doctor` and the eval summary show the models in effect and where each came from. The request is:
     - `state`: `task_content` (text over 8000 characters keeps its first 6000 and last 2000 characters, with an omission marker between) and `agent` (the profile name, `worker` when none is named). No account names, quota, usage or credentials are sent. `questions.task_family` is sent only when a level configures `families`.
     - `questions.complexity`: `type: "score"`, `instructions` = `router.instruction`, and `criteria` = the five anchors in `so_core::config::COMPLEXITY_ANCHORS`, lowest first: 0 trivial and mechanical (under 15 developer-minutes), 1 simple and scoped, including read-only search, listing or inventory of code and summaries of tool output (up to about an hour), 2 moderate across several files (one to four hours), 3 complex and multi-step, needing analysis before implementation (more than four hours), 4 highly complex and open-ended (architecture, long reasoning chains, coordinating agents).
   - **Validation.** Reject the answer unless all of these hold:
     - `type` is `score`
     - `score` is finite and in [0, 4]
     - `confidence` is finite and in [0, 1]
     - the probabilities have exactly the keys `"0"` to `"4"`, each finite and in [0, 1], and sum to 1 ± 0.02

     A response over 1 MB is rejected. The answer is accepted only if `confidence ≥ router.policy.min_confidence`. `router.policy.min_margin` is deprecated: it still parses, but it is ignored, because a score has no margin between choices.

     Complexity = `score / 4 × 100`, rounded to one decimal place. Permanent auth or validation errors from the decider are not retried.

     **Decision cache.** The supervisor keeps accepted decider answers in memory (1 hour, 256 entries, oldest dropped first), keyed by a SHA-256 digest of the full request: endpoint, primary and fallback model, `router.policy.min_confidence` and the request body. A repeat of the same task (the spawn retry that ignores caps, a failover, the reroute of a queued run, a repeated `route`) then makes no request. Only answers that passed validation and the gate are stored; failures, rejected answers, heuristic and pinned results are not. A hit has `source: jev`, `decider_cached: true` and zero `usage`, and the rationale reads "(cached, confidence ...)". The cache serves sequential repeats: concurrent identical routes may both ask (no single-flight). `route eval` and the CLI's local route do not use the cache.
   - **Heuristic.** Used when there is no key, when validation or the gate rejects the answer, when only one model is eligible (the decider is not called), or when the decider is unreachable and `router.jev.on_unreachable = "heuristic"`. The estimate counts keywords and prompt length: refactor, architecture, migrate, concurrency and security raise it; typo, rename, format and docs lower it. It maps to 20 (low), 55 (mid) or 85 (high), which fall in the default levels.
     With the default `on_unreachable = "error"`, a configured decider that cannot be reached after its fallback (transport error, timeout, 5xx, 429, a missing model, or a refused key) fails the call instead: `route` exits non-zero, the MCP tool returns `isError`, `spawn_agent` with `harness: auto` spawns nothing, `POST /route` returns 502 and `route eval` counts an error. The message names the models, the cause and the next step, never the key. With no key at all, routing uses the heuristic and records `fallback_reason`.
3. **Level.** Pick the level whose span contains the complexity. A level `min..max` spans `[min, max + 1)`, so 37.5 falls in `0..=37`, and a level with `max = 100` also includes 100.0. Levels never overlap (validated at load). `doctor` reports a level whose models have no enabled account, and a listed model that the catalog does not know. Outside every level (a gap), pick the level with the nearest bound; ties go to the higher level. An explicit empty `router.levels = []` loads and disables levels: the decider still scores the task, but `level` is null and every eligible model is ranked by the heuristic scorer (step 4), with the rationale "no levels configured". The defaults apply only when the key is absent.
4. **Candidates.** A level's candidates are:
   - its listed models, in list order, that are eligible; or, when it lists none,
   - the eligible models whose catalog tier equals the level's `tier`, in config order.

   If the level has no candidate, the other levels are tried in order of distance from the complexity, higher first on ties. If no level has one, every eligible model is ranked by the heuristic scorer and the rationale says so:

   `score = fit + w_headroom·headroom − w_load·active_runs − w_cost·cost + priority`

   - `fit` compares the complexity with the model tier.
   - Within a tier, a model loses 0.05 per step between the effort the complexity wants and its own effort. This only breaks ties. A model with no effort is not penalised.
   - `priority` is the harness priority from `router.priority`. Default `agy > opencode > codex > claude`.
   - Free models get a cost bonus.
5. **Pick.** Within the level, the first eligible model in list order wins. There are no priorities and no ties: the order the operator wrote is the answer. The rationale says `first in the level`, or `the only eligible choice of the level` when only one model of the level is eligible.
6. **Account selection.** Among the chosen model's harness's enabled accounts that are below their cap and whose pool is available, the order is: most headroom for the pool, then fewest active runs, then higher account `priority`, then least recently used, then name. `RouteResult.ranked_accounts` lists the accounts best first. The rationale ends with `account <name>: <why>`, where `why` names the criterion that decided it: `most headroom (N%)`, `fewest active runs (N)`, `higher priority`, `least recently used`, `the only usable account` or `name order`.
7. **Result.** `{choice_id, harness, account, model, effort, source: jev|heuristic|pinned, complexity, level, rationale, confidence, probabilities, usage{input_tokens, output_tokens, cost}, alternatives (up to 3), decider_model, decider_models, config_fingerprint, ranked_accounts}`. `choice_id` is the model ref.
   - `complexity` is the number from step 2, and `source` says where it came from.
   - `probabilities` are the decider's per-anchor probabilities, keyed `"0"` to `"4"`. They are empty without a decider.
   - `level` is the level the chosen model came from. It is null when the all-eligible fallback picked.
   - `alternatives` are the rest of the level in the same order, then the other eligible models. They carry no score.
   - `decider_model` is the model that answered (also when its answer was rejected) and `decider_models` the models in effect with their source. The result is stored as a `route_decision` event, whose data carries `agent`.
   - A pinned call keeps its pick. A pin names a model ref, or a harness, model or effort; a ref that no level lists still runs, as a synthetic candidate whose id is the ref. Its complexity comes from the heuristic and `level` is the level the complexity maps to.
   - `config_fingerprint` covers the levels, the policy and the instruction.

`route` previews only; it reserves nothing. `spawn_agent` with `harness: auto` runs the same procedure and reserves the cap slot in the same supervisor step. Task text is data and cannot change the eligible set.

### 8.4 Claude rank

Claude ranks lowest by default. The router picks a Claude model only when one of these holds:
- the call names it
- no other eligible model has an account with headroom

No level lists a Claude model by default, so Claude accounts are not used unless a level lists one.

### 8.5 Failover

On a quota, rate-limit or auth error during a run:
1. The (account, pool) is marked exhausted (6.3).
2. The run restarts on the next-ranked account of the same model. If none exists, it moves to the next eligible model.
3. The run keeps its run id. The UI shows each attempt as a segment on the run's lane.

Other non-zero exits are not retried. The run fails and the parent is told.

Failing on an unreachable decider (8.3 step 2) applies to explicit routing requests only: `route`, `spawn_agent` with `harness: auto`, `POST /route` and `route eval`. Recovery of a run that already exists never fails because the decider is down. A failover and the re-routing of a queued run route with the heuristic in that case, record a `route_decision` whose `fallback_reason` is `decider unreachable: <models>`, log a warning, and ask the decider at most once (primary model, then fallback) for that recovery.

### 8.6 Evaluation

`so route eval [--cases FILE] [--require-live] [--min-accuracy X] [--min-complexity-accuracy X]` replays labelled cases. It ships agent-dispatcher's English and Vietnamese cases (the tuning set) and keeps a separate held-out set, `crates/so-router/evals/holdout.jsonl`, that is never tuned on (`--cases` runs it). The held-out cases are same-distribution paraphrases: new wording and domains for the same kinds of task, not a different distribution, so its score is an optimistic estimate. A case may list a second expected choice with a written `reason`, and an `expected_complexity` range `[min, max]` (inclusive, on the anchor scale: trivial 0-12, simple 13-37, moderate 38-62, complex 63-87, expert 88-100); every shipped case has one. A `role` key in a case is ignored. Each case record carries the scored `complexity`, the `level` and `complexity_ok`, and the text report shows them as the CX and LEVEL columns. It reports accuracy, complexity accuracy (the share of cases with a range and a score that land inside it), eligible-choice compliance, fallback count, error count, source counts, the decider models in effect, p50/p95 latency and total cost. A decider that cannot be reached counts as an error, not a fallback. `expected_choices` lists model refs and is checked against the ref the router picks from your levels, so accuracy depends on how you set the levels and the order of their models; a missed case may need a different level rather than a different decider. Reports never include task text or credentials.

## 9. Communication and nesting

- **Messages.** A `messages` table holds `(id, session_id, from_run, to_run, kind, body, created_at, read_at)`. `from_run`/`to_run` are null for the orchestrator. Kinds: `message`, `progress`, `question`, `answer`, `nudge`, `result`.
- **Parent side.**
  - `send_message(run, text)`: delivered live when the harness supports live input (all four drivers do); otherwise queued for the child's next tool call.
  - `send_message` to a finished run resumes its native session with the message.
  - `read_messages()` returns unread messages for the caller.
  - `wait_agent(runs[], timeout)` returns when any listed run finishes or posts a `question`/`progress`, or when the timeout ends. The timeout is capped at 30 minutes (`so_core::MAX_WAIT`); `spawn_agent(wait: true)` returns after at most 30 minutes with the run's current state, and the run continues. While it waits, child events stream to the client as MCP progress notifications.
- **Child side.**
  - `report_progress(step, status, note?)`
  - `ask_parent(question, options?)`: blocks until an answer or `runs.ask_timeout` (default 30 min), then returns `timeout`.
  - `read_messages()`
- **Elicitation.** When an `ask_parent` question reaches the orchestrator and the client supports elicitation, `wait_agent` can surface it to the person. Otherwise the orchestrator answers with `send_message(kind: answer)`.
- **Fork.** `fork_agent(run, prompt)` starts a new run that resumes a copy of a finished run's native session, where the harness supports forking resume. Otherwise it returns an error that names the harness.

## 10. Custom agents

An agent is `AGENT.md` with YAML frontmatter, in the same format as Claude Code subagent files plus `harness` and `accounts`. It can sit in a folder with `skills/` and extra files. Search order:
1. `.so/agents/` (falling back to `.superorchestrator/agents/` when `.so/` is absent)
2. `~/.config/so/agents/`
3. `.claude/agents/`, read-only import

```yaml
---
name: pr-reviewer
description: Reviews a PR diff for correctness bugs.
harness: auto            # or codex | agy | opencode | claude
accounts: [codex-acc2]   # optional allow-list
model: gpt-6.1-sol
effort: high
tools: [Read, Grep, Bash]
disallowedTools: [Write]
skills: [gh-cli]
mcpServers: [github]
hooks: {}
memory: project          # user | project | local
maxTurns: 40
isolation: worktree
review: false
---
System prompt body…
```

`model:` takes a plain model name or a model ref (`harness/model[/effort]`, 8.2). A ref sets `harness`, `model` and `effort`; a `harness:` that names another harness is an error. Any profile can run on any model: `spawn_agent(agent: "worker", model: "codex/gpt-6.1-sol/high")` overrides the profile's model for one call.

**Materialisation at spawn**, in each harness's native format inside the run directory:
- Codex: `config.toml` overrides, `AGENTS.md` and `skills/`.
- OpenCode: `opencode.json` agent and permission entries.
- Claude: `--mcp-config` and `--append-system-prompt-file`.
- agy: `--json-schema`, the system addendum, and skills linked into the run workspace.

**Field mapping:**
- `tools` and `disallowedTools` map to each harness's controls where they exist. Codex has only sandbox and approval policy; agy has all-or-nothing. Gaps are listed by `agent show`, never faked.
- `memory` loads `MEMORY.md` from the scope into the instructions.
- `hooks` are passed through only to Claude and Codex.

**Starter agents**, installed by `init`: `worker`, `conductor`, `ui-ux-designer`, `pr-reviewer`, `issue-summarizer`. `worker` (`harness: auto`, no model pin) is the profile `route` and the decider use when none is named.

**CLI:** `agent create|list|show|edit|remove`.

## 11. Workflows

`run_workflow(name|script, args)` runs a JavaScript workflow in embedded QuickJS. Inline `script` requires an orchestrator (depth 0, no calling run); subagents may invoke saved workflows by `name` only from the user config directory. Project/run workflow directories are never searched for subagents. All step cwd options must canonicalise inside the workflow base, including when started at depth 0. A subagent-started workflow uses the calling run's worktree/cwd as its base. The API matches Claude Code workflow scripts:
- `agent(prompt, opts)`: opts are the spawn options from 7.2, so any harness can be used.
- `parallel([...])`: defaults to `isolation: worktree`. A failed agent gives `null`.
- `pipeline([...])`
- `phase(name, fn)`
- `log(msg)`
- `args`

Behaviour:
- **Resume.** Each `agent()` result is cached in `state.db`, keyed by a hash of the prompt, the options and the workflow name. Relaunching a workflow replays cached results and runs only the remaining steps.
- **Failover.** Usage-limit failover follows 8.5. If no account is available, the step waits until the earliest reset time.
- **Stalls.** `stallMs` restarts a stalled step up to 5 times.
- **Saved workflows.** Scripts in `~/.config/so/workflows/` and `.so/workflows/` (falling back to `.superorchestrator/workflows/`) can be run by name.
- **Step states.** `queued` (registered, waiting for one of the concurrent-agent slots), `running`, `waiting`, `stalled`, `succeeded`, `failed`, `cached` or `cancelled`. No step event is emitted for `queued`; a step's first event is `running`.
- **Progress.** `workflow_status(id)` and `so runs watch --workflow <id>`.
- **No input.** Workflows have no mid-run input from a person.

## 12. Events and timeline data

Every observable fact is appended to `events(id, session_id, run_id, ts, type, data_json)`. Event types:

- Lifecycle: `run_queued`, `run_started`, `state_changed{from,to}`, `run_finished{status, result_ref}`, `attempt_started{account}`, `failover{from,to,reason}`
- Routing: `route_decision{…}`
- Activity: `tool_call_started{name}`, `tool_call_finished{name, ok}`, `assistant_message{excerpt}`, `progress{step,status}`
- Messages: `message_sent{to, kind}`, `question_asked`, `question_answered`
- Usage: `usage{input_tokens, output_tokens, cost?, rate_limits?}`
- Join: `user_joined`, `user_left`, `join_command_issued`
- Stalls: `stall_detected`, `nudge_sent`, `escalated`
- Advisor: `advisor_requested{trigger, detail}`, `advisor_answered{advisor_run, chars}`, `advisor_failed{advisor_run?, reason}`
- Worktree and review: `worktree_created{path, branch}`, `worktree_removed`, `check_result{name, ok}`, `review_accepted`, `review_rejected`

Full transcripts are stored as files under `runs/<run_id>/transcript.jsonl`, in normalised form plus the raw harness lines. Events refer to them by offset.

## 13. MCP tools

**Orchestrator and subagents**, with depth limits:

| Tool | Purpose |
|---|---|
| `route` | Preview a route decision (8.3). Runs nothing. |
| `spawn_agent` | Start a run (7.2). Returns the run id, or the result when `wait: true`. |
| `wait_agent` | Wait on runs, with a timeout. Streams progress notifications. |
| `get_run` | State, result, branch, worktree, usage and the last key events; `diff: true` adds the run's changes (7.5); `verbose: true` returns the full record |
| `send_message` | Message a run. Resumes a finished run. |
| `read_messages` | Unread messages for the caller |
| `cancel_agent` | Cancel a run and its subtree |
| `accept_run`, `reject_run` | Review gate (7.5); `accept_run` with `merge: true` lands the branch |
| `fork_agent` | Fork a finished run (9) |
| `list_harnesses` | One short row per account and per choice, and the free models (13.1) |
| `list_machines` | One short row per Mesh Machine: name, description, status, load/cap, Held accounts (22.8) |
| `list_agents` | Custom agents |
| `run_workflow`, `workflow_status` | Workflows (11) |

**Subagents only:** `report_progress`, `ask_parent`.

### 13.1 Tool surface and reply shapes

Every orchestrator session pays for `tools/list` and for each reply, so both are kept short (`docs/plans/2026-10-23-token-tuning.md` has the measured sizes, from `cargo test -p so-supervisor --test token_report -- --nocapture`). Input schemas carry no defaults, format hints or `additionalProperties`; parameter descriptions appear only where the name and type do not say enough. The supervisor still validates every call.

The supervisor's replies stay complete, because the CLI and the web UI read them. The MCP bridge (`so-mcp`, `compact.rs`) projects what the orchestrator sees. In every projection a missing key means null, empty or false, timestamps are cut to seconds and ids are not repeated inside nested objects. The agent's own `result` is never altered.

| Tool | MCP reply |
|---|---|
| `spawn_agent`, `fork_agent` | `{run_id, state, report?, result?, result_truncated?, warnings?, error_kind?}`. With `wait`, `report` (pruned, `source` omitted when `child`) is set once the run finished or reached the review gate (`state: pending_review`) and `result` is omitted; when there is no report or `report.status` is `unknown`, `result` is cut at 600 characters (non-strings serialized then cut) with `result_truncated: true` when cut. |
| `wait_agent` | `{finished: [{run_id, name?, state, report?, result?, result_truncated?, error_kind?, branch?, failed_checks?, failover?, question?}], updates: [...], timed_out?}`. The bridge reads each finished run, so no `get_run` is needed to act; finished entries follow the same `report` / 600-character `result` rule (`verbose: true` includes the full `result` plus `report`); a run it cannot read is `{run_id, state: "unknown", error}`. An update is an event with its data flattened: `{run_id, type: "question", question, options?}` for a question, `{run_id, type: "progress", step?, status?}` for progress. |
| `get_run` | `{run_id, name?, state, harness, account, model?, report?, result?, result_truncated?, error_kind?, branch?, worktree?, parent_run?, usage?, finished_at?, question?, events?, diff?}`. `report` and `result` follow the same compact rule. `events` are the last 5 of the significant ones (failover, stall, nudge, escalation, questions, check results, review decisions, run end, progress; at most the last 2 progress events), plus the latest check result, failed-check gate, failover, escalation and stall even when older; each is `{ts, type, data}` with strings cut at 300 characters (2000 for a check result). `question` is set while the run waits. `diff` is `{base (10 characters), stat, patch, truncated?, error?}`; the branch is above. `verbose: true` returns the supervisor's full `RunView`. |
| `route` | `{choice_id (the model ref), harness, account, model, effort?, source, rationale, alternatives: [refs], ranked_accounts? (when more than one)}`. |
| `accept_run` | `{merged, branch?, merge_command?, note?}`. A refused merge is an error. |
| `list_harnesses` | `{accounts: [{name, harness, signed_in?, disabled?, load: "active/cap", headroom?, cooldown?, error?}], choices: [{id (the ref), harness, model, effort?, levels: [level names], free?, eligible?: false, why?}], free_models?: {opencode: [...]}}`. `headroom` is `status 5hN wkN` per pool (remaining percent; `pool:` prefix unless `default`), left out when unknown, as is `signed_in`. `cooldown` is the latest `until`. `levels` names the levels that list the model. A row is eligible when the router would take it; otherwise `eligible: false` and `why` is `no account`, `account disabled`, `at cap`, `cooldown`, `no headroom` or `not eligible` (the router found no usable account for a reason the view cannot name). A choice is `free` when the catalog entry says `cost = "free"`; a model the catalog does not list is free when its id ends in `-free` or `:free` (one rule, `so_core::model_name_is_free`, shared with the generated skill). `free_models` lists the free catalog models of each harness that has an enabled account (opencode; `models refresh` updates the catalog, which is cached by file time). The supervisor builds this view when `list_harnesses` is called with `{"brief": true}`, which the bridge always does; without it the reply is the full `HarnessesView`, whose `choices` are ref strings. |
| `read_messages` | `{messages: [{from_run, kind, body, created_at}]}`. |
| `run_workflow` | `{id, state, result?, error?}`. |
| `workflow_status` | `{id, name, state, result?, error?, started_at, finished_at?, steps: [{name, state, run_id?, phase?}]}`, steps in start order. A step state is `queued`, `running`, `waiting`, `stalled`, `succeeded`, `failed`, `cached` or `cancelled`. |

`spawn_agent` accepts `model` (a name or a model ref) to pin a model, so an orchestrator can pick one of `free_models` for a simple task.

Long tools (`spawn_agent` with `wait`, `wait_agent`, `run_workflow`) are MCP tasks when the client declares the tasks extension. Progress goes to the task's status message, and `tasks/cancel` stops the wait without cancelling the runs. Otherwise the tools block, with progress notifications.

### 13.2 Supervisor socket methods for local clients

The socket provides the methods in section 13 with full replies, plus `hello`, `status`, `cancel_workflow`, `join_run`, `ui_start`, `decider_get`, `decider_set`, `decider_test`, and the methods below. They are deliberately omitted from `so-mcp` to keep `tools/list` short ([ADR-0019](docs/adr/0019-socket-list-runs-and-subscribe.md), [ADR-0020](docs/adr/0020-operator-connection-and-account-rpcs.md)). See section 20 for connection permissions.

| Socket method | Parameters, result and visibility |
|---|---|
| `list_runs` | Keyset-paginated (`(created_at DESC, id DESC)`, default 50, max 500) compact `RunSummary` query with `states`, `session`, `repo` (`worktree_repo` or `cwd` at/under normalised path), `parent_run`, `since` and `cursor` filters. Never returns tokens, results or full prompts (`title` is a <=200-char redacted excerpt). Allowed on `inspect` (all runs), session connections (own session; another `session` filter returns an empty page), and run callers (self and descendants). |
| `subscribe` | Opens a **Subscription** (`{runs?, types?}` -> `{subscription_id}`) backed by the `RunManager` event bus, pushing `subscription/event {subscription_id, seq, event}` (data redacted) and `subscription/lagged {subscription_id, dropped}` notifications without blocking the writer or occupying an in-flight request slot. Capped at 16 per connection. Visibility: `inspect` (all sessions), session connection (own session), run caller (self and descendants, including newly spawned descendants). |
| `unsubscribe` | Ends an active `{subscription_id}` on the current connection (`{ok: true}`). |
| `account_list` | `{}` → `{accounts}`. Each row has the same details as the full `list_harnesses` account row, including sign-in state, whether enabled, cap, active runs, headroom and cooldowns. |
| `account_add` | `{name, harness, home?, cap?, priority?, pools?}` → account row. Creates the credential home, account and wrapper. |
| `account_enable`, `account_disable` | `{name}` → updated account row. |
| `account_flag` | `{name, pool?, until?, clear?, reason?}` → updated account row. Supply an RFC 3339 timestamp or positive duration such as `2h` in `until`, or set `clear: true`. Omit `pool` to apply to all of the account's pools. |
| `account_remove` | `{name, purge?}` → `{removed: true}`. Set `purge: true` to delete the credential home. Cancel a running login before removing its account. |
| `account_login_start` | `{name}` → `{login_id, mode, command, note?, url?}`. In `running` mode the supervisor starts the harness process with null stdin and briefly waits for a sign-in URL. In `manual` mode the client presents the command for the user to run in a terminal. |
| `account_login_poll` | `{login_id}` → `{login_id, mode, state, exit_code?, output_tail, url?, signed_in?}`. State is `running`, `succeeded`, `failed`, `cancelled` or `expired`. Manual sign-in stays `running` until the auth file is detected. The output tail is redacted and limited to 4 KiB. |
| `account_login_cancel` | `{login_id}` → the login status after cancellation. If a process was started, the supervisor kills its process group. |

A login expires after 15 minutes. One login per account may be in progress at a time. Finished statuses are kept for about 10 minutes while the supervisor is running. Account mutations refresh the installed skill. These account methods are available over the socket only.

## 14. Web UI

`so ui` serves at `127.0.0.1:7878` (`ui.bind`, `ui.port`). Every bind requires token authentication, including loopback. Without `--token` or `ui.token`, the supervisor generates a 256-bit OS-random token and reuses it from an owner-only `ui-token` file in the config directory. The CLI obtains a fresh, single-use 60-second login code over the private supervisor socket. Its URL carries that code in a fragment, which the browser removes before exchanging it for the existing HttpOnly cookie; the long-lived token never enters the URL. Credential homes and auth files are never served.

**Pages:**
- **Dashboard.**
  - Accounts table: harness, signed-in state, 5 h and weekly headroom bars per pool, reset times, cooldowns with their end time and time left, active runs against the cap.
  - Global cap usage.
  - Live runs.
  - Recent escalations.
  - Cost and tokens per day.
- **Sessions.** A list of sessions (orchestrator and interactive) with start time, orchestrator, run count, status and cost. Filters: active, escalated, failed.
- **Runs.** Live run tree (`/runs`) grouped by workspace folder (root run's `cwd`), nesting parent-to-child runs with state, harness/account/model, level, age, and cost/tokens. Expanding a run shows `RunReport` checkpoints (met/unmet and evidence, when present), blockers, latest progress, check results, PR link, and timeline link; updates live over SSE with active-only and folder filters.
- **Session timeline.** A Gantt chart with one lane per run, nested under its parent. The orchestrator is the top lane.
  - Each lane shows coloured state segments, failover attempts, tool-call ticks, message arrows between lanes, and stall and escalation markers.
  - Clicking a lane opens the run panel: brief, route decision with probabilities and rationale, events, transcript, final result, worktree and branch, join command, and actions (send message, cancel, accept, reject).
  - The view updates live over SSE.
- **Accounts.** Add (with a login flow), import, edit cap, priority and pools, enable or disable, flag cooldown (shown with its end time), remove.
  - Login runs `codex login --device-auth` where available and shows the URL and code. For other harnesses, the page shows the command to run, then polls the sign-in check.
- **Levels.** Edit levels (models in preference order, min, max and tier), the routing instruction, run a route preview, view the decision log, and see the model catalog with a refresh. The nav label is "Levels"; the page is at `/routing`.
- **Agents.** List, view and edit agent files.
- **Workflows.** Saved workflows, runs and step status.
- **Settings.** `config.toml` fields, notifications, worktree defaults, the UI and a System tab (doctor, worktrees), and a **Decider** tab for `[router.jev]` and `[router.policy]` (see Decider settings below). The key value is never shown.

**Decider settings.** One supervisor service, `so_supervisor::services::decider`, reads, changes and tests the decider; neither UI validates or writes config itself.
- `GET /api/v1/decider` returns the on-disk values (`endpoint`, `model`, `fallback_model`, `on_unreachable`, `timeout`, `min_confidence`, `min_margin`), the `effective` models with their sources, `env_overrides` (each environment variable that is set and shadows a field: variable, field and value; for the key variable, the name only), `key` (`source` `env`, `file` or `unset`, the `name` of the variable or file, and `masked`, which is `…` plus at most the last four characters), `suggestions` (the default model and fallback model) and `restart_required`. OpenRouter has no list of decision-capable models, so the model fields are free text with the defaults as suggestions.
- `PATCH /api/v1/decider` takes any of those fields plus `key`, one of `{"env": "<VAR>"}`, `{"file": "<path>"}` or `{"paste": "<secret>"}`. Every field is validated (endpoint passes `endpoint_allowed`; model non-empty without whitespace; fallback empty, `none` or a model id; `on_unreachable` `error` or `heuristic`; timeout 1 s to 120 s; confidence and margin 0.0 to 1.0; variable names `[A-Z_][A-Z0-9_]*`), and nothing is written when one fails: the call returns HTTP 422 with a message that names the field (RPC `INVALID_PARAMS`), and internal errors return 500. Writes go through `Config::set_many_in_file`. A pasted key is written to `<config dir>/decider.env` as `<key_env>=<secret>` with mode 0600 (created with that mode, atomically) and `router.jev.key_file` is set to it; the file is rolled back if the config write fails. The key never appears in a response, in `GET /api/v1/config`, in logs or in events ([ADR-0012](docs/adr/0012-supervisor-writes-decider-key-file.md)). The environment still wins: `SO_ROUTER_MODEL`, `SO_ROUTER_FALLBACK_MODEL`, and the `key_env` variable over `key_file`, and the view reports each.
- `POST /api/v1/decider/test` runs the decider on a sample (or a supplied prompt) with the on-disk config and resolved key, so it works before a restart, and returns `complexity`, `level`, `confidence`, `model` and `latency_ms`, or `error`.
- The socket RPC methods `decider_get`, `decider_set` and `decider_test` (same payloads, inspect connections only) serve the TUI.

**API:** The JSON API under `/api/v1` mirrors the CLI. `/api/v1/stream` is SSE for events. The frontend uses only this API.

`GET /api/v1/runs?limit=n` (default 200, max 500, newest first, always includes active runs) returns `Page<RunViewPublic>`. `RunViewPublic` includes optional `level` from the newest `route_decision` event.

`GET /api/v1/routing/insights` returns per-level routing history analysis, suggestions and unassigned models (8.2.1).

## 15. CLI

`so` with no arguments on a terminal opens the terminal UI (`tui`, below); without a terminal it prints the help. Every action in it is also a subcommand:

```
setup [--codex N] [--claude N] [--opencode N] [--agy N] [--no-login] [--no-install] [--no-claude-md]
      [--orchestrator claude|codex] [--reserve NAME]... [--dry-run] [--no-agents-md]
                          first-run guide: init, detect harnesses, offer account import --scan,
                          add N accounts per harness, sign in, install, doctor summary
init                      create config dir, seed config, levels, catalog, starter agents
install                   register the MCP server with Claude Code (claude mcp add) and other harnesses, install skills
uninstall
doctor                    binaries on PATH, versions, bwrap, sign-ins, socket, db, UI port
status                    accounts and headroom, active runs, supervisor state
monitor [--session ID] [--client-pid PID] [--cwd DIR] [--window MINUTES]
                          one snapshot for the monitor mod: supervisor health, per-account
                          headroom and the state timeline of the matched session's runs
account add [--name N] [--count K] [--login]|import|login|list|remove|enable|disable|flag|move
invite [--json]           create a Mesh Invite: a code (same LAN) and a link (any network) (22.2)
join <code|link> [--name N]
                          join the Mesh of the inviting Machine
disconnect <name> [--yes] remove a Machine from the Mesh everywhere
machines [--json]         list Mesh members with status and load
machine set <name> cap|priority|enabled|description <value>
agent create|list|show|edit|remove
models refresh|list
levels suggest [--json] [--apply ID]
route "<task>" [--model REF] [--agent NAME] [--explain]
route eval [...]
runs list|show|watch|cancel
join <run> [--exec]
tui                       full-screen terminal UI: dashboard, sessions, runs, accounts, usage, levels, models, settings, setup
worktrees list|prune
workflow run|list|status
config get|set|edit
ui [--bind ADDR] [--port N] [--token T] [--install-service]
daemon [--foreground]
exec <account> -- <args>
mcp
hook session-start|stop    hidden: harness-neutral hook handlers (19.3)
migrate [--apply]
```

`tui` (also the bare command on a terminal) is a ratatui UI with nine tabs, numbered `1` to `9`, in the order of the web UI where the feature is the same: Dashboard (setup checklist with the fix for each missing item, account and run counts, recent runs; called Overview before), Sessions (sessions newest first, a session's runs, and run detail with events and transcript), Runs (recent runs from the store refreshed every 2 s, a detail pane with the diff of a run waiting for review, cancel, open session (`o`), accept (`a` accepts and merges a run with a worktree, `A` only accepts) and reject), Accounts (add, sign in (claude and agy in a session of their wrapper), enable or disable, flag a cooldown, remove with a typed-name confirmation, import scan), Usage (5 h and weekly headroom bars per account and pool with reset times, cooldowns inline on each account and pool row ("cooldown until X (in Y)"), a 14-day daily usage sparkline from the `GET /api/v1/usage/daily` data), Levels (edit levels and model refs), Models (the catalog per harness, `r` refreshes it), Settings (the decider form, `t` runs Test decider, and a read-only summary of the rest of the config) and Setup (the `setup` steps one at a time with live status, plus `install` and `doctor`). The Settings tab calls the supervisor's `decider_get`, `decider_set` and `decider_test` RPC methods (inspect connections only; run connections get an error) and does no validation or writing itself. A pasted key is masked in the input and never shown again (14, Decider settings). Titles are compact at 80 columns. The web UI and the TUI differ in some features by design or for now; `docs/guide/parity.md` is the feature map. `?` opens help, `Tab` and `1` to `9` switch tabs, `j`/`k`/`g`/`G` or the arrow keys move, `q` or `Esc` quits from the top level. It calls the same library functions as the commands above and adds no business logic. Sign-in and join hand the terminal to the child process and restore it afterwards. The diff, cancel, open session, accept, reject and the decider calls use the supervisor socket and never start it; when it is not running they report that. It honors `NO_COLOR`, needs at least 60x16, redraws on resize and restores the terminal on every exit path. Without a terminal `tui` exits 2.

`setup` is the first command a new user runs and is idempotent. It runs `init` (silent when nothing is created), prints the installed harnesses, offers the `account import --scan` results, asks for each installed harness how many accounts to add (default 0, or 1 when the harness has no account or importable login; claude defaults to 0, unless `--orchestrator codex`, because no level lists a Claude model by default so auto routing does not use Claude accounts, 8.2), signs in to the new accounts on a terminal (otherwise prints the commands), runs `install`, and prints a short `doctor` summary. `--yes` takes the defaults, `--codex N --claude N --opencode N --agy N` set the counts, `--no-login` and `--no-install` skip those steps, and `--no-claude-md` is passed to `install`. Accounts that are still signed out, new or from an earlier run, are offered a sign-in on a terminal and get their `account login` command printed otherwise. A run that adds nothing prints which accounts are already set up. A harness whose count was asked for but whose binary is not on `PATH` fails the run (exit 1) after the other steps. Ctrl-C at a prompt exits 130. `setup --yes --json` prints one summary object (`ok`, `created`, `imported`, `installed`, `signed_in_needed`, `doctor`). Without a terminal and without `--yes` it prints the plan and exits 0. Counts that are not asked are never added twice, so a second run changes nothing. On macOS only one agy account is added (ADR-0005).

`setup --orchestrator claude|codex` names the harness the person orchestrates from; without it nothing is reserved and the defaults above apply. `--reserve NAME` (repeatable) names the accounts to put in `orchestrator.reserved_accounts`; each must be an account that exists after the account steps (existing, imported or created by this setup), otherwise setup fails with "account NAME does not exist". Defaults for `codex`: 2 Codex accounts when `codex` is installed and there is no account or importable login (one reserved, one for subagents), 1 Claude account when `claude` is installed and there is none; the reserved account is the Codex account whose home is `$CODEX_HOME` or `~/.codex`, else the first Codex account by name. Defaults for `claude`: 0 Claude accounts, and the first Claude account, if any, is reserved. `--reserve` overrides the choice. `--no-agents-md` is passed to `install`. Writes are idempotent. `--dry-run` prints the plan, including `orchestrator` and `reserve`, and writes nothing.

`account add <harness>` without `--name` names the account `<harness>-<n>` with the lowest free `n` from 1; a name is skipped when the account exists or when it would shadow a command on `PATH`. `--count K` creates K accounts; `--name` with `--count` above 1 is a usage error (exit 2). `--login` signs in to each new account in turn on a terminal, and prints the commands otherwise. With `--json` the result lists every created account under `accounts`.

`monitor` prints one snapshot for the Claude Code monitor mod, which polls every two seconds. It matches at most one session: `--session` takes an id or a unique prefix of any session, `--client-pid` a Claude Code process id (the session whose MCP bridge it opened), and `--cwd` a working directory. `--session` wins over `--client-pid`, which wins over `--cwd`; without any of them the snapshot has no session and no runs. It reports the supervisor's health without starting it, the headroom and per-pool cooldown of every account and pool, and the runs of the matched session over the last `--window` minutes (5 to 1440, default 60). Runs come parent first, then by creation time, at most 50 with active runs kept first. A run's segments are its non-terminal states clipped to the window; the last one stays open while the run is active and ends at `finished_at` when it is not, and the run's `state` carries the terminal word. Marks are questions, nudges, escalations, failovers, failed checks and review decisions inside the window. With `--json` every key is present and an unknown value is `null`. The command always prints a snapshot: an account file it cannot read empties the accounts block and prints one `warning:` line on stderr instead of failing.

`exec`, `daemon` and `mcp` are internal (wrappers, the supervisor and MCP clients start them): they work but are hidden from `--help`, which ends with "Get started: so setup".

## 16. Configuration

```
~/.config/so/
  config.toml        defaults, limits, router, usage, worktrees, ui, notifications
  models.toml        model catalog
  accounts/<name>.toml
  machines/<name>.toml   Mesh membership (22.2), generated from the Mesh log starting in US-03
  mesh/secret.key        Machine identity (22.1)
  mesh/invites.toml      Invite digests, expiry and use state (22.2)
  agents/<name>/AGENT.md
  workflows/<name>.js
  state.db
  runs/<run_id>/     transcript.jsonl, mcp.json, system.md, materialised agent files
  logs/              supervisor.log (rotated)
  wrappers.bak/
  legacy-backup/<ts>/
```

```toml
[limits]
global_cap = 16
max_children = 8

[runs]
stall_ms = 300000
ask_timeout = "30m"

[usage]
probe_ttl = "5m"
low_pct = 15
default_cooldown = "5h"

[router]
priority = ["agy", "opencode", "codex", "claude"]
weights = { headroom = 1.0, load = 0.5, cost = 0.3 }
instruction = "Rate the complexity of task_content against the ordered criteria…"
# [[router.levels]]                 # optional; defaults: low 0-37 (fast), mid 38-62 (mid), high 63-100 (high)
# name = "complex"
# min = 63
# max = 87
# models = ["codex/gpt-6.1-sol/high", "agy/claude-sonnet-5-5-high/high"]   # preference order

[router.jev]
endpoint = "https://openrouter.ai/api/alpha/decisions"
model = "typesafe/jev-1.14"      # any OpenRouter model id; env SO_ROUTER_MODEL
fallback_model = "typesafe/jev-1.13"          # env SO_ROUTER_FALLBACK_MODEL; "none" disables
on_unreachable = "error"                        # or "heuristic" to degrade
key_env = "OPENROUTER_API_KEY"
key_file = "~/dev/jev_skill_selector/.env"   # optional dotenv
timeout = "20s"

[router.policy]
min_confidence = 0.45
min_margin = 0.15                       # deprecated, ignored

[worktrees]
dir = "{repo_parent}/{repo}-worktrees"
branch_prefix = "so/"
keep_target_dirs = false                # keep per-run cargo target dirs from .cargo/config.toml

[disk]
warn_free_gb = 10                       # doctor warns below this free GiB on data dir
min_free_gb = 2                         # doctor fails and spawn refuses below this free GiB

[accounts]
wrapper_dir = "~/.local/bin"

[ui]
bind = "127.0.0.1"
port = 7878

[supervisor]
idle_exit = "10m"

[orchestrator]
reserved_accounts = []                  # account names kept for the orchestrator (8.3)

[review]
check_attempts = 2                      # failed check retries before marking blocked (0 = never)
ci_wait_secs = 1800                     # max seconds to wait while CI checks are pending/empty
summary_cap = 1500                      # rendered CI failure summary cap in characters

[review.clairic]
enabled = true
key_file = "~/.config/so/cloudflare.env"   # CLOUDFLARE_ACCOUNT_ID, CLOUDFLARE_API_TOKEN
endpoint = "https://api.cloudflare.com/client/v4"
model = "clairic-flash"
timeout_ms = 8000
min_confidence = 0.7
max_log_bytes = 24000

[notifications]
discord_webhook_env = "SO_DISCORD_WEBHOOK"
desktop = true
on = ["escalated", "question_waiting_10m", "session_finished", "account_exhausted"]
```

Environment variables: `SO_CONFIG_DIR`, `SO_RUN_ID`, `SO_RUN_TOKEN`, `SO_SOCKET`, `SO_LOG`, `SO_ROUTER_MODEL`, `SO_ROUTER_FALLBACK_MODEL` (with `SUPERORCHESTRATOR_*` fallback).

The default `min_confidence` (0.45) was tuned on 2026-10-23 against `jev-1.14-20261014` (`~typesafe/jev-latest`) for the earlier decider, which picked a choice and was gated by `min_margin` too. That tuning does not carry over to complexity scoring: the decider now answers a score, and `min_margin` is ignored. Re-run `route eval --require-live` with your levels and routing instruction, and adjust `min_confidence` from those results. The default model uses a fixed Jev release. Set `SO_ROUTER_MODEL=~typesafe/jev-latest` to track new Jev releases.

## 17. Data model (SQLite)

| Table | Key columns |
|---|---|
| `sessions` | id, kind (`orchestrator`, `interactive`), client name, cwd, account (interactive), pid, started_at, ended_at, status |
| `runs` | id, session_id, parent_run_id, depth, name, agent, choice_id, harness, account, model, effort, cwd, worktree_path, branch, native_session_id, state, review, output_schema, result_json, error_kind, created_at, started_at, finished_at |
| `attempts` | id, run_id, account, started_at, ended_at, outcome |
| `events` | id, session_id, run_id, ts, type, data_json (indexed by session_id, ts) |
| `messages` | as in section 9 |
| `run_meta` | run_id, checks_json (review checks), rpc_token_hash (SHA-256 run identity proof, excluded from public rows and views), fork_from (native session a fork resumes), resume_prompt (set while a finished run waits in `queued` to be resumed). No foreign key: written before the run row. `worktrees prune` clears launch/review metadata while preserving the run identity hash. |
| `headroom` | account, pool, five_hour_remaining_pct, five_hour_resets_at, weekly_remaining_pct, weekly_resets_at, status, source, observed_at |
| `ledger` | account, pool, run_id, ts, input_tokens, output_tokens, cost |
| `flags` | account, pool, until, reason |
| `workflow_cache` | key_hash, workflow, result_json, created_at |
| `workflow_runs` | id, name, session_id, owner_run_id, state, args_json, started_at, finished_at |
| `workflow_steps` | id, workflow_run_id, step_index, phase, prompt_hash, run_id, state, started_at, finished_at |

Mesh tables and columns are listed in 22.8.

Migrations are embedded and run on open. Each table has a schema version.

## 18. Notifications

The supervisor sends notifications for the events listed in `notifications.on`, through a Discord webhook (URL taken from the env var named in config) and the desktop (`notify-send` on Linux, `osascript` on macOS). Notifications are rate limited to one per run per event type every 10 minutes.

## 19. Shipped skill and migration

### 19.1 Skill

`install` writes three skills, each to `~/.claude/skills/<name>/` and `~/.agents/skills/<name>/`, carrying the `<!-- so:managed -->` marker. It removes older managed `superorchestrator` / `superorchestrator-cli` / `use-superorchestrator-mcp` / `superorchestrator-config` skill directories when their `SKILL.md` carries the marker. `uninstall` removes the managed skills (marker-checked).

`so-cli` is static text: a guide to the command line for people and agents (setup, accounts, `status`, `doctor`, runs, `join`, `ui`, workflows, `route`, config and where troubleshooting is documented).

`use-so-mcp` is regenerated whenever accounts, levels or agents change (a refresh also writes the CLI skill when it is missing). It explains:
- the accounts, levels and models that exist
- when to call `route` versus `spawn_agent`
- how to write a task brief with acceptance criteria and out-of-scope items
- how to wait, message and review runs
- how a subagent talks to its parent
- how to check `so status`

`install` also adds a short managed block to `~/.claude/CLAUDE.md` (created if missing) between `<!-- so:begin -->` and `<!-- so:end -->` (replacing any legacy `<!-- superorchestrator:begin -->` block). It says to delegate implementation through SO, to load `use-so-mcp` before the first delegation, and to use `so-cli` for accounts, status and runs. Re-installing replaces the block in place, text outside it is never touched, `--no-claude-md` skips it, and `uninstall` removes only the block. The edit goes through the same backup, atomic write and `--dry-run` path as the other files.

`install` also writes a managed block to `$CODEX_HOME/AGENTS.md` (default `~/.codex/AGENTS.md`) and to the `AGENTS.md` of each Codex account home, with the same markers, rules and opt-out (`--no-agents-md`, also on `setup`) as the `CLAUDE.md` block; `uninstall` removes it and symlinked files are edited through the link. The text is harness-neutral (reserved accounts, `harness: auto`); the `AGENTS.md` version adds that the orchestrator should use `spawn_agent(wait: false)` and then `wait_agent` with `timeout_ms` of at most 30 minutes. Codex reads `AGENTS.override.md` instead when it is present and not empty. The three skills are harness-neutral with Codex notes; `runs show <run>` prints a `join:` line (`get_run` returns `join_command`); for a Codex run it is `<account-name> resume <native session id>` through the account's wrapper, so the right credential home is used, and `join <run> [--exec]` runs it. A bare `codex resume <id>` uses the default `CODEX_HOME` and may not find the session.

`install` also runs `claude mcp add so -- so mcp` (and removes any legacy `superorchestrator` MCP entry). It adds the same MCP entry to the Codex, OpenCode and agy configs (replacing legacy managed `superorchestrator` entries), without touching unrelated entries, and writes a backup of every file it changes. The Codex entries (`[mcp_servers.so]` in `~/.codex/config.toml` and each Codex account's `config.toml`) also set `startup_timeout_sec = 30`, `tool_timeout_sec = 1860` and `env_vars = ["XDG_RUNTIME_DIR"]`. Codex defaults to 10 s and 60 s, and starts MCP servers with a scrubbed environment, so without `XDG_RUNTIME_DIR` the server cannot find the supervisor socket. 1860 s covers the 30 minute wait cap.

### 19.2 Cutover (`migrate`)

`so migrate` replaces the old tooling once M3 is done. It shows a dry run by default; `--apply` executes:

1. Back up everything it touches to `legacy-backup/<ts>/`.
2. `account import --scan` the existing accounts:
   - `codex-acc1` → `~/.codex`
   - `codex-acc2..5` → `~/.codex-accN`
   - `agy-acc1..5` → `~/.agent-farm/profiles/agy_worker_N/.gemini`
   - the opencode and claude defaults

   Then rewrite their wrappers.
3. Import cooldowns from `~/.local/state/coding-agent/.state/*/*.meta` as flags.
4. Remove:
   - `~/.claude/orchestrator/`
   - `~/.claude/orchestrator-state*.json`
   - `~/.claude/skills/coding-agent-management/`
   - `~/.local/bin/check-account-usage`
   - `~/.local/bin/add-agy-worker`
   - the `jev-router-mcp` entries in the Codex, agy and OpenCode configs
5. Rewrite the delegation rules in `~/.claude/CLAUDE.md`: implementation is delegated through the SO MCP tools and skill, not the `orchestrate` skill. Other lines are left unchanged. A diff is shown first.

### 19.3 Codex plugin and hooks

The Codex plugin is in `plugin-codex/`, separate from the Claude Code `plugin/`: Codex always parses the default `hooks/hooks.json`, which in `plugin/` is the Claude Code mod module list (ADR-0008). It holds `.codex-plugin/plugin.json`, `.mcp.json` (with the timeouts and `env_vars` above), `hooks/hooks.json` and generated `skills/` copies, which `crates/so/tests/plugin.rs` keeps in step with the shipped skills. The repository marketplace is `.agents/plugins/marketplace.json` (marketplace `so`, plugin source `./plugin-codex`). It installs with `codex plugin marketplace add datamonsterr/so` and `codex plugin add so@so`, and is toggled by `[plugins."so@so"] enabled`. An `[mcp_servers.so]` entry in `config.toml` takes precedence over the plugin's server of the same name.

`so hook session-start|stop` is a hidden subcommand that reads the hook input and prints harness-neutral JSON; Claude Code and Codex accept the same shapes. `session-start` adds context that lists runs in the same git repository (same git common dir) that wait at the review gate (`pending_review`) or have an open question. `stop` prints a `systemMessage` warning when runs wait at the review gate and never blocks. Both are silent when nothing waits or the supervisor is down, finish within about 2 s, and read the store read-only. Codex requires the person to trust non-managed hooks through `/hooks`.

## 20. Security

- **Credentials.** Never printed, logged, copied into prompts, served by the UI, or committed. Probes and sign-in checks test only that auth files exist. The supervisor log redacts tokens matching known key patterns.
- **Socket and UI.**
  - The Unix socket is created with mode `0600` in a user-only directory.
  - The Windows named pipe has a protected discretionary ACL granting access only to the current user SID, and it rejects remote clients. The first instance requires an unused pipe name. Before sending RPC traffic, the client checks that the pipe owner matches its user SID.
  - The UI binds to loopback by default. Every bind requires a token; an owner-only persisted token is generated when none is configured.
  - Codex app-server websockets bind to `127.0.0.1` with a per-run token.
  - `opencode serve` uses a per-run password.
- **RPC sessions and run ownership.** Session-bearing connections may read or control only runs and workflows in their own session. Cross-session denial returns the same not-found code and message as a missing run or workflow, without revealing its existence (for `list_runs`, a `session` filter naming another session returns an empty page). Workflows record their initiating run; a run caller can inspect or cancel only workflows owned by its subtree, and cannot act on orchestrator or legacy workflows without a recorded run owner. A run caller may read, wait on, join, review, cancel or subscribe to only itself and descendants (including `list_runs` and `subscribe` without an explicit run list); `fork_agent` retains its direct-parent restriction. It may message itself, descendants, its parent and other ancestors. Siblings are refused. `read_messages` reads only the caller's inbox; `ask_parent` and `report_progress` address the caller's parent. Depth-0 orchestrator connections retain access to their session's runs.
- **Run identity.** At spawn the supervisor generates a random 256-bit token, stores its SHA-256 hash in `run_meta` and keeps the token in `runs/<run_id>/rpc-token` (0600, directory 0700) for resume and supervisor restart. The run's MCP server environment carries it alongside the run id. `hello` compares hashes in constant time. Issuance writes a private `rpc-token.tmp` and atomically renames it before storing the hash, so a crash before the store write can be recovered. Every launch ensures a token has been issued, including legacy queued first starts and failover attempts. Each resumed process receives a fresh token; child-cap spawn retries reuse the issued token. Failed token writes or renames remove the temporary file best-effort. Tokens are excluded from public run views, results, events and debug output.
- **Local operator boundary.** The endpoint is per UID on Unix and per user SID on Windows. An Inspect connection opens no Session and may read runs (`get_run`, `list_runs`), follow live events (`subscribe`, `unsubscribe`), wait, cancel or join any Run, and inspect or cancel workflows. It can call `status`, `route`, `list_harnesses`, `list_agents`, `account_list`, `ui_start` and the decider settings methods. An Operator connection adds `accept_run` (including merge), `reject_run` and `send_message` to any Run, plus account mutations and the account login methods. The operator's run controls execute in the Run's own Session and record `actor: "operator"`. Calls to spawn, fork, start a workflow, ask a parent or report progress remain restricted to eligible Session connections.
  - To open an Operator connection, the client sends `operator_token` in `hello` with `inspect: true` and no `run_id`. The supervisor rejects a wrong token. A successful reply adds `operator: true`. A Run identity still requires its own token.
  - The supervisor generates 256 random bits, atomically saves them as hex in `<config dir>/operator/operator-token` (0600 in a 0700 directory), holds only the SHA-256 hash and compares it in constant time. The token stays out of the run environment, logs, events, results and Debug output.
  - The boundary keeps cooperative MCP sessions and Run identities from escalating through the protocol. Processes and subagents with the same UID (or SID on Windows) and shell access can read the token file.
- **Task text.** Task text is passed to children as argv elements or JSON, never through a shell string. It cannot change routing eligibility.
- **Permissions.** Children run with full permissions, so worktree isolation is the default. `isolation: none` must be set explicitly per call or per agent.
- **Destructive commands.** `account remove`, `worktrees prune`, `migrate --apply` and `disconnect` ask for confirmation unless `--yes` is passed.
- **Mesh.** See 22.9.

## 21. Testing

- **Unit tests:** routing score, Jev response validation and gate, event normalisation per harness, account environment building, agent materialisation, worktree naming, config parsing.
- **Driver tests** use recorded fixtures (codex app-server JSON-RPC transcripts, opencode SSE, claude and agy stream-json) and fake harness binaries that replay them. They cover live messages, cancel, resume, quota errors and failover.
- **Store tests** use a temporary `state.db` and include a crash and reconcile of the supervisor.
- **Mesh tests** use `so-testkit`'s `MeshHarness`: supervisors with separate homes and real iroh endpoints on loopback with `mesh.relay = none`. US-01 passes direct loopback addresses in the Invite exchange. US-10 adds the manual smoke test for LAN, relay and cross-network joins.
- **MCP tests** drive `so mcp` over stdio with an rmcp client: tools, tasks, progress, depth and cap errors.
- **UI tests:** API contract tests in Rust and component tests for the timeline in the frontend.
- **CI:** GitHub Actions on Ubuntu, Arch (container) and macOS, running `cargo test`, `cargo clippy -D warnings`, `cargo fmt --check` and the frontend build. Windows CI checks all supervisor targets and runs the named pipe transport tests. CI never logs in to real accounts.
- **Manual smoke** (`scripts/smoke.sh`): on a real machine, one task per harness and account, a live join for codex and opencode, nested spawn, failover by flagging an account, and `route eval --require-live`.

## 22. Mesh

A Mesh joins several Linux machines, each running its own supervisor, so that any one of them can dispatch runs to the others, move account logins between them and show all of them in one UI. Decisions: [ADR-0022](docs/adr/0022-mesh-of-machines-over-iroh.md), [ADR-0023](docs/adr/0023-account-logins-move-under-a-lease.md), [ADR-0024](docs/adr/0024-machine-routing-layer.md), [ADR-0025](docs/adr/0025-mesh-latency-and-consistency.md). macOS and Windows Machines are out of scope.

### 22.1 Identity and transport

- **Machine identity.**
  - Each Machine has an ed25519 secret key in `<config dir>/mesh/secret.key` (0600 in a 0700 directory), created on first use. Its public key is the Machine's **endpoint id** and `machine_id`.
  - `machine.name` defaults to the hostname. Machine names match `^[a-z][a-z0-9-]{0,31}$`. The default is lowercased, characters outside the rule become `-`, and the result is made to fit the rule.
- **Transport.** It uses iroh 1.x QUIC with ALPN `so/peer/1`. The supervisor runs the endpoint while `mesh.enabled` is true. Joining or inviting sets it to true.
  - **Address lookup:** mDNS on the LAN, plus iroh DNS lookup unless `mesh.relay = "none"`.
  - **Relay** (`mesh.relay`): `default` uses n0's public relays; a URL names a relay the person runs; `none` uses relay-free direct connections.
- **Peer channel.**
  - One QUIC connection to each member, kept open, with one bidirectional stream per call.
  - Frames are the supervisor socket's JSON-RPC.
  - After a dropped connection a known member reconnects with backoff from 1 s to 30 s. When simultaneous dials open two channels, the channel initiated by the lower endpoint id takes precedence.
  - The endpoint refuses connections from endpoint ids that are not members, apart from the other side of a live Invite.
- **Peer connection.** A Peer channel opens a connection of the Peer connection kind on the receiving supervisor. It can make every call an Operator connection can (SPEC 20), plus the `mesh_*`, `peer_*` and `account_release`/`account_accept`/`account_abort` methods.
- **Handshake.** The first call is `peer_hello {proto, so_version, endpoint_id, name}`. A different major `proto` is refused with `peer_version_mismatch`, and the error names both `so` versions.

### 22.2 Joining

- **`so invite [--json]`** (UI: Machines, Add machine). It creates an Invite that is single-use and expires after 10 minutes. It prints:
  - **code:** `<digit>-<word>-<word>` from a fixed 2048-word list. It is for the same LAN.
  - **link:** `so://join/<ticket>`. The ticket is base32 of `{endpoint_id, relay_url, direct_addrs, secret: 128 bits, expires}` and works from any network. The UI also shows it as a QR code.
- **`so join <code|link> [--name N]`**:
  - **Code:** the mDNS nameplate is the code's digit. The two independent words give 2048² possible pairs per nameplate. SPAKE2 (`spake2` crate, Ed25519 group) uses the full code as the password. Both sides verify HMAC-SHA256 confirmations in constant time before exchanging Machine identity. HKDF-SHA256 derives each role's confirmation key with a separate versioned label. The QUIC channel protects the identity exchange. [RFC 9382 §4](https://www.rfc-editor.org/rfc/rfc9382.html#section-4)
    - Each permitted PAKE exchange exposes one online guess to a participant. The inviter persists strikes and cancels the Invite and any pending claim in one atomic update after three failed exchanges. If writing the cancellation fails, the inviter reports `invite_storage_failure` and still refuses claims and promotion. Reload recovers cancellation from the persisted third strike. The joiner sends at most three confirmation MACs across all endpoints in one join operation. A new invocation starts a fresh joiner budget, including a retry of the same code.
    - The supervisor gives a code join up to 13 seconds from receipt for lifecycle admission and discovery. Within that budget, discovery gets at most eight seconds, considers at most eight candidates, and gives each at most two seconds from dialing through the Invite exchange. Errors received before the inviter confirms its key are advisory while discovery continues with other or newly advertised candidates. LAN peers can advertise the same nameplate and consume candidate slots or the confirmation budget. Use the Invite link to dial the intended endpoint directly when nameplate squatting prevents discovery.
    - SO runs Invite discovery on `swarm-discovery` directly, not through the `iroh-mdns-address-lookup` wrapper, which spawns a task per callback and hides unchanged records from subscribers. The mDNS callback never spawns or waits: it hands events to one consumer task through a queue of 64 events and drops (and counts) events when it is full. A live inviter is announced again on every mDNS response, so an advertisement that was evicted or whose event was dropped reappears on the next response. SO retains up to 64 Invite advertisements, with up to eight direct addresses per advertisement. An mDNS expiry removes an advertisement, an advertisement not heard for 120 seconds is aged out (covering a dropped expiry), and a new advertisement at capacity evicts the least recently updated entry. Invite advertisements carry direct addresses only.
    - Each inviter can hold up to ten active nameplates. It can keep advertising a used, cancelled or expired nameplate for one hour after its original expiry so joins receive the corresponding error, and it can reuse an inactive nameplate for a new Invite.
  - **Link:** it dials the ticket's endpoint on the `so/invite/1` ALPN and proves it knows `secret`. This ALPN only handles the Invite handshake.
  - **Then:** on `so/invite/1`, both sides exchange `{endpoint_id, name}`. The inviter persists a pending entry bound to the authenticated joiner, claims the Invite and replies with its identity. Pending endpoints may send only `peer_hello`. The joiner dials the inviter on `so/peer/1` and presents its signed history, if any. The inviter validates the history, promotes the pending endpoint, marks the Invite used and replies with the resulting history. The joiner verifies and persists the result before enabling the Mesh. Claimed-but-unpromoted entries expire at Invite expiry plus a 60 s grace window. During that window a retry by the same endpoint repeats the identity exchange, while other endpoints receive `invite_used`. After the deadline an unpromoted Invite returns `invite_expired`.
  - **Exit status:** it exits 0 once the inviter's promotion is observed on the live Peer channel. Otherwise it exits 1 with a reason such as `invite_expired`, `invite_used`, `code_mismatch`, `invite_storage_failure`, `peer_version_mismatch` or `unreachable`.
- **Transitive membership.** One join makes every Machine of both sides a member of every other. Each Machine dials every member it knows. Joining two existing Meshes merges them.
- **`so disconnect <name> [--yes]`** signs a `left` entry, revokes the named endpoint locally and sends the tombstone to members. Each member that applies it closes the revoked Machine's Peer channel and refuses its key. An offline member catches up from a remaining member on reconnect. A Machine that disconnects itself clears its local member list and sets `mesh.enabled = false`.
- **`so machines [--json]`** lists each member's name, endpoint id, whether it is the local Machine, connectivity or staleness, active runs, cap, version and Status age. Held account counts arrive with shared accounts.

### 22.3 Mesh log

- **Entries.** All shared Mesh state is in an append-only log. Each entry is `{author: endpoint_id, lamport, kind, body, sig}`, signed by the author over the canonical JSON of the other fields. The kinds are:

  | kind | body | resolves by |
  |---|---|---|
  | `joined` | endpoint id, addresses, name, version | set membership; `left` wins over any `joined` with a lower lamport for the same id |
  | `left` | endpoint_id, `known` (ids of the target's entries the signer had seen, at most 120) | tombstone, never removed; also a revocation snapshot (see Revocation) |
  | `merge` | ids of entries vouched for during a Mesh merge | import the signed history established by the other Mesh |
  | `machine_set` | endpoint_id, field, value (`cap`, `priority`, `enabled`, `description`, `name`) | highest `(lamport, author)` per (id, field) |
  | `account_set` | account name and a complete creation definition (harness, cap, priority, enabled, pools, pass-through environment names, sign-in state), or one later field edit including an operator flag timestamp or clear for one pool. Home and binary paths stay local. | the winning claim supplies the complete initial definition. Later edits resolve by highest `(lamport, author, entry id)` per field, and per pool for flags |
  | `account_removed` | account name | tombstone for all older fields and Holder claims. Re-creation needs a newer complete definition, including a harness, and a new claim. Sign-in updates cannot re-create an account. |
  | `holder` | account name, endpoint_id, epoch | at epoch 1, the first self-claim in replay order for the account after removal (or since creation); each move uses the next epoch, signed by the preceding Holder with proof identifying its claim |

- **Acceptance.** Verify each entry against the author's endpoint key and replay by Lamport timestamp, author and entry id. The initial Machine signs its own genesis entry. Other entries require an author that is a member at that point in replay. An authenticated Invite allows each side to validate the other Mesh's history and sign `merge` entries for the exact historical entries it imports. Those signatures let other members verify the imported history during regular sync. Bad signatures and unauthorized authors are rejected and logged by reason.
- **Revocation.** A `left` snapshot bounds what the revoked member may have signed. Once `left{x}` exists, every entry authored by `x` that is not in the union of the `known` sets of all `left{x}` entries is rejected on every Machine, whatever its Lamport. This covers entries `x` signs afterwards with a backdated Lamport, such as a `joined` for a Sybil, a `left` for an honest member or a `machine_set`, and everything such an entry would have authorised. `x`'s own `left{x}` is exempt, so leaving always works. A `left` takes effect after every entry of its target that it lists, and after any other entry at the same Lamport, so a Lamport tie cannot undo it. A revoker whose view is partitioned from entries `x` signed earlier loses those entries: that is the cost of the bound.
- **Threat model.** Members are equal administrators. The log defends against non-members (an entry needs a valid signature and a member author), old or replayed copies (tombstones) and a removed member acting after its removal (the revocation snapshot above, backdated entries included). It does not defend against a compromised current member: that member can already revoke anyone directly, so flooding, Sybils and forged revocations by one are out of scope. The remedy is to revoke it.
- **Mutual revocation.** Replay applies entries in one total order (effective Lamport, then author and id). When two members revoke each other concurrently, the `left` that comes first in that order is accepted and the other author is then no longer a member, so its `left` is rejected. A `left` that lists the other's `left` was signed after seeing it and sorts after it. Nothing makes the older member win; a compromised member can therefore win such a race.
- **`left` limits.** A `left` must target a current member or one already revoked (so a second revoker's list still counts). An author gets one `left` per target and 32 KiB of `left` entries in total, so a member cannot fill the log with them. Non-`left` entries stop being accepted at 448 of the 512 entries (or 64 KiB short of the size limit). A batch keeps its `left` entries first. This reserve is best effort against honest use: a compromised member can still spend it.
- **Bounds.** A Mesh holds at most 64 active members; later `joined` entries are rejected on every replica and a join that would exceed it fails with `mesh_full`. A Machine has at most 8 Peer dials in flight, and drops member-supplied addresses that are unspecified or multicast, and (outside the loopback test mode) loopback or link-local. A Lamport above 2^48 is rejected on receipt and in a foreign history during a merge, and only a `left` may sit at 2^48 itself. Local appends saturate (at 2^48 - 1, or 2^48 for a `left`) instead of failing, so one hostile entry cannot stop a Machine from appending or revoking; a `machine_set` that could no longer outrank the author's older one is refused with `mesh_log_full`. A `machine_set` or single-field `account_set` is dropped when the same author later signs one for the same object and field. Each replica retains only the newest complete definition, `holder` claim and `account_removed` from an author for an account. A tombstone also compacts that author's older definition, claim and individual edits for the account. An author may retain at most 160 account entries other than tombstones. Creation costs two entries, so 64 accounts leave 32 entries for edits, subject to the shared soft limits of 448 entries and 448 KiB across the entire Mesh. An author with no edits can add up to 80 accounts if the shared budget allows. A removal can replace entries even at the soft limit if the replacement fits the space it releases. Tombstones still consume the shared budget and are never reclaimed. A tombstone that replay rejects can still compact its author's older entries for that account, since compaction does not depend on acceptance. Removing an account that another Machine authored appends a tombstone without reclaiming anything, so it can fail with `account_budget` at the shared soft limit. A write that exceeds an account or shared budget returns `account_budget` with the applicable limit. A numbered batch retains the definitions that fit. Establishing a Mesh merge vouches for the other Mesh's membership: the `joined` entries and `machine_set` entries for current members, and the accepted account history. Its `left` entries are not imported; members that Mesh had removed are left out instead. A `merge` vouches only if its author is a member at that point of the replay; members vouched that way can vouch in turn. Replicas converge by union: every verified entry is stored, whether or not replay accepts it, provided its author is the root, a Machine named by a `joined` signed by an already reached author, or vouched for by a `merge` of one; entries by anyone else are not stored. An entry that arrives before the entry introducing its author is dropped and arrives again with a later sync, up to 60 s later. Entries barred by a revocation snapshot (a removed member's entries that no `left` of it lists) are dropped from storage too, along with the Machines only they introduced: they count toward no budget and are not synced, so a removed member cannot fill the log. A replica that compacted a listed `machine_set` or account entry (definition, `holder`, edit) before it saw the revocation gets it back through sync. A `left` that bars others and is then itself barred by the snapshot of an accepted `left`, such as a backdated one signed by a member the revocation removed, is banned and replay starts over without it; the entries it had barred, including honest `left` entries, count again. A `left` that ends up rejected without being barred itself can still exclude entries in a raw replay of the unpruned set: a removed member's backdated `joined` of a puppet makes the puppet's `left` valid in the first pass, and when the revocation then bars that `joined`, the puppet's `left` is rejected as a non-member's. The merge pruner drops the barred `joined`, then the puppet's `left` with it, and replays the rest, so the stored set and the accepted state are right. Membership and every field come from replaying the stored set, which is a pure function of the set and never fails on hostile content within the budget. Within one run an entry rejected in a pass stays rejected, so a run takes at most one pass per entry plus one (at most 513 linear passes over 512 entries). A run restarts once per banned `left`, so a replay costs at most (number of `left` entries + 1) runs; the number of `left` entries is bounded by the per-author byte caps, and typically a replay is one or two runs. A `merge` replays its candidate set (at most 1024 entries) once per round of dropping, typically two or three. The restart count is bounded by the per-author byte caps on `left` entries, and a removed member's backdated `left` entries can raise all of these to their bounds as well as a compromised member's; it only costs time inside one `merge`. Replicas hold equal sets below the soft limits; over them, which entries fit may depend on arrival order, and flooding by a current member is out of scope. Races between concurrent revocations are decided by the replay order, but what a revocation prunes is gone, so such a race is not guaranteed to converge when the revoked member is a compromised current one. A superseded setting or account tombstone is dropped whether or not it was accepted. Sync exchanges the whole stored log, rejected entries included; join, leave and legacy migration snapshots carry accepted entries only.
- **Spreading.** On a new channel, after a local log change and every 60 s, compare the entry count and SHA-256 of sorted entry ids. On a difference, exchange ids and send missing entries. Applying entries is idempotent. Each sync accepts at most 512 entries. An entry is limited to 4 KiB (2 KiB for account entries, 8 KiB for a `left`) and a history to 512 KiB.
- **Name clash.** Sort by the join entries. Keep the earliest name and assign the next available suffix, starting with `-2`, to later Machines. Invite promotion records the resolved names as signed `machine_set name` entries.
- **Storage.** `state.db` holds the signed Machine history in `mesh_log`. `machines/<name>.toml` files are projections. The supervisor imports pre-existing bilateral records when it first creates a signed history. The same log stores signed account definitions. Local account TOML files, wrappers and operator flags are projections that the supervisor can regenerate from the history.

### 22.4 Status

Each Machine pushes Status to every connected member when its load changes and sends a heartbeat every 10 s. A change goes out at once when nothing was sent in the last 2 s; changes inside that window coalesce into one record when it ends, so a change reaches every member within 2 s plus the 250 ms sampling tick. Only a changed sample wakes the push tasks, and the configured cap is reloaded only when `config.toml` changes. A receiver accepts at most one Status per 200 ms from a member and answers extra ones with `rate_limited`. Status carries active and queued run counts, cap, SO version and observation time. Held account headroom and Repo cache heads arrive with their respective features.

The receiver keeps the record in memory and in `mesh_status`. It measures Status age from local receipt and shows `stale` after 30 s. Machine listing reads those local copies.

### 22.5 Accounts across Machines

- **Definitions.** Account mutations (`add`, `import`, `remove`, `enable`, `disable`, `flag`, sign-in state) write `account_set` or `account_removed` entries. The Holder keeps its local credential home and binary overrides. Each other Machine writes its own wrapper (5.3), creates an empty managed credential home, and resolves the harness binary locally. The Holder reports sign-in state from auth file presence after two consecutive matching samples. Signed definitions allow up to 16 pools with identifiers of 1–128 ASCII letters, digits, dots, underscores or hyphens, and up to 32 pass-through environment names of 1–128 ASCII letters, digits or underscores. Standalone accounts keep their local formats. When a Machine joins or starts an existing Mesh, it adopts compatible local accounts independently. Accounts with incompatible fields or insufficient log space remain standalone on that Machine. The supervisor logs each skipped account and reason, `so account list` shows the reason, and the join command reports the local accounts skipped. After a successful standalone edit of a skipped account (the web or socket API), the supervisor retries adoption of it at once, so a fixed account is shared without a restart; a hand-edited TOML file is retried at the next supervisor start. A same-name definition from another Machine never overwrites a skipped local account: its file and credentials stay untouched. Operator flags replicate the per-pool timestamp or clear. An optional reason stays on the Machine that set it, and other Machines display `manual`. Automatic quota cooldowns and usage stay local.
- **Holder.** `holder` and `holder_epoch` are added to the account record. A new account and an account adopted when its Machine joins get that Machine as Holder, with epoch 1. A move raises the epoch by 1 (below). Concurrent creation or adoption of the same account name takes the complete definition from the first epoch-1 claimant in replay order. Later edits from any member apply per field, including the losing claimant's pre-merge edits that sort after the winning definition. A Machine whose definition loses keeps its original TOML under `mesh/conflicts/` and leaves its credential home in place. The supervisor logs the conflict, and `so account list` shows the local backup path. If the losing Machine later becomes Holder, its account uses the default home. A purge deletes local credentials only after the removal commits to the log. A cleanup failure leaves the removal committed and reports the leftover directory. The CLI prints it as a warning, and the socket and HTTP remove responses carry it in `warnings`; if projection then fails, the error message includes it. Only the Holder may launch an account. `so exec` on another Machine exits 1 with `account <name> is held by <machine>; run: so account move <name> <this-machine>`.
- **Auth files moved:**

  | Harness | Files, relative to the credential home |
  |---|---|
  | codex | `auth.json` |
  | claude | `.credentials.json` |
  | opencode | `auth.json`, `data/opencode/auth.json` (whichever exist) |
  | agy | `.gemini/oauth_creds.json`, `.gemini/google_accounts.json` (whichever exist) |

- **`so account move <name> <machine> [--force]`**. Automatic moves (22.7) use the same path. The Machine that receives the command may be the Holder, the target or a third Machine. If it is not the Holder, it first checks that the Holder answers a ping (3 s), then calls `account_release {account, target, epoch}` on it and waits up to 45 s. The Holder does the rest.
  1. **Lock and check.** The Holder takes the per-account move lock in memory (a second move of the same account fails at once with `move_in_progress`; the Holder does not queue them). It sets `mesh_moving` on its account file, which makes every launch and login of the account fail with `account is being moved`, and then checks that the account has no active run, no open interactive session and no running login. A busy account fails with `account_busy`, and the lock is released again. Locking before checking means a launch that started before the lock has recorded its run or session, and one that starts after it is refused. `so exec` re-reads the account file after it records its session for the same reason.
  2. **Send.** The Holder reads the harness's files (the table above and nothing else; a symlink, a non-regular file or a file over 1 MiB, or more than 2 MiB in total, fails the move) and sends them in one `account_accept {account, epoch+1, files}` call over the Peer channel, bounded by 15 s. The bytes are base64 inside that one request and nowhere else.
  3. **Write and acknowledge.** The target checks that the caller is the Holder at `epoch`, that every path is in the table for the account's harness, and the size limits. It records `mesh/moves/<name>.incoming` (the epoch and the Holder that sent the files), writes each file to a 0600 temporary file next to its target (`.so-move-*.tmp`) in the home the account will have as Holder (`~/.<name>`), fsyncs them, renames them all into place, and replies. If an install step fails, or the reply cannot be written, it removes whatever it wrote. A request cut off half way writes nothing, because the whole request must arrive before anything is parsed. Table files that the Holder did not send are removed from the target.
  4. **Claim.** Only after the acknowledgement does the Holder append `holder {target, epoch+1, proof}` (signed by the Holder with the ID of its own claim), after checking again, under the membership lock, that it still holds the account at `epoch` and that the account is still idle. Its own projection of that claim then deletes its copy of the login (see Fencing) and clears `mesh_moving`.
  5. **Failure.** Any failure before the claim leaves the Holder with its files and no lock. If the claim itself fails after the target acknowledged, the Holder asks the target to drop the copy (`account_abort`). If that call is lost too, the target drops the copy when a claim at that epoch or later names another Holder, and at the next supervisor start temporary files are removed and a move lock is cleared only for an account this Machine still holds.

  The reply is `{epoch}`. Errors are fixed strings: `account_busy`, `move_in_progress`, `not_holder`, `stale_epoch`, `machine_not_found`, `already_holder`, `target_unreachable`, `holder_unreachable`, `holder_reachable`, `fencing_required`, `transfer_failed`, `outcome_unknown` (the asking Machine gave up waiting, 45 s; the move may still finish), `not_signed_in` (the account has no auth file: there is no login to move, so sign in on the Holder first), `fence_pending` (the target still has a stale login of this account to delete; retry), `epoch_limit`.

  **`--force`.** A remote takeover requires verified fencing of the old Holder. SO has no independent fencing mechanism. If the Holder is unreachable, the request returns `fencing_required` and leaves the Holder, epoch and login files untouched. A reachable remote Holder returns `holder_reachable`. Use a normal move to transfer the login. On the Holder itself, the flag uses the same authenticated move path.

- **Holder resolution.** The first epoch-1 self-claim in replay order (Lamport, author, entry ID) selects the initial definition. Replay accepts a move only from the current Holder, to another member, at exactly the next epoch (up to 2^32). New signed claims identify the preceding Holder claim by entry ID. Missing predecessors can arrive in a later sync, and a competing claim for an already-used epoch has no effect. Compaction retains the handoff chain within the existing log and author budgets. Removal fences older claims along with the account definition, and revoked members' entries remain subject to 22.3.
- **Upgrade.** A complete legacy chain can still be verified from consecutive epochs and their Holder signatures. Once a chain includes an explicit proof, subsequent handoffs require one. If a locally persisted legacy winner lacks a verified chain, including a past forced takeover or a chain shortened by the old compaction rule, that account stays fenced across restarts. SO preserves the prior Holder and epoch for display and leaves the files on disk, with launches, sign-in and moves blocked. If the missing signed history later verifies the original claim, normal access can resume. The local upgrade record cannot be supplied by a peer. Upgrade the Holder and target supervisors before moving a login with the new proof format.
- **Fencing.** A Machine that applies a `holder` entry for another Machine, while its own account file says it held the account, first records `held_here = false` and the home to clean (`mesh_stale_home`) in the account file, so the account stays refused whatever happens next, and then deletes the table files from the home it used and refuses new launches of the account at once (`held_here` is cleared in the same projection). This also holds for a Machine that was offline: it applies the entry when it reconnects and syncs, and a failed deletion is logged, does not stop the projection of other accounts, and is retried, also after a restart (a restart never unlocks an account the log assigns elsewhere): a permanent failure is logged when it first appears and when it changes, and the retry backs off from 1 s to 30 s. A target refuses a delivery (`fence_pending`) while such a deletion is pending, so it cannot remove the new copy. A Machine that holds files but never saw itself as Holder (a copy delivered by a move whose claim never came) deletes them when a claim at that epoch or later names someone else. A marker that cannot be read counts as one with no deliverer: its copy is deleted. A claim naming this Machine keeps a copy only when the marker's Holder wrote it at the marker's epoch; if the deletion fails the account stays refused here (`held_here = false`) until it succeeds. Launches check the account file, which the projection rewrites under the same lock as the cap check. A run that was already going on the old Holder keeps its login in memory until it ends.
- **Secrets.** Auth file bytes travel only in the `account_accept` request on the Peer channel stream. They never appear in logs, events, `state.db`, tracing output, the Mesh log or Debug output (`account_accept` parameters are redacted, and the types that hold them print only paths and sizes). Paths in a transfer are never taken from the wire: each must equal an entry of the table for the account's harness, which rules out traversal, and files are opened without following symlinks. After a move the login exists only on the new Holder.
- **Test hooks.** With the `test-support` feature and `SO_MESH_TEST_MOVE_FAULT` set to a file, a test names a fault in that file: `mid_transfer` closes the channel with half of the `account_accept` request sent, and `after_install` closes it on the target after the files are written and before the acknowledgement. `hold_after_accept` pauses the Holder before it signs the handoff, and `partition` drops incoming peer calls while the supervisor continues serving local commands.

### 22.6 Remote runs

- **Spawn.** The origin calls `peer_spawn` on B with the run's spawn options (7.2), the origin's `{run_id, session_id}`, the `repo_id` and the base commit.
  - B creates the run in a per-origin-session **remote session** (`sessions.kind = 'remote'`) and records `origin_machine` and `origin_run_id`. The run's `ask_parent`, `report_progress`, results and messages to its parent are relayed to the origin.
  - B answers `admitted`, `queued` or `machine_full` (22.7) within 10 s.
  - The origin stores a Remote run row: `runs.machine = B` and `runs.remote_run_id`.
- **Repo.**
  - `repo_id` is the SHA-256 of the root commit plus the canonical remote URL, or the root commit alone when there is no remote.
  - Before `peer_spawn`, the origin sends `git bundle create --stdin` with the base commit, minus B's reported heads, into B's Repo cache (`mesh.repo_cache`, default `~/.cache/so/repos/<repo_id>.git`, bare).
  - B makes the run worktree from the cache as in 7.3, under its own `worktrees.dir`.
  - After each `accept_run(merge)`, and when the base checkout's HEAD moves (checked every 60 s while a remote run for that repo is open), the origin pre-warms every Machine that holds the repo's cache with an incremental bundle, in the background. A Machine that cannot be reached is skipped, and shutdown ends the pre-warm.
- **Checkpoints back.** After each new commit on a remote run's branch, B sends an incremental bundle to the origin into `refs/so/remote/<machine>/<branch>` in the base repo. `get_run(diff)` and `accept_run(merge)` use these refs and fetch a final bundle first. Merging works as in 7.5.
- **Events.**
  - The origin follows each Remote run with a long poll: `peer_run_events {run, since_seq, wait_ms}` returns the events of the run and of the runs it spawned after `since_seq`, or is held up to `wait_ms` for new ones.
  - The origin applies each event, and moves its cursor (`remote_runs.remote_seq`), in one transaction, so an event is applied once even when it is delivered twice.
  - After a reconnect, a killed channel, a `lagged` reply or a restart of the origin, the next call starts again from the stored cursor.
  - B keeps the events and the result until the origin acknowledges them with `peer_ack`; the final ack is repeated until it succeeds and is recorded on the origin, so a restart in between still sends it.
- **Controls.** `cancel_agent`, `send_message`, `accept_run`, `reject_run` and `wait_agent` on a Remote run are relayed to B. `join_command` is `on <machine>: <command>`.
- **Nesting.** A Remote run's own `spawn_agent` calls go through B's Machine routing. The origin's run tree shows them under the Remote run, read from B's events.

#### 22.6.1 Choices where this section was silent

- **Transport.** Git bundles and results travel as ordinary Peer calls (one stream per call, base64 chunks of 1 MiB). A bundle is refused above 512 MiB (`remote_bundle_too_large`). Chunks must arrive in order and a failed transfer is discarded whole. A received bundle is read by Mesh itself (git's `bundle unbundle` and `fetch` do not apply `transfer.fsckObjects` to bundles): its prerequisites are checked, its pack goes through `git index-pack --strict --fix-thin`, which refuses a malformed object before anything is kept (`remote_bundle_corrupt`), and refs are written with one `update-ref --stdin`. Only missing prerequisites (`remote_bundle_prerequisites`) make the origin resend a full bundle. Unfinished uploads older than an hour are removed whenever a chunk arrives (`repo_put`).
- **Repo cache.** `<data dir>/repos/<repo_id>.git`, bare. A repo id must be 64 lowercase hex characters, so a path never leaves the cache. Branches and tokens are validated before they reach git or a ref. B keeps the base commit under `refs/so/base/<sha>` so a later incremental bundle has prerequisites.
- **Events.** `events.seq` is one counter per Machine. B hands the origin the events of the run's tree after the origin's cursor by long poll (`peer_run_events`, held up to 2 s) instead of `subscribe`; a drop, a killed channel or a `lagged` reply all resume from the same durable cursor. The origin applies an event and moves its cursor in one transaction, so none is lost or applied twice. B prunes no event of a run whose result is not acknowledged.
- **Results.** B keeps a finished run's result until `peer_ack` carries `result: true`. If the origin is offline the result is delivered once when it returns; its follower resumes after a restart.
- **Where the run starts.** The remote worktree is made from the repo's base commit (the origin's current HEAD); uncommitted changes are not carried over and a warning says so.
- **Authorisation.** Only a Mesh member can call the remote methods, and only the origin Machine of a run can cancel, message, review or read it. B validates prompt size, agent profile, repo id and branch names, and never receives accounts or secrets: the run uses B's own accounts and routing. An account pin that B does not have fails there.
- **Pre-warm.** Machines that cache the repo are the ones a run of it was ever sent to. Besides the pre-warm, every spawn asks B for its heads first, so a HEAD that B lacks still sends only the difference.
- **Refusals.** A host answers with a fixed set of wire codes (`remote_invalid`, `remote_refused`, `remote_failed`, `remote_run_not_found`, `remote_run_forbidden`, `remote_checks_refused`, `remote_cancelled`, `remote_too_many_uploads`, `remote_bundle_too_large`, `remote_bundle_invalid`, `remote_bundle_corrupt`, `remote_bundle_prerequisites` and the repo codes). Its own error text never reaches the origin. A spawn with a `cmd:` check is refused, and the number of checks, `max_turns`, `check_attempts` and the `timeout` text are bounded. A Machine may have 4 unfinished uploads open per Repo cache.
- **Lost spawn answers.** The host runs one `peer_spawn` at a time per origin run id, so a retry waits for the one in flight and gets its run. If `peer_spawn` gets no answer the origin asks once more, and after any failure that is not a definite validation refusal it tells the host to cancel by origin run id. A cancel that finds no run leaves a tombstone (kept 7 days), and a spawn with that id is refused (`remote_cancelled`).
- **A branch that cannot come over.** If the run's branch is refused as too large or malformed, or fetching it failed 5 times in a row, the origin goes on without it: the run is applied, finished and acknowledged, and a `progress` event (`step: branch`, `status: warning`) says why there is no diff or merge. An unreachable Machine is only retried. A branch download is cut off after 10 minutes.
- **Members that left.** A finished mirror whose Machine is no longer a member is counted as acknowledged and the follower ends.
- **Retention on the host.** A finished run's worktree, events and result are kept until the origin acknowledges them. If the origin is no longer a member of the Mesh, or 7 days passed since the run finished, the host drops the worktree and the events and counts the result acknowledged (checked hourly and at start). Files left in the transfer directories by a stopped Mesh are removed at start.
- **Test hooks** exist only with `test-support`. `SO_MESH_TEST_REMOTE_FAULT` names a file whose text is one fault: on the host `kill` (close the channel on the next events call, once), `lagged_reply` (answer the next events call as lagged, once), `ackfail` (fail every final ack), `spawn_lost` (run the spawn but answer as a lost channel, once), `spawn_lost_all` (the same every time), `spawn_slow` / `spawn_slow_all` (delay the spawn past the origin's timeout, once or always), `cancel_first` (cancel by origin before the next spawn), `bundle_fail` (refuse every branch bundle as too large) and `retain_now` (retention gives up on unacknowledged results at once); on the origin `offline` (the origin acts as if it could not reach the Machine). `SO_MESH_TEST_FAST_STATUS=1` shortens the long poll, the spawn timeout, the follower backoff (50 ms to 1 s) and the pre-warm and retention intervals.

### 22.7 Machine routing

Machine routing runs before the route (8.3) for every spawn while `mesh.enabled`.

1. **Eligible Machines.** Members that are `enabled`, not `unreachable`, and have `runs_active + runs_queued < cap` in their latest Status. The local Machine always uses its live state. `stale` Machines are eligible but ranked last.
2. **Pins.**
   - `spawn_agent(machine: NAME)` picks that Machine, or fails with `machine_unavailable`.
   - `spawn_agent(account: A)` without `machine` picks A's Holder.
   - Both together move A to that Machine first (22.5).
3. **Strategy** (`mesh.router.strategy`):
   - `fill_first` (default): highest `priority`, then the local Machine, then most free slots, then name.
   - `round_robin`: the next eligible Machine after the last pick, in name order. The cursor is per origin and in memory.
   - `agent`: a `machine` pin from the caller; without one, the local Machine. `list_machines` gives the agent the inputs.
   - `decider`: `POST /api/alpha/decisions` with `questions.machine = {type: "choice", instructions: mesh.router.instruction, criteria: {<name>: "<description> (load <active>/<cap>)"}}` and `state.task_content` (trimmed as in 8.3). It uses the key, models, timeout and fallback chain of 8.3. The answer is accepted when `choice` is an eligible name and `confidence ≥ mesh.router.min_confidence` (default 0.5); otherwise `fill_first` is used.
4. **Accounts.** On the chosen Machine, the route (8.3) counts accounts held there, plus accounts held elsewhere whose Holder reports them idle. Held accounts are preferred. Picking an account held elsewhere moves it first.
5. **Admission.** The target checks its cap under its run lock. `machine_full` sends the run to the next Machine in `fill_first` order, and it does not count as a failure. A dispatch that is not acknowledged within 10 s is retried on the next Machine. When no Machine is eligible, the run is queued locally as with `global_cap`.
6. **Mid-run loss.** If a Remote run's Machine has been `unreachable` for `mesh.failover.unreachable_after` (default `10m`) and `mesh.failover.mode = "redispatch"` (default):
   - The origin starts a new attempt (`attempts` row with `machine`) on the next eligible Machine, using only accounts not held by the lost Machine.
   - The attempt starts from the newest `refs/so/remote/...` checkpoint, or from the base commit, with the original prompt plus a note that work continues from a checkpoint.
   - The parent gets `state_changed {reason: "machine_unreachable"}`. If the lost Machine returns, its attempt is cancelled and its result is stored with `outcome = superseded`. Only one result is delivered.
   - `mode = "wait"` keeps waiting instead.
7. **Explain.** `route --explain` and the run report include `machine: {strategy, picked, candidates: [{name, load, eligible, why}], attempts}`.

### 22.8 Surfaces

- **MCP.**
  - `spawn_agent` and `route` take `machine`.
  - A new `list_machines` tool returns one short row per member: name, description, status, load/cap and Held accounts, without account usage.
  - `get_run` adds `machine` and `attempts[].machine`.
- **CLI:** `invite`, `join`, `disconnect`, `machines`, `machine set <name> cap|priority|enabled|description <value>`, `account move`. `runs list` gains a `MACHINE` column; `--machine` filters by it.
- **Web UI.**
  - A **Machines** page: rows as in `so machines`, plus strategy and relay mode, and **Add machine**, which shows the code, the link and a QR code.
  - Runs and the Dashboard get a Machine column and filter, and Remote run detail and timeline are proxied over the Peer channel.
  - An unreachable Machine renders as a degraded row and never fails the page.
  - The UI still binds to loopback (14).
- **Config:**

  ```toml
  [machine]
  name = "gpu-box"

  [mesh]
  enabled = false
  relay = "default"            # default | none | https://relay.example
  repo_cache = "~/.cache/so/repos"

  [mesh.router]
  strategy = "fill_first"      # fill_first | round_robin | agent | decider
  instruction = "Prefer the GPU box for ML work; keep small edits local."
  min_confidence = 0.5

  [mesh.failover]
  mode = "redispatch"          # redispatch | wait
  unreachable_after = "10m"
  ```

- **Data model:** new tables `mesh_log` (id, author, lamport, kind, body_json, sig) and `mesh_status` (endpoint_id, record_json, observed_at). `events` gains a store-wide `seq`; the origin side lives in side table `remote_runs` (run, machine, remote run id, branch, `remote_seq`, join command) and the host side in `remote_origin` (origin machine, origin run, repo id, base commit, `acked_seq`, `result_acked`) instead of columns on `runs` (migration 16); `attempts` gains `machine`; `sessions.kind` gains `remote`; accounts gain `holder` and `holder_epoch`.

### 22.9 Security

- **Trust.** Membership is the trust boundary. Every member has Operator rights on every other member, and any member can admit a new one. `so disconnect` revokes the member locally and removes membership on the other Machine only when reachable; spreading revocation to all members is US-03.
- **Invites.** An Invite is single-use, lasts 10 minutes and is cancelled after three failed codes. The code is checked with SPAKE2, so it cannot be tested offline. The link carries a 128-bit secret and should be treated like a password until it expires.
- **On the wire.** Traffic is end-to-end encrypted (QUIC TLS 1.3 with raw public keys). With `mesh.relay = default`, n0's relays see endpoint ids and IP addresses but not traffic.
- **Credentials.** The secret key, the Operator token, Run identity tokens and auth file bytes never appear in logs, events, `state.db` rows (apart from `mesh_log` signatures), results or Debug output.
