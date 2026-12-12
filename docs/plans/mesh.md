# Plan: Mesh of machines

Decisions are in ADR-0022 (transport, membership, Remote runs, repo, UI), ADR-0023 (Holder and Account move) and ADR-0024 (Machine routing). Terms are in CONTEXT.md under "Mesh".

Branch: `datamonsterr/feat-mesh`. Each task is one SO run in its own worktree and lands with `accept_run(merge: true)` after spec review and code-quality review.

## Test seam (applies to every task)

`mesh.ssh_command` (default `["ssh", "-o", "BatchMode=yes"]`) is the only way SO reaches another Machine. In tests it points to an `so-testkit` shim, `fake-ssh`. The shim maps a destination to an isolated `HOME`, `XDG_RUNTIME_DIR` and `XDG_CONFIG_HOME`, then execs the command it was given. Two or three supervisors in one test then form a real Mesh without sshd. Real SSH is covered only by the manual smoke test (T9).

Every task's acceptance includes:
- `cargo clippy --workspace --all-targets -- -D warnings`
- `cargo test --workspace`
- the SPEC sections the task names are updated in the same branch

## Tasks

### T1. Machine identity, config and the `fake-ssh` testkit
- **Goal:** each supervisor has `machine_id` (random, persisted) and `machine.name` (default: hostname). Add `machines/<name>.toml` (`dest`, `cap`, `priority`, `enabled`, `description`, `machine_id`) parsing in so-core, the `[mesh]` config (`ssh_command`, `advertise`, `repo_cache`, `[mesh.router]`) and the `fake-ssh` shim in so-testkit.
- **Acceptance:** `cargo test -p so-core mesh` (round-trip and validation tests: unique names, name regex as for accounts); `cargo test -p so-testkit fake_ssh`.
- **Out of scope:** any network behavior, CLI commands.

### T2. `so peer` and the Peer channel client
- **Goal:** `so peer` bridges stdio to the local supervisor socket, starting the supervisor if needed and opening an Operator connection with the local token. Add `PeerChannel` in so-supervisor: it spawns `ssh_command + [dest, "so", "peer"]`, speaks the existing socket protocol, reconnects with backoff and reports `reachable`/`unreachable`. Add a `peer_version` handshake method; a major-version mismatch is refused with both versions in the error.
- **Acceptance:** `cargo test -p so-supervisor peer_channel` (with `fake-ssh`: calls `list_runs` on a second supervisor, survives a killed channel, refuses a mismatched version). The Operator token never appears in argv, env or logs (assert in test).
- **Out of scope:** membership, run dispatch.

### T3. `so connect` / `so disconnect` / `so machines`
- **Goal:** membership as in ADR-0022 §3: install check, identity exchange, member list merge, broadcast to existing members, reverse reachability probe (`one-way` status). `so machines [--json]` lists name, dest, status, load/cap, version. `so disconnect <name>` removes a Machine everywhere. Add socket methods `mesh_join`, `mesh_members` and `mesh_leave`.
- **Acceptance:** `cargo test -p so --test mesh_connect` (three supervisors over `fake-ssh`: A connects B, then B connects C, so all three list all three; disconnect propagates; a name clash is refused; a missing `so` on the remote gives a clear error).
- **Out of scope:** accounts, runs.

### T4. Replicate account definitions and add the Holder
- **Goal:** ADR-0023 §1, §2, §4. Account toml gains `holder`. Definitions are replicated on connect and on every account mutation. Non-Holder Machines write the wrapper and an empty home. `so exec` on a non-Holder refuses with the move hint. Existing accounts default `holder` to the local Machine.
- **Acceptance:** `cargo test -p so-accounts holder`; `cargo test -p so --test mesh_accounts` (an add on A shows up on B with `holder = A`; `exec` on B exits non-zero with the hint).
- **Out of scope:** moving login files.

### T5. Account move
- **Goal:** ADR-0023 §3. Add a per-harness auth file list in so-accounts (codex `auth.json`; claude `.credentials.json`; opencode `data/opencode/auth.json`; agy `.gemini/oauth_creds.json`, plus whatever ADR-0003 and ADR-0005 require; check each harness's current docs and the existing `signin.rs` checks before finalizing). `so account move <name> <machine> [--force]`. Add the socket methods `account_release` (Holder side: checks that the account is idle, locks it and streams the files) and `account_accept`. Files are written with 0600 and rolled back if interrupted. The SPEC §5 table is updated.
- **Acceptance:** `cargo test -p so --test mesh_account_move` (fake auth files move A→B byte-identical with mode 0600 and are gone on A; a move with an active run is refused; a channel killed mid-transfer leaves A as Holder with its files intact; `--force` changes the Holder with no files); a redaction test shows no file bytes in the logs or events.
- **Out of scope:** automatic moves (T7).

### T6. Remote runs: repo push, dispatch, relay, review gate
- **Goal:** ADR-0022 §4–§6. Origin side: create the Repo cache on B, `git push` the base commit, spawn on B over the Peer channel, store the Remote run row (store migration: `runs.machine`, `runs.remote_run_id`), relay events, results and messages, and handle cancel. `get_run(diff)` and `accept_run(merge)` fetch the branch from B first. `join_command` = `ssh -t`. On B, worktrees are made from the Repo cache.
- **Acceptance:** `cargo test -p so --test mesh_remote_run` (using the existing fake harness from so-testkit: spawn on B from A, `wait_agent` on A gets B's result, the diff matches, merge lands in A's checkout, cancel from A stops B, a dropped Peer channel reconnects and the result still arrives). The supervisor tests that exist today still pass unchanged.
- **Out of scope:** choosing the Machine (always pinned with `machine` here), UI.

### T7. Machine routing
- **Goal:** ADR-0024. `spawn_agent` / `route` gain `machine`. Add the `fill_first`, `round_robin`, `agent` and `decider` strategies (Decisions `choice` question; read the OpenRouter decisions docs before coding), Machine caps, automatic Account move of an idle account held elsewhere, failover to the next Machine, a Machine stage in `route --explain` and the run report, and the `list_machines` MCP tool.
- **Acceptance:** `cargo test -p so-router machine` (unit: each strategy, caps, ties, decider answer validation, and the fallback to `fill_first` using recorded fixtures with no live calls); `cargo test -p so --test mesh_routing` (a run lands on B when A is full; failover when B's route has no eligible choice).
- **Out of scope:** UI.

### T8. Web UI: Machines page and runs across the Mesh
- **Goal:** ADR-0022 §7. so-web gathers data from every Machine over its Peer channel. Add a Machines page (status, load/cap, Held accounts, version, strategy), a Machine column and filter on Runs and the Dashboard, and run detail and timeline proxied from the Machine that owns the run. An unreachable Machine renders as a degraded row and does not fail the page.
- **Acceptance:** `pnpm -C web lint && pnpm -C web typecheck && pnpm -C web test`; `cargo test -p so-web mesh`.
- **Out of scope:** editing Machine config from the UI. It is read-only in v1.

### T9. Docs, skills, smoke test
- **Goal:** SPEC §1 non-goals updated (the Mesh is allowed; the UI still binds to loopback), a new SPEC section "Mesh", a `docs/guide` page (setup over a LAN, Tailscale, and a Cloudflare Tunnel `ProxyCommand`), a SECURITY.md note (ADR-0022 consequences), updates to the `use-so-mcp` and `so-cli` skills (`machine`, `list_machines`, `connect`, `account move`), and `scripts/smoke.sh --mesh <dest>` for two real hosts.
- **Acceptance:** `cargo test --workspace` (doc and skill lint checks); the manual smoke test runs on two real Machines, with its output pasted into the PR.
- **Out of scope:** new behavior.

## Order

T1 → T2 → T3 → T4 → T5 → T6 → T7 → T8 → T9. T4 and T6 both depend on T3 and could run in parallel. T8 can start after T6 lands. Each task branches from the previous task once that task has merged.

## Out of scope (whole epic)

macOS and Windows Machines, mDNS discovery, a TCP listener for the supervisor, copying a login to several Machines at once, editing Machine config from the UI, and carrying a dirty worktree to a remote run.
