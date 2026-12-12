# Plan: Mesh of machines

Decisions are in ADR-0022 (transport, membership, Remote runs, repo, UI), ADR-0023 (Holder and Account move), ADR-0024 (Machine routing) and ADR-0025 (latency and consistency). Terms are in CONTEXT.md under "Mesh".

Branch: `datamonsterr/feat-mesh`. Each task is one SO run in its own worktree and lands with `accept_run(merge: true)` after spec review and code-quality review.

## Test seam (applies to every task)

Tests run two or three supervisors in one process tree, each with its own `HOME`, `XDG_RUNTIME_DIR` and `XDG_CONFIG_HOME`. They use real iroh endpoints with `mesh.relay = none` and direct loopback addresses, so there is no network, no mDNS and no relay. `so-testkit` gains a `MeshHarness` helper that sets this up. mDNS, relays and real hosts are covered only by the manual smoke test (T9).

Every task's acceptance includes:
- `cargo clippy --workspace --all-targets -- -D warnings`
- `cargo test --workspace`
- the SPEC sections the task names are updated in the same branch

## Tasks

### T1. Machine identity, config, iroh endpoint and the `MeshHarness` testkit
- **Goal:**
  - Add the iroh 1.x dependency (check the current iroh docs first) and make sure `cargo deny check` passes.
  - Each supervisor gets a persistent secret key (`<config dir>/mesh/secret.key`, 0600), `machine.name` (default: hostname) and the `[mesh]` config: `enabled`, `relay = default|none|<url>`, `repo_cache`, `[mesh.router]`.
  - Add `machines/<name>.toml` parsing (`endpoint_id`, `cap`, `priority`, `enabled`, `description`).
  - The supervisor starts the endpoint (ALPN `so/peer/1`) when `mesh.enabled`. Add `MeshHarness` in so-testkit.
- **Acceptance:** `cargo test -p so-core mesh` (config round-trip, validation, key file mode 0600 and stable across restarts); `cargo test -p so-testkit mesh_harness` (two endpoints connect over loopback); `cargo deny check`.
- **Out of scope:** the peer protocol, pairing, CLI.

### T2. Peer channel
- **Goal:** add `PeerChannel` in so-supervisor, a QUIC connection to a member that carries the existing socket protocol. The receiving side bridges it as an Operator connection (ADR-0020) and refuses endpoint ids that are not members. Add a `peer_version` handshake that refuses a major-version mismatch and puts both versions in the error. It reconnects with backoff and reports `direct`, `relayed` or `unreachable`. It opens one stream per call over the long-lived connection (ADR-0025 §1).
- **Acceptance:** `cargo test -p so-supervisor peer_channel` (via `MeshHarness`: calls `list_runs` on the second supervisor; a non-member key is refused; it survives a dropped connection; a version mismatch is refused). No secret key or Operator token appears in logs or events.
- **Out of scope:** pairing, run dispatch.

### T3. Invite / join / disconnect / machines
- **Goal:** ADR-0022 §3–§4.
  - `so invite [--json]` prints a code and a `so://join/<ticket>` link, single-use and valid for 10 minutes.
  - `so join <code|link>`: for a code, mDNS lookup of the inviter, then SPAKE2 (RustCrypto `spake2`) over the connection; three failed attempts cancel the Invite. For a link, it dials the ticket and checks its secret.
  - Then the shared Mesh log of ADR-0022 §4 and ADR-0025 §7 (this task builds the generic log; membership is its first entry type): signed `joined` and `left` entries with Lamport timestamps and tombstones. Pairing exchanges both logs; each side pushes the merged log to every member; members compare log hashes on every connect and every 60 s; each Machine dials every member it learns about; name clashes get a `-2` suffix.
  - `so machines [--json]`; `so disconnect <name>`, which revokes everywhere.
  - Add the socket methods `mesh_invite`, `mesh_join`, `mesh_members` and `mesh_leave`.
- **Acceptance:** `cargo test -p so --test mesh_join` (via `MeshHarness`, with the code path using an injected address lookup instead of mDNS: A invites and B joins by link; B invites and C joins by code; A and C then list each other and connect directly, with no pairing between them; two 2-machine meshes {A,B} and {C,D} merge into four after one join between B and C; a member offline during a join catches up when it comes back; a disconnected Machine is not brought back by an old log; a name clash is renamed with `-2`; a wrong code ×3 kills the Invite; an expired or reused Invite is refused; disconnect propagates and the revoked key can no longer connect).
- **Out of scope:** accounts, runs, GitHub.

### T4. Replicate account definitions and add the Holder
- **Goal:** ADR-0023 §1, §2, §4 and ADR-0025 §2, §7. Account toml gains `holder` and `holder_epoch`. Account definitions and Machine settings become entry types of the Mesh log. Add Status push: run count against cap, headroom of Held accounts, Repo cache heads and version, coalesced to at most one every 2 s and marked `stale` after 30 s. Non-Holder Machines write the wrapper and an empty home. `so exec` on a non-Holder refuses with the move hint. Existing accounts default `holder` to the local Machine.
- **Acceptance:** `cargo test -p so-accounts holder`; `cargo test -p so --test mesh_accounts` (an add on A shows up on B with `holder = A`; concurrent edits on A and B converge to the same value; a member that was offline catches up; B sees A's Status within 2 s of a change; `exec` on B exits non-zero with the hint).
- **Out of scope:** moving login files.

### T5. Account move
- **Goal:** ADR-0023 §3 and ADR-0025 §8 (Holder epoch fencing; concurrent move requests are queued on the Holder). Add a per-harness auth file list in so-accounts (codex `auth.json`; claude `.credentials.json`; opencode `data/opencode/auth.json`; agy `.gemini/oauth_creds.json`, plus whatever ADR-0003 and ADR-0005 require; check each harness's current docs and the existing `signin.rs` checks before finalizing). `so account move <name> <machine> [--force]`. Add the socket methods `account_release` (Holder side: checks that the account is idle, locks it and streams the files) and `account_accept`. Files are written with 0600 and rolled back if interrupted. The SPEC §5 table is updated.
- **Acceptance:** `cargo test -p so --test mesh_account_move` (fake auth files move A→B byte-identical with mode 0600 and are gone on A; a move with an active run is refused; a channel killed mid-transfer leaves A as Holder with its files intact; `--force` changes the Holder with no files; two concurrent moves of one account, to B and to C, leave exactly one Holder; after a forced move, the old Holder refuses to launch and deletes its stale files once it sees the new epoch); a redaction test shows no file bytes in the logs or events.
- **Out of scope:** automatic moves (T7).

### T6. Remote runs: repo push, dispatch, relay, review gate
- **Goal:** ADR-0022 §5–§7.
  - **Repo:** send an incremental `git bundle` of the base commit into B's Repo cache over the Peer channel.
  - **Pre-warm:** background incremental bundles after `accept_run(merge)` and when HEAD moves; B sends each new run-branch commit back to the origin (ADR-0025 §3).
  - **Replay:** `subscribe(run, since_seq)` replays the gap from `state.db`; apply events idempotently by `(run, seq)`; B keeps a result until the origin acknowledges it (ADR-0025 §10, §11).
  - **Automatic failover (ADR-0025 §12):** fail over to the next Machine when a dispatch is not acknowledged within 10 s; re-dispatch after `mesh.failover.unreachable_after`, continuing from B's last fetched commit when there is one; number the attempts and cancel B's older attempt when it returns; superseded results are never delivered; add `mesh.failover.mode = wait`.
  - **Dispatch and relay:** spawn on B; store the Remote run row (store migration: `runs.machine`, `runs.remote_run_id`); relay events, results and messages; handle cancel.
  - **Review:** `get_run(diff)` and `accept_run(merge)` pull the run branch back as a bundle first.
  - **Join:** `join_command` names the Machine.
  - **On B:** worktrees are made from the Repo cache.
- **Acceptance:** `cargo test -p so --test mesh_remote_run` (using the existing fake harness from so-testkit: spawn on B from A, `wait_agent` on A gets B's result, the diff matches, merge lands in A's checkout, cancel from A stops B, a dropped Peer channel reconnects and the result still arrives; the second run sends only an incremental bundle; after pre-warm the next run sends nothing; no event is lost or applied twice across a forced reconnect and a forced lag; a result produced while A is offline arrives once A is back; with B killed mid-run and `unreachable_after = 2s`, the run finishes on C and the parent's single `wait_agent` returns C's result with no agent action; when B returns, its attempt is cancelled and its result is marked superseded; `mode = wait` does not re-dispatch). The supervisor tests that exist today still pass unchanged.
- **Out of scope:** choosing the Machine (always pinned with `machine` here), UI.

### T7. Machine routing
- **Goal:** ADR-0024 and ADR-0025 §9 (B enforces its cap when a run arrives, and answers `machine_full`, which sends the run to the next Machine and is not counted as a failure). `spawn_agent` / `route` gain `machine`. Add the `fill_first`, `round_robin`, `agent` and `decider` strategies (Decisions `choice` question; read the OpenRouter decisions docs before coding), Machine caps, automatic Account move of an idle account held elsewhere, failover to the next Machine, a Machine stage in `route --explain` and the run report, and the `list_machines` MCP tool.
- **Acceptance:** `cargo test -p so-router machine` (unit: each strategy, caps, ties, decider answer validation, and the fallback to `fill_first` using recorded fixtures with no live calls); `cargo test -p so --test mesh_routing` (a run lands on B when A is full; failover when B's route has no eligible choice; two origins dispatching into B's last slot at once result in one admitted and one sent to the next Machine; picking a Machine makes no network call, which the test asserts).
- **Out of scope:** UI.

### T8. Web UI: Machines page and runs across the Mesh
- **Goal:** ADR-0022 §8. so-web gathers data from every Machine over its Peer channel. Add a Machines page (status, direct or relayed, load/cap, Held accounts, version, strategy, and an "Add machine" dialog showing the code, the link and a QR code), a Machine column and filter on Runs and the Dashboard, and run detail and timeline proxied from the Machine that owns the run. An unreachable Machine renders as a degraded row and does not fail the page.
- **Acceptance:** `pnpm -C web lint && pnpm -C web typecheck && pnpm -C web test`; `cargo test -p so-web mesh`.
- **Out of scope:** editing Machine config from the UI. Apart from "Add machine", it is read-only in v1.

### T9. Docs, skills, smoke test
- **Goal:** SPEC §1 non-goals updated (the Mesh is allowed; the UI still binds to loopback), a new SPEC section "Mesh", a `docs/guide` page (join by code on a LAN, join by link across networks, `mesh.relay = none`, self-hosting a relay), a SECURITY.md note (ADR-0022 consequences), updates to the `use-so-mcp` and `so-cli` skills (`machine`, `list_machines`, `invite`, `join`, `account move`), and `scripts/smoke.sh --mesh` for two real hosts (one on the same LAN by code, one across networks by link).
- **Acceptance:** `cargo test --workspace` (doc and skill lint checks); the manual smoke test runs on two real Machines, with its output pasted into the PR.
- **Out of scope:** new behavior.

### T10. Join with GitHub (follow-up, after T9)
- **Goal:** `so join --github`: machines signed in to the same GitHub account find each other through a private gist (`so-mesh`) that lists member endpoint ids and names. It uses `gh auth token` when `gh` is installed, and the device flow otherwise. It is layered on top of the member list; Invites still work. Write an ADR first: the trust model is that anyone holding the GitHub token can add a machine.
- **Acceptance:** to be set when it is scheduled.
- **Out of scope:** GitHub organizations or teams.

## Order

T1 → T2 → T3 → T4 → T5 → T6 → T7 → T8 → T9 (→ T10 later). T4 and T6 both depend on T3 and could run in parallel. T8 can start after T6 lands. Each task branches from the previous task once that task has merged.

## Out of scope (whole epic)

macOS and Windows Machines, attaching to a remote run through the Mesh, our own relay service, copying a login to several Machines at once, editing Machine config from the UI, and carrying a dirty worktree to a remote run.
