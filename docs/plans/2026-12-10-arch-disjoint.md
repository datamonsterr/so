# Architecture, batch 1: work that does not touch the advisor files

Deferred until the advisor branch lands (it edits these): `crates/so-supervisor/src/runs/**`, `crates/so-supervisor/src/dispatch.rs`, `crates/so-core/src/{config,proto,types}.rs`, `crates/so-store/src/events.rs`. No task in this batch edits them. Behaviour and wire formats stay unchanged in every task; existing tests are the proof and stay green without weakening.

## A1. Split codex and opencode drivers into protocol and driver

`crates/so-harness/src/codex.rs` (1.7k lines) and `opencode.rs` (1.5k) mix wire protocol (serde types, event mapping) with process/HTTP lifecycle. Make `codex/{mod,protocol,driver}.rs` and `opencode/{mod,protocol,driver}.rs`: `protocol.rs` is pure (serde types, line/event → `driver.rs` event mapping, no I/O) with its unit tests moved next to it; `driver.rs` owns processes, HTTP, timers. Public API of `so_harness` unchanged (re-export from `mod.rs`).

Acceptance: `cargo test -p so-harness`; `cargo clippy -p so-harness --all-targets --locked -- -D warnings`; `cargo fmt --all --check`.
Out of scope: claude/agy, process.rs, behaviour changes.

## A2. Shared NDJSON session for claude and agy (after A1)

`claude.rs` and `agy.rs` duplicate stream-json NDJSON handling: stdin turn framing, line parsing loop, early-exit/stderr draining (`early_exit_error` in agy vs `startup_failure` in process.rs), error-text classification. Extract one deep module (`ndjson.rs`) with a small interface both drivers use; keep harness-specific flags and `refused` classification in the drivers.

Acceptance: as A1.
Out of scope: codex/opencode, behaviour changes.

## B. so-web through so-supervisor services

`crates/so-web` depends on 8 workspace crates; SPEC §3.2 puts it on top of `so-supervisor`. Handlers in `so-web/src/api/{accounts,agents,workflows,models,runs}.rs` call `Config::load`, `AccountFile::load`, `manage::add` etc. directly. Move that logic into `so-supervisor/src/services/*` (new or existing files) and call it from handlers; drop every `so-web` dependency on `so-accounts`, `so-agents`, `so-harness`, `so-router`, `so-workflow` that becomes unused (keep `so-core`; keep `so-store` only for read queries no service covers, and say which). Remove the duplicated `so-harness` line in `so-web/Cargo.toml`.

Acceptance: `cargo test -p so-web -p so-supervisor`; `cargo clippy --workspace --all-targets --locked -- -D warnings`; `cargo fmt --all --check`.
Out of scope: editing `so-web/tests/api.rs` (it proves behaviour), files under the deferred list, frontend.

## C. Shared test fixtures and sharded test files

Temp `Paths` + `Store` + fake-harness builders are duplicated in `so-supervisor/tests/common/mod.rs`, `so/tests/common/mod.rs` and local `struct Env` in several test files. Create a `publish = false` crate `crates/so-testkit` (dev-dependency only) with the shared builders and use it. Split `so-supervisor/tests/comm.rs` (3.3k) and `so-router/tests/route.rs` (2.7k) into topic files (e.g. `tests/comm/{ask_parent,messages,wait_agent}.rs` via a `tests/comm/main.rs`), keeping every test.

Acceptance: `cargo test -p so-supervisor -p so-router -p so -p so-testkit`; test count per crate not lower than before (report before/after from `cargo test -- --list | grep -c ': test'`); clippy and fmt as B.
Out of scope: `so-web/tests/api.rs` (B depends on it untouched), `so-supervisor/tests/advisor.rs`, test behaviour changes.

## D. Async hygiene outside runs/ (after B)

In `so-supervisor/src/{reconcile,catalog,server}.rs`, `so-supervisor/src/handlers/**` and `so-mcp`: move blocking `std::fs`/`std::process` calls on async paths to `tokio::fs`/`spawn_blocking`; track spawned background loops in `server.rs` with a `JoinSet` (or `TaskTracker`) drained on shutdown; give unbounded channels in `so-mcp` a bound with an explicit full-channel policy, or a comment proving the producer is bounded.

Acceptance: `cargo test -p so-supervisor -p so-mcp`; clippy and fmt as B.
Out of scope: `runs/**`, `so-harness` channels (later batch).
