# SO

Read [SPEC.md](SPEC.md) for what to build, [CONTEXT.md](CONTEXT.md) for the terms, and [docs/adr/](docs/adr/) for decisions already made. Use the glossary terms exactly.

## Implementation workflow

Implementation goes through SO, the tool this repository builds:

- Plan first with goal, acceptance criteria (commands that must pass) and out-of-scope items per task, then implement through `.claude/skills/subagent-driven-development/` and the `use-so-mcp` skill.
- The main session is the orchestrator: it plans, briefs, dispatches, reviews diffs (`get_run(diff: true)`), and lands work (`accept_run(merge: true)`). It does not edit source files itself.
- `.so/agents/` profiles: `implementer` (one task in its own worktree, held at the review gate), `spec-reviewer` and `code-quality-reviewer` (read-only).
- Leave `harness` at `auto` and pass no `model` or `effort` on first dispatch; the router picks. Escalate with a higher-level model ref. Never pick the `claude` harness or a Claude account for a subagent (Claude accounts belong to the orchestrator).
- Do not stop, restart or reinstall the installed `so` while runs are open; its supervisor runs every subagent.
- Fallback when SO is unavailable: native subagents from `.claude/agents/` (`implementer-haiku`, `implementer-sonnet`, `spec-reviewer`, `code-quality-reviewer`). Do not pass `model` or `effort`; `.claude/hooks/enforce-subagent-models.py` enforces the pinned models, effort, and disallowed `general-purpose` subagents.
- Work on a branch or worktree, never on `main` without the user's consent.

## Stack notes

- Rust workspace (`tokio`, `rmcp`, `axum`, `rusqlite`, `clap`, `rquickjs`) with a React + Vite + TypeScript frontend in `web/`.
- Check current docs before coding against any library or harness CLI; do not write APIs from memory.
- Project skills are routed by OtherSkill (`otherskill.config.json`): `backend/rust`, `protocols/mcp`, `frontend/react`, `devops`, `testing`, `security`, `others`.

## Builds and disk

The disk is small and several agents build at once:

- `scripts/check.sh` enforces build profiles, test target-dir lookup, workflow hygiene and the shell allowlist: see `scripts/ci/check-policy.py`.
- Main checkout builds into `~/.cache/cargo-target` (`~/.cargo/config.toml`). Each git worktree (including SO worktrees under `~/dev/so-worktrees/`) must have an untracked `.cargo/config.toml` (`/.cargo/config.toml` is in `.git/info/exclude`) with `[build] target-dir = "/media/storage/cache/cargo-target/<worktree>"`. Never share a target dir between checkouts or set `CARGO_TARGET_DIR`.
- `sccache` wraps `rustc` (`/media/storage/cache/sccache`, 20 GiB cap). Keep incremental builds off so `sccache` can cache artifacts.
- Iterate with `cargo check` (or `cargo clippy`) and `cargo test --no-run`; run `cargo test` for the changed crate when logic is complete, and `cargo test --workspace` once before reporting.
- Run at most one implementer per checkout; concurrent implementers each get their own worktree.

## CI/CD Resource & Push Policy

Treat CI as a final verification gate, not a scratchpad:

1. **Verify locally before pushing:** Run `scripts/check.sh` (or `cargo clippy`, `pnpm lint && pnpm typecheck && pnpm test` while iterating) and confirm it passes before `git push`.
2. **Batch commits:** Commit locally and push only when a logical milestone passes local checks.
3. **Draft PRs first:** Open new PRs with `gh pr create --draft`; mark ready (`gh pr ready`) once local checks pass and implementation is complete.
4. **No unnecessary heavy triggers:** Do not add `e2e` or `bench` labels unless explicitly requested.
