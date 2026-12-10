---
name: subagent-driven-development
description: Use when executing implementation plans with independent tasks in the current session. Dispatches each task through the SO MCP tools with a review gate, spec review and code quality review.
---

# Subagent-Driven Development

Execute a plan one task at a time: dispatch a fresh `implementer` run through SO (held at the review gate), run `spec-reviewer` then `code-quality-reviewer`, send fixes back via `reject_run`, and land with `accept_run(merge: true)`.

**Continuous execution:** Do not pause between tasks; stop only on an unresolvable `BLOCKED`, genuine ambiguity, or after all tasks complete.

## Before the First Task

1. Load `use-so-mcp` and check `so status` (CLI first). If SO fails or no non-Claude account has headroom, use [Native Fallback](#native-fallback).
2. Commit a plan with goal, acceptance criteria (commands that must pass), and out-of-scope items per task.
3. Work in a feature branch checkout (never `main` without explicit user consent) and keep tracked files clean while runs are open (`accept_run(merge: true)` refuses dirty or switched checkouts).
4. Read the plan once, extract every task with its full text and context, and create the task list.

## The Process

```dot
digraph process {
    rankdir=TB;

    subgraph cluster_per_task {
        label="Per Task";
        "spawn_agent implementer (./implementer-prompt.md)" [shape=box];
        "wait_agent: question?" [shape=diamond];
        "send_message(kind: answer)" [shape=box];
        "Run at pending_review; read status" [shape=box];
        "get_run(diff: true): worktree, branch, base" [shape=box];
        "spawn_agent spec-reviewer (./spec-reviewer-prompt.md)" [shape=box];
        "compliant?" [shape=diamond];
        "reject_run(implementer, spec issues)" [shape=box];
        "spawn_agent code-quality-reviewer (./code-quality-reviewer-prompt.md)" [shape=box];
        "approved?" [shape=diamond];
        "reject_run(implementer, quality issues)" [shape=box];
        "accept_run(merge: true); mark task complete" [shape=box];
    }

    "Read plan, extract all tasks with full text, note context, create task list" [shape=box];
    "More tasks remain?" [shape=diamond];
    "Final code-quality-reviewer run for the whole branch" [shape=box];
    "cargo test --workspace, then finish the branch" [shape=box style=filled fillcolor=lightgreen];

    "Read plan, extract all tasks with full text, note context, create task list" -> "spawn_agent implementer (./implementer-prompt.md)";
    "spawn_agent implementer (./implementer-prompt.md)" -> "wait_agent: question?";
    "wait_agent: question?" -> "send_message(kind: answer)" [label="yes"];
    "send_message(kind: answer)" -> "wait_agent: question?";
    "wait_agent: question?" -> "Run at pending_review; read status" [label="finished"];
    "Run at pending_review; read status" -> "get_run(diff: true): worktree, branch, base";
    "get_run(diff: true): worktree, branch, base" -> "spawn_agent spec-reviewer (./spec-reviewer-prompt.md)";
    "spawn_agent spec-reviewer (./spec-reviewer-prompt.md)" -> "compliant?";
    "compliant?" -> "reject_run(implementer, spec issues)" [label="no"];
    "reject_run(implementer, spec issues)" -> "wait_agent: question?" [label="fresh spec review after"];
    "compliant?" -> "spawn_agent code-quality-reviewer (./code-quality-reviewer-prompt.md)" [label="yes"];
    "spawn_agent code-quality-reviewer (./code-quality-reviewer-prompt.md)" -> "approved?";
    "approved?" -> "reject_run(implementer, quality issues)" [label="no"];
    "reject_run(implementer, quality issues)" -> "wait_agent: question?" [label="fresh quality review after"];
    "approved?" -> "accept_run(merge: true); mark task complete" [label="yes"];
    "accept_run(merge: true); mark task complete" -> "More tasks remain?";
    "More tasks remain?" -> "spawn_agent implementer (./implementer-prompt.md)" [label="yes"];
    "More tasks remain?" -> "Final code-quality-reviewer run for the whole branch" [label="no"];
    "Final code-quality-reviewer run for the whole branch" -> "cargo test --workspace, then finish the branch";
}
```

### Per task

1. Spawn `implementer` (`./implementer-prompt.md`) from the feature checkout with `review: true, checks, output_schema, wait: false`.
2. Wait with `wait_agent(runs: [run], include_progress: false, timeout_ms: 1800000)`, answering `question` updates via `send_message(run, text, kind: "answer")` until `finished`.
3. At `pending_review`, handle `status` (below); if `failed_checks` is set (checks failed twice), `reject_run` with the check output or treat as `BLOCKED`.
4. Call `get_run(run, diff: true)` to get `worktree`, `branch`, and `diff.base`, and skim the diff directly.
5. Spawn `spec-reviewer` (`./spec-reviewer-prompt.md`) with `cwd: <worktree>`; on `compliant: false`, `reject_run` with the issues and re-run a fresh `spec-reviewer` with earlier issues listed until compliant.
6. After spec compliance passes, spawn `code-quality-reviewer` (`./code-quality-reviewer-prompt.md`) with `cwd: <worktree>`; `reject_run` on Critical/Important issues and re-review until `approved: true` (decide Minor issues yourself).
7. Land with `accept_run(run, merge: true)` (if refused, fix the named cause—dirty checkout, wrong branch, dirty worktree, or conflict—and accept again), then mark the task complete.

### After all tasks

1. Spawn a final `code-quality-reviewer` with `cwd` set to the feature checkout and `base` set to `git merge-base main HEAD`; send any fixes through a new implementer run.
2. Run `cargo test --workspace` once in the feature checkout.
3. Finish the branch with `superpowers:finishing-a-development-branch`.

## Model Selection

Follow `CLAUDE.md` ("Implementation workflow") for `harness: auto`, no `model`/`effort` on first dispatch, and never selecting `claude` or Claude accounts for subagents.

- Never dispatch `implementer-haiku` or `implementer-sonnet` through SO (they exist for the native fallback).
- `route(prompt, agent)` previews routing; `spawn_agent` routes itself.
- Escalate with a higher-level `model` ref from `so levels list` (CLI), which also sets harness and effort.

## Handling Implementer Status

- **DONE:** Proceed to spec review.
- **DONE_WITH_CONCERNS:** Address correctness or scope doubts before review; note observations and proceed.
- **NEEDS_CONTEXT:** Send missing context via `send_message` (counts as a rejection at the gate and resumes the run).
- **BLOCKED:** Send context via `send_message` if missing info; `cancel_agent` and re-dispatch with a higher-level model ref if reasoning-bound; cancel and split if too large; escalate to the human if the plan is wrong. Never force the same model to retry unchanged.

## Parallel Tasks

Independent tasks touching disjoint files may run concurrently (each gets its own worktree):

- Spawn each implementer with `wait: false`, then batch active run IDs in `wait_agent(..., include_progress: false, timeout_ms: 1800000)`.
- Review each run normally and land one at a time with `accept_run(merge: true)`.
- On merge conflict, `reject_run` and tell the implementer to merge the feature branch into its branch, resolve, and commit. Account caps queue excess runs in `queued`.

## Native Fallback

When SO is unavailable, use the `Agent` tool with `.claude/agents/`:

| Role | `subagent_type` |
|---|---|
| Mechanical implementation (1–2 files, complete spec, isolated functions) | `implementer-haiku` |
| Integration/judgment implementation (multi-file, debugging, pattern matching) | `implementer-sonnet` |
| Spec compliance review | `spec-reviewer` |
| Code quality review and final review | `code-quality-reviewer` |

- Reuse the template briefs without `spawn_agent` fields or `output_schema`.
- Do not pass `model` or `effort` (pinned in agent files and enforced by `.claude/hooks/enforce-subagent-models.py`).
- Run one implementer at a time on the shared feature checkout; reviewers inspect `BASE_SHA..HEAD_SHA`.
- Send fixes via `SendMessage`; re-dispatch blocked `implementer-haiku` tasks to `implementer-sonnet`, or split/escalate if `implementer-sonnet` is blocked.

## Prompt Templates

- `./implementer-prompt.md`
- `./spec-reviewer-prompt.md`
- `./code-quality-reviewer-prompt.md`

## Integration

- **Required skills:** `use-so-mcp`, `superpowers:writing-plans`, `superpowers:finishing-a-development-branch`
- **Subagents:** `superpowers:test-driven-development`
