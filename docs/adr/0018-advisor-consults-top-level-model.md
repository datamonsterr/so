# Advisor: a read-only top-level model gives stuck runs a hint

Status: accepted · 2026-12-10

## Context

SO already notices when a run is in trouble, but its only response is to hand the
problem to the parent: a stall gets 3 nudges and then `escalated`, failed checks are
re-sent `check_attempts` times and then the run is `blocked`, and harness errors fail
over (quota, auth) or resume once and then fail. Runs are routed to cheap models on
low levels, and many of these failures are a wrong approach that a stronger model
would see at once. The parent (often a Claude orchestrator) is the most expensive place to
solve them.

## Decision

- **Advisor.** When a run needs help, the supervisor starts an **advisor run**: a short,
  read-only, internal SO run in the stuck run's worktree (`isolation: none`, no
  `ask_advisor`, no review, prose result, time-boxed; read-only by instruction, since
  not every harness can restrict tools). It gets a
  **consult packet** (brief, trigger, recent transcript, diff against base, failing
  output) and answers with a hint. The hint is delivered to the stuck run, which keeps
  its own model and session.
- **Model.** `[advisor] model` when set (a model ref); otherwise the first model of the
  level with the highest `max` that starts, with normal account and headroom routing, so
  reserved (orchestrator) accounts are never used. A tier-only top level has no advisor.
- **Triggers.** Stall after unanswered nudges, checks still failing after
  `check_trigger_after` attempts while attempts remain, the `reject_trigger`-th
  `reject_run` (consulted in the background, so the reviewer is not blocked), a process
  that died before its resume-once, and the child tool `ask_advisor(question)`.
- **Limits.** At most `max_consults` (default 2) consults per run, on by default. A
  failed or timed-out advisor run counts as a consult. Once consults are used up, or
  when the advisor fails, today's behaviour applies unchanged (escalate, block, fail).
- Every consult emits `advisor_requested` and `advisor_answered` or `advisor_failed`,
  and the parent gets a message, so a bad outcome stays traceable.

## Rejected

- **Swap the stuck run onto the top model.** Works only within one harness, costs a
  full session on the expensive model, and is escalation rather than a hint.
- **One-shot HTTP call.** Cheap, but the advisor could not read the code, and the top
  level is a harness model ref, not an API model.
