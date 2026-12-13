# Machine routing picks a machine before the account route

Status: proposed · 2026-12-13

## Context

With a mesh (ADR-0022), a spawn first needs a Machine. The person wants a cap for each Machine and a choice of strategy: round robin, fill one Machine before the next, let the orchestrating agent choose, or ask a fast decider model with a written instruction.

## Decision

1. **Two stages.** Machine routing picks the Machine. The existing route (SPEC 8.3: levels, eligible models, accounts) then runs on that Machine against the accounts it can use: accounts it holds, plus accounts whose Holder has no active run on them, which are moved first (ADR-0023). Accounts the Machine already holds are preferred.
2. **Each Machine has a cap.** `machines/<name>.toml` sets `cap` (the most concurrent runs on that Machine, default that Machine's `limits.global_cap`), `priority`, `enabled` and an optional `description`. A Machine at its cap, disabled or unreachable is not eligible. Eligibility is read from the pushed Status (ADR-0025 §2), and the target enforces the cap when the run arrives (ADR-0025 §9).
3. **The strategy is configurable.** `[mesh.router] strategy`:
   - `fill_first` (default): the highest `priority` eligible Machine, with the local Machine winning ties.
   - `round_robin`: rotates through the eligible Machines in name order. The cursor is kept on the origin Machine.
   - `agent`: the orchestrator passes `spawn_agent(machine: "<name>")`. Without it the run stays local. `list_machines` (MCP) gives the agent each Machine's name, description, load, cap and Held accounts.
   - `decider`: an OpenRouter Decisions call with a `choice` question. Its criteria map each eligible Machine name to its `description` and current load (`2/4 runs`). Its instructions are `mesh.router.instruction`, and `state` holds the task text. It uses the same key, model, timeout and fallback chain as SPEC 8.3, and `mesh.router.min_confidence`. A rejected or failed answer falls back to `fill_first`.
4. **A pin beats the strategy.** `spawn_agent(machine: ...)` works under every strategy. Pinning an account sends the run to the account's Holder unless `machine` is also given, in which case the account moves.
5. **Failover moves to the next Machine.** If the chosen Machine's route finds no eligible choice, or the Peer channel fails before the run starts, the run tries the next Machine in `fill_first` order. Each attempt is recorded. `route --explain` and the run report show the Machine stage.

## Considered options

- **One flat route over every (Machine, account) pair.** It mixes two decisions, makes the decider see account names (against ADR-0006) and is harder to explain. Rejected.
- **Least-loaded only.** It is `fill_first` with a tie-break on load, so no separate strategy is added. The person can still configure it by giving Machines equal priority.

## Consequences

- The decider sees only Machine names and descriptions written by the person, plus load. It sees no account names or usage, which keeps the privacy property of ADR-0006.
- A Machine's cap and an account's cap both apply. The tighter one wins.
