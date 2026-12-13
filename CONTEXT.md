# SO

SO (binary `so`; deprecated alias `superorchestrator` kept for one release) lets one coding agent delegate work to other coding agents (Codex, Antigravity, OpenCode, Claude) across many logged-in accounts, and records every delegation so it can be traced.

## Language

### Agents and work

**Orchestrator**:
The coding agent that the user drives directly and that delegates work through the MCP tools. It sits at depth 0.
_Avoid_: Parent session, main agent, controller

**Subagent**:
A coding agent started by SO on behalf of an orchestrator or another subagent.
_Avoid_: Worker, child agent, delegate

**Agent profile**:
A custom agent file (section 10 of SPEC) named by `spawn_agent(agent: "<name>")`. It sets the instructions, tools, skills and default settings of a run. It is orthogonal to the model: any profile can run on any model, and `route` and the decider use the profile `worker` when none is named.
_Avoid_: Role, worker type, persona

**Run**:
One subagent's life from spawn to finish, on one account, with one native session behind it. Runs form a tree through their parent run.
_Avoid_: Job, task, execution

**Checkpoint**:
A named completion criterion supplied when spawning a run. Its id identifies the criterion in the run report, and its text appears in the subagent's Definition of done.

**Run report**:
The structured outcome of a run, including its status, checkpoint evidence and blockers when available. Its source records who produced the report.

**Session**:
One orchestrator's tree of runs, rooted at one connection to SO, such as one Claude Code conversation. An interactive launch through a wrapper is also a session, with no runs.
_Avoid_: Conversation, workspace, trace

**Native session**:
A harness's own resumable conversation behind a run, such as a Codex thread or a Claude session id.
_Avoid_: Thread, harness session, conversation id

**Depth**:
The number of SO spawn hops between a run and the orchestrator. The orchestrator is depth 0 and the deepest allowed run is depth 2. A harness's own built-in subagents do not add depth.
_Avoid_: Level, nesting level

**Supervisor**:
The one per-user SO process that owns every run's harness process and serves the web UI.
_Avoid_: Daemon, server, host, runner

### Harnesses and accounts

**Harness**:
A coding-agent CLI family that SO can drive: `codex`, `agy`, `opencode` or `claude`.
_Avoid_: Provider, backend, tool, CLI

**Account**:
One named login for one harness, backed by its own credential home, such as `codex-acc2`. An account is the unit that is routed, capped and metered.
_Avoid_: Profile, login, credential, worker

**Reserved account**:
An account kept for the orchestrator; auto routing never picks it, but a spawn that pins it may.
_Avoid_: Orchestrator account, held account

**Credential home**:
The folder that holds one account's login and harness state, selected through the harness's own environment variable.
_Avoid_: Home dir, config dir, profile folder

**Wrapper**:
The command on `PATH` named after an account that launches its harness with that account's credential home.
_Avoid_: Shim, alias, launcher

**Pass-through environment**:
The extra inherited environment variable names explicitly allowed by an account's
`pass_env` and the global `accounts.pass_env`, in addition to the baseline
allowlist of supervisor-launched processes. Values come from the supervisor's environment and are not saved in account config. Interactive CLI commands keep the operator's environment.

### Access and identity

**Run identity token**:
The random per-run secret that proves a connection belongs to one run. The supervisor stores only its hash, the run's `so mcp` process presents it in `hello`, and it is rotated when the run is resumed.
_Avoid_: RPC key, run password, session token

**Inspect connection**:
A sessionless, runless connection to the supervisor socket that acts as the operator (the CLI, the terminal UI, the web UI). It is not scoped to a session or subtree, and it is the only kind that may call `ui_start`.
_Avoid_: Admin connection, root connection, operator session

**Subscription**:
A per-connection live event stream opened with `subscribe` on the supervisor socket (up to 16 per connection), delivering redacted `subscription/event` and `subscription/lagged` notifications within the caller's visibility scope until `unsubscribe`, connection close, or supervisor shutdown.
_Avoid_: Event stream, SSE feed (that is the web UI stream)

**Operator connection**:
An Inspect connection that also presented the Operator token.

**Operator token**:
The owner-only persisted secret file that a trusted local client reads to open an Operator connection.

**Login code**:
A single-use browser sign-in secret valid for 60 seconds, minted per `ui_start` call and carried in the login URL fragment. The browser exchanges it for the session cookie; it is never the persistent UI token.
_Avoid_: One-time token, magic link, session key

### Mesh

**Mesh**:
The set of Machines joined by Invites. Joining is transitive, so every member knows and can dial every other member after one join. There is no hub.
_Avoid_: Cluster, fleet, network

**Machine**:
One member of the Mesh: a host with its own supervisor and `state.db`, named uniquely and identified by its iroh endpoint id (a public key).
_Avoid_: Node, host, device, peer (as a noun for the member)

**Peer channel**:
A long-lived iroh QUIC connection between two Machines. It carries the supervisor protocol, and the receiving side treats it as an Operator connection.
_Avoid_: Tunnel, remote socket, link

**Peer connection**:
The supervisor connection a Peer channel opens on the receiving Machine. It has Operator rights, plus remote spawn, the Mesh methods and account move.
_Avoid_: Remote operator, mesh session

**Invite**:
A single-use, 10-minute offer to join the Mesh, created on a member. It is shown as a short code (LAN, checked with SPAKE2) and as a link (any network).
_Avoid_: Pairing token, join key

**Holder**:
The single Machine that holds an account's login files and may launch it.
_Avoid_: Owner, home machine, primary

**Account move**:
Moving a login from its Holder to another Machine. The target writes the files first, then the old Holder records the new Holder with a higher epoch and deletes its own copy. A move requires the current Holder to sign the next epoch. An unreachable Holder keeps the login until it can complete a verified handoff.
_Avoid_: Credential sync, login copy

**Remote run**:
A run that one Machine dispatched and another Machine supervises. The origin keeps a row that points at the run on the Machine that owns it.
_Avoid_: Proxy run, foreign run

**Repo cache**:
A bare git repository on a Machine. The origin sends base commits into it as git bundles, and remote run worktrees are made from it.
_Avoid_: Mirror, remote clone

**Machine routing**:
The stage before the route. It picks the Machine using the strategy (`fill_first`, `round_robin`, `agent` or `decider`) and Machine caps.
_Avoid_: Device routing, host selection

### Routing and usage

**Route**:
The ranked choice of account, model and effort for a piece of work, with a rationale.
_Avoid_: Decision, selection, placement

**Choice**:
One harness, model and effort combination, written as the model ref `harness/model[/effort]` and listed on a level. The ref is its id everywhere (runs, events, route results). Routing picks a choice from the level that the task's complexity falls in, then picks an account for it.
_Avoid_: Option, route option, model config, role

**Model ref**:
The string `harness/model[/effort]` that names a Choice, for example `codex/gpt-6.3-astra/high` or `agy/claude-sonnet-5-5-high/high`. The last segment is the effort only when the harness accepts it; for `opencode` the rest is `provider/model[/variant]`.
_Avoid_: Model id, model name (for the full string)

**Complexity**:
The 0 to 100 estimate of how much reasoning, analysis and multi-step work a task needs. The decider scores it against fixed anchors, or the heuristic estimates it when no decider answers.
_Avoid_: Difficulty, size

**Decision cache**:
The supervisor's in-memory store of accepted decider answers, keyed by the full decider request. A repeat of the same task reuses the answer instead of asking again; the result then has `decider_cached` set and zero usage. It is not a persistent cache and `route eval` never uses it.
_Avoid_: Route cache, prompt cache

**Level**:
A named, operator-defined range of complexity, with the models allowed for tasks in that range, in preference order, or a model tier when it lists none. A level's model list is not a Pool.
_Avoid_: Tier, bucket, band, pool

**level insight**:
The history analysis for one current Level: its complexity distribution, outcomes, model success rates and example tasks.
_Avoid_: Level scorecard

**suggestion**:
A deterministic proposed change to the full level configuration, with a stable id, rationale and diff, validated before it is offered.
_Avoid_: Recommendation

**Advisor run**:
A short, read-only internal run on the highest level's model (or `[advisor] model`) that the supervisor starts when a run needs help. Its answer, the hint, is delivered to the stuck run, which keeps its own model.
_Avoid_: Helper, escalation (escalation hands the problem to the parent)

**Consult**:
One request for an advisor run's hint, with the consult packet (brief, trigger, recent activity, diff, failing output). A run gets at most `advisor.max_consults`.
_Avoid_: Advice call, hint request

**bad outcome**:
A rejected or failed run, or a run that escalated or failed over.
_Avoid_: Unsuccessful outcome

**Pool**:
A separately metered slice of one account's usage, such as agy's Gemini and Claude model families. Most accounts have one pool.
_Avoid_: Family, bucket, quota group

**Headroom**:
How much of an account's 5-hour and weekly usage windows remain.
_Avoid_: Quota left, capacity, budget

**Cap**:
The highest number of runs an account, or the whole system, may have active at once.
_Avoid_: Limit, concurrency limit, max sessions
