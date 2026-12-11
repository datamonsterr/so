# Socket `list_runs` and `subscribe` / `unsubscribe`

Status: accepted · 2026-12-11

## Context

External local clients such as `sorcar` embed `so_supervisor::SupervisorClient`
directly over the per-user Unix socket (`so.sock`) instead of scraping the web API or
reading `state.db` out of band. Before this change, the socket protocol exposed
`get_run` (one run at a time) and `wait_agent` (which blocks an in-flight request slot
and ends when listed runs finish or emit an update), with no way to list runs by
filter/page or maintain a long-lived event stream independent of waiting.

Meanwhile, adding new tools to the MCP surface (`so-mcp`) costs tokens on every
orchestrator turn (`tools/list`, SPEC 13.1), and these primitives are intended for
socket clients rather than LLM tool calls.

## Decision

Add three JSON-RPC methods to `so_core::proto` and `so-supervisor` only (no MCP tools
in `so-mcp`, and no change to `so runs list`):

- **`list_runs`**: queries `state.db` in one SQLite query (`Store::query_runs_page`)
  with filters (`states`, `session`, `repo` matching `worktree_repo` or `cwd` at/under
  the normalised path, `parent_run`, `since`) and opaque keyset pagination over
  `(created_at DESC, id DESC)` (`limit` default 50, clamped to 1..=500). Returns
  compact `RunSummary` records with a redacted `title` (<=200-char prompt excerpt) and
  never tokens, result bodies, or full prompts.
- **`subscribe` / `unsubscribe`**: opens a non-blocking live stream backed by
  `RunManager::subscribe` / `RunManager::subscribe_all` (no parallel event bus),
  returning `{subscription_id}` immediately and pushing `subscription/event`
  notifications (`{subscription_id, seq, event}` with `event.data` redacted via
  `so_core::redact::redact_json`). Capped at 16 active subscriptions per connection.
  Forwarding tasks do not occupy an in-flight request slot and use non-blocking
  `try_send` on the connection writer queue; when the queue is full, dropped events
  are counted and reported via `subscription/lagged {subscription_id, dropped}` so the
  client can resync with `list_runs`. Subscriptions end on `unsubscribe`, connection
  close (`ConnCtx::closed`), or supervisor shutdown.
- **Visibility (SPEC 20)**: all three methods are in `INSPECT_METHODS`. Inspect
  connections see all sessions/runs; depth-0 session connections see only their own
  session (a `list_runs` `session` filter naming another session returns an empty
  page); run callers see only themselves and their descendants (including descendants
  spawned after `subscribe`, checked via the parent chain at delivery).

## Consequences

- Socket clients (`SupervisorClient::list_runs`, `subscribe`, `unsubscribe`) can load
  initial state and follow live updates alongside `wait_agent` without touching
  `state.db` directly or inflating MCP tool schemas.
- Store migration V13 adds `(created_at DESC, id DESC)` and
  `(session_id, created_at DESC, id DESC)` indexes on `runs`.
- Slow socket readers lose intermediate subscription notifications cleanly with an
  explicit lag count rather than stalling the writer or disconnecting `wait_agent`.
