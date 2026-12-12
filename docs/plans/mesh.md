# Plan: Mesh of machines

Decisions are in ADR-0022 (transport, membership, Remote runs, repo, UI), ADR-0023 (Holder and Account move), ADR-0024 (Machine routing) and ADR-0025 (latency and consistency). Terms are in CONTEXT.md under "Mesh".

Branch: `datamonsterr/feat-mesh`. Each story is one SO run in its own worktree, landed with `accept_run(merge: true)` after the spec review and the code-quality review.

## Test seam (applies to every task)

Tests run two or three supervisors in one process tree, each with its own `HOME`, `XDG_RUNTIME_DIR` and `XDG_CONFIG_HOME`. They use real iroh endpoints with `mesh.relay = none` and direct loopback addresses, so there is no network, no mDNS and no relay. `so-testkit` gains a `MeshHarness` helper that sets this up. mDNS, relays and real hosts are covered only by the manual smoke test (US-10).

Every story's verification includes:
- `cargo clippy --workspace --all-targets -- -D warnings`
- `cargo test --workspace`
- SPEC.md matches what was built: any change goes into the same branch

## User stories

Each story is a draft PR whose branch holds `docs/plans/mesh/US-NN.md`, with the story, its acceptance criteria (Given/When/Then), the verification commands and what is out of scope. The PRs are stacked: each story's PR is based on the previous story's branch, and the first one is based on the spec PR (`datamonsterr/feat-mesh`). Implementation runs through SO in the story's branch: one SO run per story, reviewed and then merged with `accept_run(merge: true)`.

| Story | Branch | Depends on | Was task |
|---|---|---|---|
| US-01 Join a second machine with a link | `datamonsterr/mesh-us01-join-link` | spec | T1, T2, T3 (link) |
| US-02 Join on the same LAN with a short code | `datamonsterr/mesh-us02-join-code` | US-01 | T3 (code) |
| US-03 One join connects every machine | `datamonsterr/mesh-us03-transitive` | US-01 | T3 (log), Status |
| US-04 Accounts appear on every machine automatically | `datamonsterr/mesh-us04-account-defs` | US-03 | T4 |
| US-05 Use a login on any machine by moving it | `datamonsterr/mesh-us05-account-move` | US-04 | T5 |
| US-06 Run an agent on another machine and review it locally | `datamonsterr/mesh-us06-remote-run` | US-03 | T6 (dispatch, repo, replay) |
| US-07 The Mesh picks the machine | `datamonsterr/mesh-us07-machine-routing` | US-05, US-06 | T7 |
| US-08 Runs survive a lost machine | `datamonsterr/mesh-us08-failover` | US-07 | T6 (failover) |
| US-09 See every machine in the web UI | `datamonsterr/mesh-us09-web-ui` | US-06 | T8 |
| US-10 Set up a Mesh from the guide | `datamonsterr/mesh-us10-docs` | all | T9 |

The stack is linear (US-01 → … → US-10), which satisfies every dependency above.

**Later:** join with GitHub (`so join --github`). Machines signed in to the same GitHub account find each other through a private gist of member endpoint ids. It needs its own ADR before a story, because anyone holding the GitHub token could add a machine.

## Out of scope (whole epic)

macOS and Windows Machines, attaching to a remote run through the Mesh, our own relay service, copying a login to several Machines at once, editing Machine config from the UI, and carrying a dirty worktree to a remote run.
