# Mesh latency and consistency rules

Status: proposed · 2026-12-13

## Context

ADR-0022 to ADR-0024 say what the Mesh does. This ADR sets how fast it must be and what stays consistent when several Machines act at once, when connections drop and when Machines go offline. The aims:
- a spawn adds no network round trip when no Account move is needed;
- a Machine cap and an account's single Holder hold under concurrent dispatch;
- no run event is lost across a reconnect.

## Decision

### Latency

1. **Peer channels stay open.** Each Machine keeps one QUIC connection to every member and opens a new stream per call, so there is no handshake per call. iroh starts on a relay and upgrades to a direct path once hole punching succeeds. `so machines` shows which.
2. **Status is pushed, not pulled.** Each Machine pushes a Status record to every member when it changes, sent at once after a quiet 2 s and coalesced to one record per 2 s window otherwise (a receiver also rate limits a member to one record per 200 ms). The record holds run count against cap, the headroom of Held accounts, the Repo cache heads per repo and the version. Machine routing and the web UI read the local copy, so picking a Machine needs no round trip. A Status record older than 30 s marks the Machine `stale`, and routing ranks a stale Machine last.
3. **Repos are pre-warmed.** After a repo's first remote run, the origin sends incremental bundles to every Machine that has that repo's Repo cache. It does this after each `accept_run(merge)` and when the base checkout's HEAD moves, in the background with low priority. A later remote run then usually sends nothing. In the other direction, B sends each new commit on a run branch back to the origin as a small background bundle. This makes `get_run(diff)` instant, and work is kept if B is lost. The first run of a large repo to a new Machine is the only full transfer, and the run report includes the time it took.
4. **Events stream.** Remote run events reach the origin as soon as they are produced, over the open channel.
5. **Account moves are small.** A move transfers only the auth files (a few KB) in about one round trip, plus the Holder's lock. Routing prefers accounts the Machine already holds (ADR-0024 §1), so moves happen only when they are needed.
6. **The decider costs time.** The `decider` strategy adds one OpenRouter call, within `router.jev.timeout`. The other strategies are local and take microseconds.

### Consistency

7. **One shared log replicates all Mesh state.** The membership log of ADR-0022 §4 also carries account definitions, Holder changes and Machine settings (cap, priority, enabled, description). Each entry is signed by its author and carries a Lamport timestamp. Conflicting writes to the same field resolve to the higher `(lamport, endpoint_id)`. Entry ID breaks ties within one author. Every Machine that has seen the same entries computes the same state. The winning Holder claim selects one complete initial account definition. Later account edits and operator flags resolve per field, including the pool for flags. Compaction keeps the latest edit from each author for that field. Removal fences older fields and claims, including sign-in state. The log retains at most 160 account entries per author apart from tombstones, which count toward the shared soft budget. A removal replaces the same author's older entries for the account and can use the space it releases. Home and binary paths, automatic quota cooldowns and usage stay local.
8. **Only the Holder writes Holder changes, with fencing.** Each account has a Holder epoch.
   - Only the current Holder writes the entry that hands the account over. It sets `epoch + 1`, after the target has confirmed that it wrote the files. The Holder handles one move of an account at a time; a concurrent request fails with `move_in_progress`.
   - `--force` (Holder offline) writes `epoch + 1` without the files, from the Machine that asked. The Holder is the claim with the highest epoch; equal epochs resolve by replay order, so concurrent forced claims still give one Holder.
   - A Machine that sees an epoch higher than the one it holds stops launching the account at once and deletes its stale login files.
   - A launch checks the epoch under the same lock as the cap check.
   - So two Machines can never both run an account, even if `--force` is used while the old Holder is cut off but still alive.
9. **The target Machine decides admission.** A Machine cap is enforced by the target Machine itself when a remote spawn arrives, under the same lock as its local caps. The Status copy that the origin used is only a hint. If two origins dispatch to B at the same moment and only one slot is free, B accepts one. The other gets `machine_full`, and its origin fails over to the next Machine (ADR-0024 §5) without counting it as a run failure.
10. **Event replay closes gaps.** Remote events carry B's `seq` (store-wide since US-06, see the note below) and are stored on B as today. The origin records the last `seq` it applied. After a reconnect, or a `subscription/lagged` notice, it calls `subscribe(run, since_seq)`, and B replays the gap from `state.db` before going live. Events from that replay are idempotent by `(run, seq)`.

    *Note, 2026-12-13 (US-06).* The mechanism is a long poll, not `subscribe`. The origin calls `peer_run_events(run, since_seq, wait_ms)`; B answers with the events of the run and of the runs it spawned after `since_seq`, in order, or holds the call up to `wait_ms` for new ones. The origin applies each event and moves its cursor in one transaction (idempotent by `seq`), and sends `peer_ack` afterwards; B keeps the events and the result until the final ack. A forced `lagged` reply, a closed channel and an origin that was offline all resume from the cursor. There is no `subscription/lagged` on the Peer channel, because a missed notice is the failure that replay was meant to close.
11. **Runs keep going through a partition.** B owns its runs. If B is cut off, its runs continue, and the origin shows them as `unreachable` without changing their state. Results reach the origin on reconnect through replay. If the origin is the one that went offline, B keeps the result until it has been acknowledged.
12. **Failover is automatic. The agent does nothing.** Every case is handled by the supervisor, and the parent's `wait_agent` simply returns the result from whichever Machine finished:
    - **Before dispatch:** a Machine that is unreachable or `stale` is skipped by Machine routing.
    - **Dispatch not acknowledged:** if the channel fails or B does not acknowledge within 10 s, the run goes to the next Machine (ADR-0024 §5).
    - **Account failover on B:** quota, auth and harness errors fail over on B itself, as on one Machine (SPEC 8.5).
    - **B lost mid-run:** when B stays unreachable for `mesh.failover.unreachable_after` (default `10m`), the origin starts a new attempt for the run on another Machine.
      - The attempt starts from the same base commit and the same prompt.
      - It routes only to accounts not held by B: logins are never force-moved automatically.
      - If the origin already has commits from B's run branch (see §3), the attempt continues from the last of them instead.
      - The parent gets one `state_changed` event with `reason: machine_unreachable` (for information only), and the run report lists every attempt.
    - **Attempt fencing:** each attempt has a number. If B comes back, the origin cancels B's older attempt, and any result from it is stored as a superseded attempt, never delivered as the run's result. Exactly one result reaches the parent.
    - **Opting out:** `mesh.failover.mode = "wait"` turns off the mid-run re-dispatch for people who prefer to wait for B. Nested runs owned by B are re-dispatched by their own parent run, not by the origin.

## Considered options

- **Ask every Machine for its load at each spawn.** Exact, but it adds one round trip per Machine to every spawn, and an unreachable Machine makes the spawn wait. Rejected in favour of pushed Status plus admission at the target.
- **Consensus such as Raft for Mesh state.** It is strongly consistent, but it needs a majority to be online, and a two-Machine Mesh would stall when one goes offline. The only state that must never diverge is the Holder, and fencing by the Holder covers that. Everything else can converge later.
- **Holder leases with time-to-live.** They need clocks to agree and have edge cases at expiry. A Holder epoch with only-the-Holder-writes needs no clock.

## Consequences

- A Machine that is cut off but still running may do up to `unreachable_after` of work that is then thrown away. That is the price of not stalling the parent.
- Mesh state converges once members can talk again. Membership and settings may differ briefly in between. Holder and Machine caps never go wrong.
- A forced move while the old Holder is cut off but still running means one sign-in on the target. Any run already going on the old Holder keeps its login in memory until it ends. The old Holder blocks new launches as soon as it sees the new epoch. Until then, being cut off from the Mesh also means it receives no remote dispatches.
