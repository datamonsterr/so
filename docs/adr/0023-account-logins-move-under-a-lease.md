# Account logins move between machines under a lease

Status: proposed · 2026-12-13

## Context

The person wants account definitions and the logins themselves to be available on every Machine in the mesh (ADR-0022). The harness logins are OAuth sessions with rotating refresh tokens: Codex `auth.json`, Claude `.credentials.json`, opencode `auth.json` and agy `oauth_creds.json`. When two copies of one login both refresh, the first refresh invalidates the other copy, and that Machine has to sign in again. So a login can be live on only one Machine at a time.

## Decision

1. **Definitions are replicated automatically.** Account `.toml` files hold no secrets. Every `account add`, `import`, `remove`, `enable`, `disable`, `flag` and sign-in is written to the shared Mesh log (ADR-0025 §7), and a new member receives all of them when it joins. Each Machine writes its own wrapper. The Holder keeps local home and binary overrides. Replicas create an empty managed credential home and resolve the harness binary locally. A creation carries the full definition in one signed setting alongside its Holder claim. The first claimant supplies the whole initial definition when names collide. The losing Machine preserves its TOML under `mesh/conflicts/` and keeps its original credentials. If it later becomes Holder, it uses the default home. Local definitions that exceed Mesh wire or log limits stay standalone and get a diagnostic on join and account listing rather than stopping adoption of other accounts. Operator flags replicate per pool, while automatic quota cooldowns and usage stay local.
2. **Each login has exactly one Holder.** Every account records `holder = "<machine>"` and its epoch. A new account or an account adopted on join starts at epoch 1 with its originating Machine as Holder. Only the Holder has the login files, and only the Holder may launch the account. The Holder's caps, headroom and usage probes apply unchanged, because an account is never live in two places.
3. **A move transfers the login.** `so account move <name> <machine>`, or an automatic move during routing (ADR-0024). The Holder does the work, in this order:
   - it locks the account against launches and logins, then requires that it has no active runs, interactive sessions or running login;
   - it reads that harness's auth files and sends them over the Peer channel;
   - the target writes them with mode 0600 (temporary file, fsync, rename) and acknowledges;
   - only then does the Holder append `holder {target, epoch+1}` to the shared log;
   - its projection of that claim deletes its own copy and releases the lock.

   The move is fenced by a Holder epoch (ADR-0025 §8). Until the claim is written the old Holder stays the Holder with its files intact, so any failure, a lost channel included, is a rollback with nothing to repair. A second move of the same account while one is under way fails with `move_in_progress`. The SPEC lists the auth files for each harness, and nothing else in the home is moved: no session history and no config.
4. **The wrapper on a non-Holder refuses.** `so exec` on another Machine exits with status 1 and prints `account <name> is held by <machine>; run: so account move <name> <this-machine>`.
5. **The Claude login on macOS is out of scope.** It lives in the Keychain. The mesh is Linux-only.

## Considered options

- **Copy the login everywhere.** Rejected. Rotating refresh tokens make copies invalidate each other within hours.
- **Keep logins fixed on their Machine and route runs to them.** Safe, but it does not meet the request that logins be usable on any Machine.
- **Proxy the harness's token refresh through the Holder.** Would need a per-harness auth proxy. Too invasive.

## Consequences

- Auth files cross the wire only inside the Peer channel (end-to-end encrypted QUIC). They are never logged, never written to events and never stored in `state.db`. Redaction covers the move RPC.
- A resumed run whose native session is on an old Holder can be joined only after its account moves back. The run report names the Machine.
- A Machine that is offline holds its accounts until it returns. `so account move <name> <machine> --force` reassigns the Holder without the files, so the person must sign in again on the target. Only an unreachable Holder is bypassed, and its login is discarded: the old Holder deletes its copy when it returns.
- Removing a Machine from the Mesh bars its entries (ADR-0022 §4). If it was the account's creator or the Machine that handed the account over, its move claim goes with its definition, and the account then follows the claims that remain. Hand accounts over before disconnecting a Machine.
