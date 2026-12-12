# Mesh: machines join over SSH and run each other's work

Status: proposed · 2026-12-13

## Context

One person runs SO on several Linux machines. Each machine has its own supervisor, `state.db` and accounts (ADR-0001, ADR-0002). They want to join machines into one group with a single command, see every machine in one web UI, and dispatch runs to whichever machine has room. The machines can reach each other over SSH on a LAN, over Tailscale or through a Cloudflare Tunnel. SPEC §1 lists remote hosting of the UI as a non-goal, so no SO port may listen beyond loopback.

The supervisor socket already supports what a remote peer needs: an Operator connection (ADR-0020) that can manage accounts and control any Run, plus `list_runs` and `subscribe` (ADR-0019).

## Decision

1. **SSH is the only transport.** SO runs the system `ssh` binary (`mesh.ssh_command`, default `ssh`) with `BatchMode=yes`. It does not use an SSH library or crypto of its own, and it opens no TCP listener. `~/.ssh/config` handles everything else: Tailscale names and Tailscale SSH, `cloudflared access ssh` as a `ProxyCommand`, jump hosts and keys. SO stores a Machine's address as an SSH destination string such as `dat@gpu-box` or a `Host` alias.
2. **`so peer` is the bridge.** `ssh <dest> so peer` connects stdio to the remote supervisor socket. It starts the supervisor if needed and opens an Operator connection with the remote's own Operator token, which it reads under the same UID. The token never crosses the wire. SSH authentication is the trust boundary: anyone who can SSH in as that user already has that user's files.
3. **Membership is symmetric.** `so connect <dest>` can be run on any member. It:
   - checks that `so` is on the remote `PATH` and that the peer protocol versions match;
   - exchanges Machine identities (a stable random `machine_id` and a unique Machine name);
   - merges both member lists and tells every existing member about the newcomer.

   Each Machine advertises its own destination (`mesh.advertise`, default `$USER@$(hostname)`, which suits Tailscale MagicDNS). The Machine that connects probes the reverse direction and reports `one-way` when the new Machine cannot reach it. `so disconnect <name>` removes a Machine everywhere. Members live in `~/.config/so/machines/<name>.toml`.
4. **The origin Machine keeps a Remote run record.** A run dispatched to Machine B is owned and supervised by B's supervisor; B's `state.db` is the record of truth. The origin keeps a Remote run row (`machine`, `remote_run_id`) in its run tree and keeps one long-lived `so peer` channel per Machine. It uses that channel to relay `subscribe` events, `result` and messages, `cancel` and the review gate. If the channel drops, it reconnects with backoff and the run keeps going on B. Nested spawns from a remote run go through B's own Machine routing.
5. **The repo is pushed, not cloned from a forge.** Before the first remote run for a repo, the origin creates a bare Repo cache on B (`mesh.repo_cache`, default `~/.cache/so/repos/<repo-id>.git`) and `git push`es the base commit over SSH. B makes the run's worktree from that commit. `get_run(diff)` and `accept_run(merge: true)` first `git fetch` the run branch from B. Every connection goes from the origin to B, so B needs no forge credentials and no way back to the origin. A dirty tree is not carried over, as with local runs (SPEC 7.3).
6. **Join commands go over SSH.** A remote run's `join_command` is `ssh -t <dest> <account> resume <id>`.
7. **The web UI shows the whole mesh.** The local UI asks every reachable Machine over its peer channel. It shows a Machines page (status, load against the Machine cap, Held accounts, version) and a Machine column on runs. A run's detail and timeline are proxied from the Machine that owns the run. The UI still binds to loopback.

## Considered options

- **Supervisor TCP listener with mTLS and pairing codes.** Rejected. It brings new crypto, a new pairing flow and an exposed port, and drops the loopback rule. SSH already does all of this, and Tailscale and Cloudflare support it.
- **Hub-and-spoke (one coordinator Machine).** Simpler membership, but it would break "`so connect` on any machine", and the hub would be a single point of failure. Symmetric peers cost one extra broadcast at connect time.
- **The remote clones from the forge.** Every Machine would need forge credentials and network access, and could not run on unpushed commits. Rejected.
- **mDNS auto-discovery.** Does not cross Tailscale or Cloudflare. An explicit `so connect` is enough.

## Consequences

- Each pair of Machines that dispatches in both directions needs SSH working both ways. `so connect` checks this and says so.
- A Machine that is offline shows as `unreachable`. The runs it owns keep going and sync up when it comes back.
- Peer protocol versions must match within a major version. A mismatch refuses the connection and prints the `so` versions on both sides.
- Anyone who can SSH into one member as this user controls every member, because members hold each other's destinations and an SSH agent may be forwarded. This is documented in SECURITY.md.
