# Mesh: machines pair with a code or link and talk over iroh

Status: proposed · 2026-12-13

## Context

One person runs SO on several Linux machines. Each machine has its own supervisor, `state.db` and accounts (ADR-0001, ADR-0002). They want to add a machine with one command and no setup: no SSH config, no keys to copy, no ports to open. A short code or a link should be enough. After that they want every machine in one web UI and runs dispatched to whichever machine has room. The machines may be on the same LAN, on Tailscale, or on different networks.

An earlier draft of this ADR used the system `ssh`. It was rejected because every pair of machines needed working SSH config both ways, which is the setup the person wants to avoid.

The supervisor socket already supports what a remote peer needs: an Operator connection (ADR-0020) that can manage accounts and control any Run, plus `list_runs` and `subscribe` (ADR-0019).

## Decision

1. **Transport is iroh (QUIC, dial by public key).** Each Machine has a persistent ed25519 secret key in `<config dir>/mesh/secret.key` (mode 0600). The public key is its endpoint id. While the Mesh is enabled, the supervisor runs one iroh endpoint with ALPN `so/peer/1`. Connections are end-to-end encrypted, iroh punches through NAT where it can, and otherwise traffic goes through a relay.
   - **Address lookup:** mDNS for the LAN and iroh's DNS lookup for other networks.
   - **`mesh.relay`:** `default` uses n0's public relays; a URL uses a relay the person runs; `none` keeps the Mesh to the LAN only, so nothing leaves the network.
   - The supervisor socket and the web UI still bind only to the local machine.
2. **Only members get in.** The endpoint accepts a connection only from an endpoint id in the member list, or from the other side of a live Invite during pairing. A member's connection opens a Peer connection on the local supervisor. It can make every Operator call (ADR-0020) plus `peer_spawn`, the Mesh methods and account move. An Operator connection alone cannot spawn, so remote runs live in a per-origin remote session on the target (SPEC 22.6). Each `machine_id` is its endpoint id.
3. **Pairing uses an Invite.** On any member, `so invite`, or "Add machine" in the web UI, creates an Invite. It is single-use and valid for 10 minutes. It shows two ways to join:
   - **A code** such as `7-cobalt-otter`, used with `so join 7-cobalt-otter` on a machine on the same LAN. The new machine finds the inviter over mDNS, and both sides prove they know the code with SPAKE2 before they exchange endpoint ids. A wrong code cannot be guessed offline. Three failed attempts cancel the Invite.
   - **A link** such as `so join 'so://join/<ticket>'`, which works across networks. The ticket carries the inviter's endpoint id, relay URL and a 128-bit secret. The web UI also shows it as a QR code.

   `so machines` lists the members. Members are stored in `<config dir>/machines/<name>.toml`.
4. **Joining is transitive: one join connects everyone.** Membership is a single set shared by the whole Mesh. If A joins B and then B joins C, A and C are members of each other with no further step. The same holds for any number of Machines. Joining two existing Meshes merges them: when any Machine of mesh X pairs with any Machine of mesh Y, every Machine of X and Y becomes a member of every other.
   - **Membership log.** Each Machine keeps a membership log. An entry is either `joined` (endpoint id, name) or `left` (endpoint id). Each entry is signed by the Machine that wrote it, and carries a Lamport timestamp. The member set is the result of replaying the log. A `left` entry is a tombstone, so a disconnected Machine is never brought back by an old copy of the log.
   - **Spreading.** After a pairing, the two sides exchange full logs, and each side pushes the merged log to every member it knows. Every member does the same whenever it learns new entries. On every Peer channel connect, and every 60 s, Machines compare log hashes and swap any missing entries. A member that was offline therefore catches up the next time it reaches any member.
   - **Reachability.** An endpoint id is enough to dial a Machine, because iroh finds its address over mDNS, DNS or a relay. So a Machine that has never paired directly with another can still connect to it. Each Machine dials every member it learns about. `so machines` shows `connected`, `relayed` or `unreachable` for each one.
   - **Names.** When two Machines carry the same name, the one with the later `joined` entry gets a `-2` suffix everywhere, and the change is announced.
   - **Leaving.** `so disconnect <name>` writes a `left` entry. It spreads like any other entry, and every member closes that Machine's channel and refuses its key.
5. **The origin Machine keeps a Remote run record.** A run dispatched to Machine B is owned and supervised by B's supervisor; B's `state.db` is the record of truth. The origin keeps a Remote run row (`machine`, `remote_run_id`) in its run tree, and keeps one Peer channel (a QUIC connection) open to each Machine. It uses that channel to relay `subscribe` events, `result` and messages, `cancel` and the review gate. If the connection drops, it reconnects with backoff and the run keeps going on B. Nested spawns from a remote run go through B's own Machine routing.
6. **The repo moves as git bundles.** Before a remote run, the origin sends a `git bundle` of the base commit over the Peer channel. The bundle is incremental against what B's Repo cache (`mesh.repo_cache`, default `~/.cache/so/repos/<repo-id>.git`) already has. B makes the run's worktree from that cache. `get_run(diff)` and `accept_run(merge: true)` first pull the run branch back the same way. B needs no forge credentials and can run on unpushed commits. A dirty tree is not carried over, as with local runs (SPEC 7.3).
7. **Joining a remote run is done on its Machine.** A remote run's `join_command` names the Machine and gives the command to run there. Attaching through the Mesh is out of scope for v1.
8. **The web UI shows the whole mesh.** The local UI asks every reachable Machine over its Peer channel. It has a Machines page (status, direct or relayed, load against the Machine cap, Held accounts, version, Add machine) and a Machine column on runs. A run's detail and timeline are proxied from the Machine that owns the run.

## Considered options

- **The system `ssh`.** It needs no new dependency, but every pair of Machines needs SSH config and keys both ways. Rejected by the person as too much setup.
- **A supervisor TCP listener with TLS and our own pairing.** Same idea as iroh, but without NAT traversal, relays or address lookup. We would be rebuilding iroh.
- **Tailscale only.** Very simple when everyone uses Tailscale, but it makes Tailscale a hard requirement. iroh works on a tailnet too.
- **magic-wormhole for the code.** It needs its own rendezvous server, and its EUPL-1.2 license needs checking against `deny.toml`. SPAKE2 over the iroh connection we already have does the same job.
- **Sign-in with GitHub.** Machines signed in to the same GitHub account would find each other through a private gist that lists member endpoint ids. This adds a GitHub token as a way to join the Mesh. It is deferred to a follow-up (plan T10) and layered on top of Invites.

## Consequences

- **Pairing rollout.** US-01 uses a dedicated `so/invite/1` ALPN and bilateral member files. US-03 adds signed log exchange and transitive membership.
- **New dependency.** iroh 1.x (MIT or Apache-2.0) with mDNS address lookup. `cargo deny` must pass.
- **Relays.** With the default relays, n0 sees endpoint ids and IP addresses but not traffic, which is end-to-end encrypted. n0 describes its public relays as having no SLA, so the guide documents `mesh.relay = none` for LAN-only use and how to self-host a relay.
- **Exposure.** A Machine now accepts network connections, but only from member keys and only on SO's ALPN. Any member controls every member, with Operator rights. `so disconnect` revokes a member, and SECURITY.md says both.
- **Membership travels between members.** Everyone learns about a new member from the others, so any one compromised member can add a Machine. Members accept signed log entries only from members they already know. Revoking a member is one `so disconnect` on any Machine.
- **Offline Machines.** A Machine that is offline shows as `unreachable`. Its runs keep going and sync up when it comes back.
- **Versions.** Peer protocol versions must match within a major version. A mismatch refuses the connection and prints the `so` versions on both sides.
