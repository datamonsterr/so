# Set up an SO mesh

Use two trusted Linux hosts with compatible SO builds. Assign each a distinct
`[machine]` name in its own SO config. Windows users need a compatible SO
installation in WSL. Select the WSL supervisor for all operations. Check platform
support before connecting another OS.

## Join and verify

1. On the first host run `so invite`. Share the temporary invitation privately.
   Anyone admitted has operator rights across the mesh, including the ability
   to invite more members. Joining two meshes extends trust to both groups.
2. On the same LAN run `so join CODE --name builder` on the new host. Replace
   CODE with the short code. Compare the displayed identity with the inviter
   before confirming. Local discovery requires multicast connectivity.
3. Across networks use the full link in place of CODE. To avoid retaining it in
   shell history use `read -rs ticket`, then `so join "$ticket" --name builder`,
   then `unset ticket`. Command arguments may be visible to local users. Request
   a fresh invitation if the code or link expires or has already been used.
4. Run `so machines --json` on both hosts. Check the local marker, names, status,
   active and queued counts, cap and status age. A stale sample is historical.
   An unreachable host remains a member. Use `so disconnect builder` to revoke
   membership. A partitioned member receives revocation when it reconnects.

## Transport

For direct-only connectivity configure the following on each member.

```toml
[mesh]
relay = "none"
```

For a private relay, deploy a compatible iroh relay on a reachable host with
a trusted HTTPS certificate and configure `relay = "https://relay.example.org"`
using its actual public URL. Restart the test supervisors and verify the path
on both ends with `so machines`. The relay sees endpoint and network metadata.
QUIC encrypts the payload end to end. SO mesh does not need a Sorcar cloud
account. Direct-only mode may prevent connections across NAT.

## Scheduling

Use `so machine set builder cap 2`, `so machine set builder priority 3` and
`so machine set builder enabled true`. Check replication on both machines.
For automatic worktree runs set `strategy` under `[mesh.router]`. The integration
build ranks fresh enabled machines with capacity first. Higher priority wins
for `fill_first`. The `round_robin` cursor is per origin. With `agent`, select
a machine explicitly to steer a remote run. The `decider` fallback currently
uses fill-first ordering. Live machine scoring is pending. Use the supervisor
spawn parameter `machine` to pin a run. Check the returned run, review its diff
at the origin and accept only after inspection.

## Login custody and interruption

Run `so account move ACCOUNT builder` for an idle test account. Wait for
confirmation, then check the holder on both hosts. Active runs or interactive
sessions can block transfer. If the current holder is unreachable, restore
connectivity. Never infer fencing from a timeout. Keep real login bytes out
of diagnostics and backups.

During a partition, wait for reconnection and inspect the original run and
its review state before retrying. Work may have partially completed. The
integration build can recover delivery after reconnect. In redispatch mode,
a disconnected worker can be replaced after the configured timeout. The new
worker starts from the latest fetched commit or the original base. Local edits
that never reached the origin may be lost. Named accounts stay pinned.
Cancellation of the previous attempt retries when connectivity returns.

## Reproducible smoke checks

Run `scripts/smoke.sh --mesh` in the source checkout for isolated loopback
tests using temporary profiles and fake harnesses. For a physical smoke
test, repeat the join steps with fresh profiles on a LAN and across networks.
Confirm a pinned and an automatically routed task, a reviewed change and an
idle login move. Interrupt connectivity and verify delivery on reconnect.
Record machine status and result counts only. Repeat the multi-attempt
failover check with a third peer and verify one terminal result.
