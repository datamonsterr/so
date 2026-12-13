# Security Policy

## Supported versions

Security fixes apply to the latest release on [datamonsterr/so](https://github.com/datamonsterr/so/releases).

## Reporting a vulnerability

Please report security issues privately through GitHub Security Advisories:

https://github.com/datamonsterr/so/security/advisories/new

Do not open a public issue or post credentials, tokens, or supervisor logs.

For details on how SO handles credentials, process isolation, local sockets, and permissions, see the [security model guide](docs/guide/security.md).

## Mesh exposure

Enabling Mesh makes the supervisor reachable over iroh. An Invite grants the other Machine membership. Membership is transitive. Every member has Operator rights on every other member, including control of runs and the ability to create Invites. Joining two Meshes grants those rights to the members of both Meshes. Treat an Invite link like a password until it expires.

`so disconnect` revokes the member’s key immediately on the local Machine. A signed tombstone spreads through the Mesh. Each receiving Machine closes the revoked Machine’s Peer channel and refuses its key. During a partition, a Machine continues to trust its locally known members until it receives the tombstone. An old membership entry cannot undo a newer tombstone.
