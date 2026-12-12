# Security Policy

## Supported versions

Security fixes apply to the latest release on [datamonsterr/so](https://github.com/datamonsterr/so/releases).

## Reporting a vulnerability

Please report security issues privately through GitHub Security Advisories:

https://github.com/datamonsterr/so/security/advisories/new

Do not open a public issue or post credentials, tokens, or supervisor logs.

For details on how SO handles credentials, process isolation, local sockets, and permissions, see the [security model guide](docs/guide/security.md).

## Mesh exposure

Enabling Mesh makes the supervisor reachable over iroh. An Invite grants the other Machine membership. Every member has Operator rights on every other member, including control of runs and the ability to create Invites. Treat an Invite link like a password until it expires.

`so disconnect` revokes the member’s key immediately on the local Machine and removes the matching membership on the other Machine when reachable. Revocation in US-01 is bilateral. Mesh-wide revocation arrives in US-03.
