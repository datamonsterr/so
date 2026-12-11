# Operator connection and account RPCs

## Context

Sorcar talks to SO through `SupervisorClient` over the local socket. It needs to review Runs from other Sessions and to manage accounts. An Inspect connection already reads and cancels across Sessions. The web UI can act in a Run's Session after authenticating its own requests.

## Decision

An Operator connection is an Inspect connection whose `hello` presented the Operator token. The supervisor provisions a persistent 256-bit token in `<config dir>/operator/operator-token` with mode 0600 in a private directory. It compares SHA-256 hashes in constant time. The client reads the file under the same UID.

An Operator connection may accept (including merge), reject, message or cancel any Run. The supervisor uses the target Run's Session for that one call and records the actor as `operator`. The connection stays Sessionless. Inspect connections retain their existing run controls.

The socket adds account list, add, enable, disable, flag, remove and login start, poll and cancel. Account list is available to Inspect connections and Session connections. The remaining account methods require an Operator connection and use the existing account services and harness login plans. The supervisor runs the Codex device login and exposes its URL and bounded redacted output. Harnesses requiring a terminal get a manual command and sign-in status by polling. These methods are socket-only.

## Security consequences

The token stays out of the run environment, logs, events, results and Debug output. The explicit handshake protects cooperative MCP sessions and Run identities from escalating through the protocol. Any process or subagent with the same UID and shell access can read the token file, as with the other per-user SO files.

## Alternatives considered

- **Same-UID peer credentials alone.** The socket is already limited to the current UID. Peer credentials cannot distinguish a GUI from the MCP connections that run as that same UID.
- **Session impersonation.** Binding the GUI to an existing Session would give it that Session's general authority and record actions as coming from its Orchestrator. Per-call scoping keeps operator permissions limited to the listed controls and preserves actor attribution.
