# Windows named pipe transport for the supervisor

## Context

The supervisor in [ADR-0001](0001-per-user-supervisor-owns-runs.md) listens on a
per-user Unix socket. Sorcar uses `so_supervisor::SupervisorClient` and needs
the same local JSON-RPC connection on Windows.

## Decision

Use a duplex byte-mode Windows named pipe at
`\\.\pipe\so-<process token user SID>`. `SO_SOCKET` (or
`SUPERORCHESTRATOR_SOCKET`) accepts a full local pipe name for alternate
instances, including tests. The Unix address resolution, permissions and
stale-socket handling stay in the Unix transport. Both transports carry the
same newline-delimited JSON-RPC requests, responses and notifications.

Clients can resolve the address with
`so_supervisor::transport::Endpoint::for_client()` and pass it to
`SupervisorClient::connect_endpoint()`. The path-based `connect()` and
`connect_or_spawn*()` accept `Endpoint::as_path()` on both platforms. The
spawn callback can use `spawn_daemon_process()` with an executable that
provides the `daemon` subcommand. Windows starts that child detached from the
caller's console and inherits the pipe override from the environment.

The Windows job checks all `so-supervisor` targets and runs the transport
tests natively. The supported Windows surface is the supervisor listener,
library client and autostart with a supplied executable. A Windows `so` binary
with a built-in `daemon` command requires platform gates for `so-web` and the
Unix-only CLI commands. Harness execution, account wrappers and Windows release
packaging are also follow-up work. Disk free-space checks and other-process
identity lookup are unavailable. Files under the Windows config directory
inherit filesystem ACLs.

## Security model

The listener sets `FILE_FLAG_FIRST_PIPE_INSTANCE` on its first instance and
rejects remote clients on every instance. A protected discretionary ACL
grants access only to the current process token user SID, which also owns the
pipe. Before sending RPC data, the client verifies that the server pipe owner
matches its process token user SID. The client limits the server to the
identification impersonation level. An existing pipe can prevent the
supervisor from binding its name. The owner check prevents a different local
user from using such a pipe to receive RPC traffic. Processes running under
the same SID share the local operator boundary.

Before handing a connected instance to the RPC loop, the listener opens the
next instance with the same descriptor. A client retries
`ERROR_PIPE_BUSY` for a bounded interval. Windows releases the pipe name
after its handles close.

The `so-supervisor` crate permits narrowly scoped unsafe calls in its
Windows transport FFI module to query token and pipe ownership and pass
`SECURITY_ATTRIBUTES` to Tokio. The workspace retains its existing
`unsafe_code` policy for other crates.
