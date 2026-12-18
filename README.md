# Ezenki RPC

Ezenki RPC is a compact protocol for fast communication between modules,
runtimes, processes, and services.

It defines symmetric request/reply communication, fire-and-forget requests,
incremental streams, cancellation, session close, and liveness checks. Either
peer may initiate requests. Application payloads and policies remain under the
implementer's control.

## Status

The transport-neutral Go core is implemented in the `go/` module. The first
transport binding targets TCP and Unix-domain `SOCK_STREAM` sockets and is
planned for a later phase. Rust, WASM, and other integrations are also planned.

## Documentation

- [Protocol overview](docs/overview.md) — transport-neutral concepts and
  lifecycle rules.
- [TCP and Unix `SOCK_STREAM` transport](docs/transports/tcp.md) — binary frame
  layouts, flags, examples, and conformance guidance.
- [Go core](go/) — transport-neutral session, request, stream, and cancellation
  APIs.

## Design priorities

- Small binary frames
- Concurrent bidirectional calls
- First-class streaming and cancellation
- Runtime- and payload-encoding independence
- Implementer control over policy
