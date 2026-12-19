# Ezenki RPC

Ezenki RPC is a compact protocol for fast communication between modules,
runtimes, processes, and services.

It defines symmetric request/reply communication, fire-and-forget requests,
incremental streams, cancellation, session close, and liveness checks. Either
peer may initiate requests. Application payloads and policies remain under the
implementer's control.

## Status

The Go core and separate `go/tcp` stream binding are implemented in the `go/`
module. The standalone Tokio Rust core is implemented in `rust/`; its TCP and
Unix-domain `SOCK_STREAM` binding is available with the optional `tcp` Cargo
feature. Both bindings adopt established connections and use the TCP framing
specification without a protocol handshake.

## Documentation

- [Protocol overview](docs/overview.md) — transport-neutral concepts and
  lifecycle rules.
- [TCP and Unix `SOCK_STREAM` transport](docs/transports/tcp.md) — binary frame
  layouts, flags, examples, and conformance guidance.
- [Go core](go/) — transport-neutral session, request, stream, and cancellation
  APIs.
- [Go usage guide](go/README.md) — setup, requests, streams, cancellation,
  errors, and transport responsibilities.
- [Rust core](rust/) — standalone Tokio library using an application-supplied
  `Transport` implementation.
- [Rust usage guide](rust/USAGE.md) — Tokio setup, request handling, streams,
  deadlines, ownership, and shutdown.
- [Cross-language interoperability tests](tests/interop/README.md) — repeatable
  Go/Rust TCP and Unix socket test matrix.

## Design priorities

- Small binary frames
- Concurrent bidirectional calls
- First-class streaming and cancellation
- Runtime- and payload-encoding independence
- Implementer control over policy
