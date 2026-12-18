# Ezenki RPC

Ezenki RPC is a compact protocol for fast communication between modules,
runtimes, processes, and services.

It defines symmetric request/reply communication, fire-and-forget requests,
incremental streams, cancellation, session close, and liveness checks. Either
peer may initiate requests. Application payloads and policies remain under the
implementer's control.

## Status

The transport-neutral Go core is implemented in the `go/` module. A standalone
transport-neutral Tokio Rust core is implemented in `rust/`. TCP and Unix-domain
`SOCK_STREAM` bindings are planned separately; neither core includes a wire
binding yet.

## Documentation

- [Protocol overview](docs/overview.md) — transport-neutral concepts and
  lifecycle rules.
- [TCP and Unix `SOCK_STREAM` transport](docs/transports/tcp.md) — binary frame
  layouts, flags, examples, and conformance guidance.
- [Go core](go/) — transport-neutral session, request, stream, and cancellation
  APIs.
- [Rust core](rust/) — standalone Tokio library using an application-supplied
  `Transport` implementation.

## Design priorities

- Small binary frames
- Concurrent bidirectional calls
- First-class streaming and cancellation
- Runtime- and payload-encoding independence
- Implementer control over policy
