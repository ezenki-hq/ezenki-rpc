# Ezenki RPC

Ezenki RPC is a compact protocol for fast communication between modules,
runtimes, processes, and services.

It defines symmetric request/reply communication, fire-and-forget requests,
incremental streams, cancellation, session close, and liveness checks. Either
peer may initiate requests. Application payloads and policies remain under the
implementer's control.

## Status

Ezenki RPC is currently a protocol specification. The first transport binding
targets TCP and Unix-domain `SOCK_STREAM` sockets. Rust, Go, WASM, and other
integrations are planned but are not implemented yet.

## Documentation

- [Protocol overview](docs/overview.md) — transport-neutral concepts and
  lifecycle rules.
- [TCP and Unix `SOCK_STREAM` transport](docs/transports/tcp.md) — binary frame
  layouts, flags, examples, and conformance guidance.

## Design priorities

- Small binary frames
- Concurrent bidirectional calls
- First-class streaming and cancellation
- Runtime- and payload-encoding independence
- Implementer control over policy
