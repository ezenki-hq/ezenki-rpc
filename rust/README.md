# ezenki-rpc

Transport-independent asynchronous core for Ezenki RPC. It provides logical
protocol frames and a Tokio session over an application-supplied transport.
No wire codec or transport binding is included.

## Use

Implement `ezenki_rpc::Transport` for the desired connection and pass it to
`Session::initiate` as `Arc<dyn Transport>`. Either peer may call
`Session::start_request` or `Session::call`; received requests arrive through
`IncomingRequests`. The compiling in-memory example demonstrates setup and a
request/reply exchange.

Streams and application error replies carry opaque `Vec<u8>` payloads. The
request receiver owns stream and request cancellation. Cancellation commands
are retransmitted at the configured interval until acknowledged. A session
cancellation temporarily blocks new local requests until its matching
acknowledgment. IDs canceled by the protocol remain retired for that session.

Application code decides when it expects no additional streams before sending
a Reply. Delivery queues are unbounded; applications should consume requests
and streams and apply their own resource policy. Dropping an async wait does
not undo an operation already admitted to the session. Dropping the last
session, receiver, or request handle closes the transport. `close` sends a
terminal Close frame; `abort` stops the session without a Close frame.

The default Cargo feature set is empty. Future transport adapters can be
provided behind independent features. Licensing is not yet specified in this
repository; resolve it before distributing packages. Validation used
rustc/cargo 1.100.1; this crate does not declare an MSRV.

## Protocol sources

- [Protocol overview](https://github.com/ezenki-hq/ezenki-rpc/blob/main/docs/overview.md)
- [TCP and Unix stream transport specification](https://github.com/ezenki-hq/ezenki-rpc/blob/main/docs/transports/tcp.md)
- [Go core reference](https://github.com/ezenki-hq/ezenki-rpc/tree/main/go)
