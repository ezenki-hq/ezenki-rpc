# Using the Rust core

`ezenki-rpc` provides a transport-independent asynchronous Ezenki RPC session
running on Tokio. Applications supply a transport that exchanges logical
frames. The core does not include a TCP client, listener, payload codec, or
automatic reconnection. The default Cargo feature set is empty; an optional
`tcp` feature provides the TCP and Unix stream frame binding described below.

## Add the crate

For an application next to a checkout of this repository, use a path dependency
(adjust the path for your layout):

```toml
[dependencies]
ezenki-rpc = { path = "../ezenki-rpc/rust" }
tokio = { version = "1", features = ["rt-multi-thread", "macros", "time"] }
```

The Rust import name is `ezenki_rpc`. Run session operations within a Tokio
runtime. The crate uses edition 2021 and does not declare a minimum supported
Rust version. The path dependency does not require a published registry release.

For TCP and Unix-domain stream sockets, enable the optional feature:

```toml
ezenki-rpc = { path = "../ezenki-rpc/rust", features = ["tcp"] }
tokio = { version = "1", features = ["rt-multi-thread", "macros", "net", "time"] }
```

The crate's default feature set remains empty.

## TCP, Unix streams, and TLS-wrapped streams

With `features = ["tcp"]`, `ezenki_rpc::tcp::TcpTransport` frames TCP and
Unix-domain `SOCK_STREAM` connections. It also accepts compatible Tokio
`AsyncRead + AsyncWrite + Unpin + Send + 'static` streams, including an
application-configured TLS stream. Dial or accept the connection, complete TLS
configuration and handshake when applicable, then move the established stream
into `TcpTransport::new`. The constructor adopts and owns it; the Session closes
it on protocol Close or when the last owning session/request handle is dropped.
No extra handshake is exchanged.

```rust
use ezenki_rpc::{tcp::TcpTransport, Session, SessionConfig};
use std::sync::Arc;
use tokio::net::TcpStream;

async fn connect(address: &str) -> Result<Session, Box<dyn std::error::Error>> {
    let stream = TcpStream::connect(address).await?;
    let (session, _incoming) = Session::initiate(
        Arc::new(TcpTransport::new(stream)),
        SessionConfig::default(),
    ).await?;
    Ok(session)
}
```

For Unix sockets, use `tokio::net::UnixStream::connect(path)` on supported
Unix platforms. The same constructor accepts either stream:

```rust
use ezenki_rpc::{tcp::TcpTransport, Session, SessionConfig};
use std::sync::Arc;
use tokio::net::UnixStream;

async fn connect_unix(path: &str) -> Result<Session, Box<dyn std::error::Error>> {
    let stream = UnixStream::connect(path).await?;
    let (session, _incoming) = Session::initiate(
        Arc::new(TcpTransport::new(stream)),
        SessionConfig::default(),
    ).await?;
    Ok(session)
}
```

`TcpTransport` keeps framing internal, handles partial I/O, serializes complete
frames, and closes the connection if active frame I/O is cancelled or malformed
input is received. Cancelling an application wait after request admission does
not cancel that request. Payloads are limited to 65,535 bytes per frame; larger
frames fail without truncation or splitting. `Close` sends one final frame and
closes the stream; `Session::abort` closes without a protocol Close.

Run the local client/server example with `cargo run --features tcp --example tcp_peer`.
The full Go/Rust TCP and Unix interoperability suite is `python3
tests/interop/run.py` from the repository root; Unix cases require Unix sockets.

## Supply a transport

Implement [Transport](src/transport.rs), which is `Send + Sync + 'static`:

| Method | Responsibility |
| --- | --- |
| `initiate(&self) -> TransportFuture<'_, ()>` | Establish or adopt the connection. No protocol handshake is implied. |
| `send(&self, frame: Frame) -> TransportFuture<'_, ()>` | Send a complete logical frame in order. |
| `receive(&self) -> TransportFuture<'_, Frame>` | Receive a complete logical frame in order. |
| `close(&self) -> Result<(), TransportError>` | Close idempotently and unblock pending I/O. |

`TransportFuture` is a boxed, pinned, `Send` future returning a result with
`TransportError`. Use `Box::pin(async move { ... })` and wrap adapter errors
with `TransportError::new(error)`. Sending and receiving must make progress
independently. Preserve successful sends across a following close. Support
dropping pending I/O futures without corrupting framing, since the driver
cancels tasks during shutdown.

Pass a dedicated transport to each session as `Arc<dyn Transport>` and let the
session own protocol I/O. A socket adapter must encode and decode frames
according to the [TCP and Unix stream specification](../docs/transports/tcp.md).
The [mock peer example](examples/mock_peer.rs) shows an in-memory frame exchange:

```sh
cd rust
cargo run --example mock_peer
```

Its channel transport is a demonstration, not a production socket adapter;
implement the close and I/O interruption contract in your own adapter.

## Start a session and consume requests

`Session::initiate` returns a session and its single-consumer incoming request
queue. Either peer may start requests. Keep consuming the queue even if your
application primarily makes outgoing calls.

```rust
use ezenki_rpc::{Error, IncomingRequests, Session, SessionConfig, Transport};
use std::sync::Arc;

async fn connect(transport: Arc<dyn Transport>) -> Result<(Session, IncomingRequests), Error> {
    Session::initiate(transport, SessionConfig::default()).await
}

// Echo operation: the application's schema specifies no incoming streams.
async fn serve_echo(mut incoming: IncomingRequests) -> Result<(), Error> {
    loop {
        let request = incoming.recv().await?;
        if request.no_reply_or_streams() {
            println!("notification: {:?}", request.payload());
            continue;
        }
        request.reply(request.payload().to_vec()).await?;
    }
}
```

After `connect`, run `serve_echo(incoming)` in a Tokio task while using the
session to call the peer. Observe the task's result; the loop returns an error
on terminal session state. This example handles requests sequentially. For
concurrent work, dispatch requests to tasks under your application's resource
limits. `Session` is cloneable, so handlers can initiate reverse requests.

`SessionConfig::default()` retransmits unacknowledged cancellation every second.
Set `cancel_retry_interval` to another positive `Duration` to change that
interval. Zero is rejected.

## Call the peer and set deadlines

`session.call(payload).await` starts a request and waits for its reply.
`session.notify(payload).await` admits a fire-and-forget request: success does
not confirm remote application processing. Check `no_reply_or_streams()` in
the receiver; notifications cannot be replied to, streamed, or cancelled as
requests.

Use an outgoing handle when you need streams or a reply wait that can be
resumed after a timeout:

```rust
use ezenki_rpc::{Error, OutgoingRequest, Session};
use std::time::Duration;

async fn start_with_deadline(
    session: &Session,
) -> Result<(OutgoingRequest, Option<Vec<u8>>), Error> {
    let request = session.start_request(b"hello".to_vec()).await?;
    let payload = match tokio::time::timeout(Duration::from_secs(1), request.reply()).await {
        Ok(result) => Some(result?),
        Err(_) => None, // The request remains active; retain its handle.
    };
    Ok((request, payload))
}
```

If no payload arrived before the deadline, call `request.reply().await` again
later. Dropping a reply wait does not cancel the request. Timing out
`session.call(...)` can leave an admitted request active without returning a
handle. Timing out dispatch itself can also leave an operation committed:
dropping a future does not undo a command already admitted to the session.

There is no outgoing request-cancel method. Only the request receiver can
cancel a request or its streams. Use application-level deadlines or the
broader session cancellation when appropriate. Payloads are opaque owned
`Vec<u8>` values; `IncomingRequest::payload()` borrows its request bytes.

## Send and receive streams

Streams go from the request sender to its receiver. To send incremental data
in the reverse direction, initiate a separate request from that peer. This
example uploads two chunks on stream 0:

```rust
use ezenki_rpc::{Error, IncomingRequest, Session, StreamChunk};

async fn upload(session: &Session) -> Result<Vec<u8>, Error> {
    let request = session.start_request(b"upload:one-stream".to_vec()).await?;
    request.send_stream(StreamChunk {
        stream_id: 0,
        start: true,
        end: false,
        payload: b"first".to_vec(),
    }).await?;
    request.send_stream(StreamChunk {
        stream_id: 0,
        start: false,
        end: true,
        payload: b"last".to_vec(),
    }).await?;
    request.reply().await
}

// This operation's schema requires exactly stream 0.
async fn receive_upload(mut request: IncomingRequest) -> Result<(), Error> {
    loop {
        let chunk = request.recv_stream().await?;
        if chunk.stream_id != 0 {
            return request.cancel().await;
        }
        // Consume chunk.payload here, applying your application's size limits.
        if chunk.end {
            return request.reply(b"stored".to_vec()).await;
        }
    }
}
```

Route the upload operation to `receive_upload` instead of the echo handler.
Set `start` for the first chunk, `end` for the last, and both for a single-chunk
stream. Stream IDs are unsigned 16-bit values and cannot be reused within a
request. `recv_stream()` multiplexes all streams for that request and requires
a mutable incoming handle.

Your application schema must specify which streams are expected. There is no
end-of-all-streams event. Consume the expected data before replying. The core
rejects a reply while known streams are active or stream cancellation awaits
acknowledgment. If an upload send fails after admission, returning from the
sender helper does not automatically cancel its outgoing request.

## Cancel operations and check liveness

| Operation | Effect and completion |
| --- | --- |
| `incoming.cancel().await` | Ends this request and its streams locally; returns after admission, without waiting for acknowledgment. |
| `incoming.cancel_stream(stream_id).await` | Ends one known stream and purges its queued data; leaves the parent and siblings active. Returns after admission. |
| `session.cancel().await` | Ends current requests in both directions and waits for the matching session cancellation acknowledgment. |
| `session.ping(Some(id)).await` | Waits for Pong carrying that identifier; `None` sends an unnumbered Ping. |

The core retries cancellation until acknowledgment or session termination.
During local session cancellation, new requests and notifications fail with
`Error::SessionCancelling`. After synchronization the session can accept new
requests. IDs retired by request or session cancellation remain unavailable
for that session; a normal reply allows ID reuse.

Timing out a session cancellation wait does not undo cancellation or stop
retries. After stream cancellation, replying too soon can return
`Error::InvalidOperation` until acknowledgment arrives. There is no public
per-stream acknowledgment wait; coordinate any retry using your application's
scheduling and deadline policy. `recv_stream()` can report `Error::Cancelled`
when stream cancellation wakes it; the parent may still be active.

A timed-out Ping retains its identifier until a matching Pong or session
termination. Do not reuse it while outstanding. Incoming Ping is answered
automatically.

## Handle errors and ownership

| Error variant | Application handling |
| --- | --- |
| `Error::Application(payload)` | Decode the application's error reply bytes, sent with `reply_error`. The session can remain usable. |
| `Error::InvalidOperation(reason)` | Correct a local call sequence or invalid configuration. |
| `Error::Cancelled` | The operation was cancelled. |
| `Error::RequestIdsExhausted` | IDs are active or retired; wait for normal completion or establish a new session. |
| `Error::Protocol(error)` | Peer lifecycle violation; the session terminates. |
| `Error::Transport { operation, source }` | Inspect which I/O operation failed and its underlying error. |
| `Error::Closed { frame, cause }` | Inspect any terminal Close frame and cause. |

Match structured variants rather than parsing error strings. Observe
`incoming.finished().await` when application work must stop on request
cancellation or completion; a successful reply also completes that signal.
For long-running work, select between that signal and your worker future.

Dropping an unfinished normal `IncomingRequest` requests cancellation. Dropping
an `OutgoingRequest` does not issue request cancellation. All session clones,
the incoming queue, and delivered request handles share ownership of the
session; dropping the last owner closes the transport. Dropping the incoming
queue closes request delivery, so retain and consume it when accepting work.

## Shut down and apply resource policy

Call `session.close(CloseFrame { code: 0, error: false, payload: vec![] }).await`
to send the terminal Close and close the transport. It terminates pending
operations rather than waiting for application completion. Complete required
work before closing. Use `session.abort()` to terminate promptly without a
Close frame. `session.closed().await` returns the terminal cause. Reconnection
requires a new session and transport.

Outbound commands and delivery queues are unbounded. Consume incoming requests
and streams promptly and enforce application limits on concurrent work,
payload size, and queued data. Payload encoding, authentication, authorization,
application retries, and connection policy belong to the application.

See the [protocol overview](../docs/overview.md), [crate overview](README.md),
and [Go usage guide](../go/README.md).
