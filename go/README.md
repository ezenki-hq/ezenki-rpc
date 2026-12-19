# Using the Go core

The `ezenki` package provides transport-independent Ezenki RPC sessions. Use it
when your application can supply an ordered, bidirectional transport of logical
frames. It does not include a TCP client, listener, wire codec, payload codec,
or automatic reconnection.

## Add the module

The module declares Go 1.22. From your application's Go module, add it with:

```sh
go get github.com/ezenki-hq/ezenki-rpc/go
```

For a local checkout, add a `replace` directive pointing that module path at
the checkout's `go/` directory. The import path ends in `/go`, but the package
name is `ezenki`.

## Supply a transport

Implement [Transport](transport.go). `Initiate(context.Context)` establishes
or adopts the connection; it does not exchange a protocol handshake.
`Send(context.Context, Frame)` and `Receive(context.Context) (Frame, error)`
must make progress independently and preserve frame order in each direction.
`Send` must honor context cancellation even before transmission starts.
`Close() error` must be idempotent and unblock pending I/O. A successful send
must remain preserved when close follows it.

The session owns one reader and one ordered writer. Pass a dedicated transport
to each session and let the session perform frame I/O. A socket adapter must
encode and decode frames according to the
[TCP and Unix stream specification](../docs/transports/tcp.md); writing Go
structs directly to a socket is not an implementation of that binding.

### TCP, Unix sockets, and TLS-wrapped connections

The separate `github.com/ezenki-hq/ezenki-rpc/go/tcp` package implements this
framing over any established `net.Conn`, including TCP connections, Unix-domain
stream sockets, and connections wrapped by `crypto/tls`. The constructor takes
ownership: after `tcp.New` succeeds, use and close the connection only through
the returned transport or its Session. It performs no dialing, handshake, TLS
configuration, or reconnection.

```go
conn, err := net.Dial("tcp", address) // or net.Dial("unix", socketPath)
if err != nil { return err }
transport, err := tcp.New(conn)
if err != nil { conn.Close(); return err }
session, err := ezenki.NewSession(transport, ezenki.SessionConfig{})
if err != nil { transport.Close(); return err }
if err := session.Initiate(ctx); err != nil { return err }
reply, err := session.Call(ctx, []byte("hello"))
```

Complete TLS configuration and handshake in the application, then pass the
`*tls.Conn` to `tcp.New`. The binding encodes every protocol frame and preserves
one ordered byte stream per direction. Payloads may contain 0 through 65,535
bytes; larger frame payloads fail without splitting. Cancellation before a
frame starts leaves the connection usable; cancellation during frame I/O
closes it because partial framing cannot be resumed safely. Malformed and
truncated frames terminate the transport and are returned as protocol errors.
Sending Close writes the complete final frame and closes the connection.

The wire codec stays private. Applications remain responsible for listeners,
dialing, TLS, socket options, and retry policy. The complete test matrix can be
run from the repository root with `python3 tests/interop/run.py`.

## Start a session and handle requests

This helper accepts your transport and installs an echo handler for requests
that have no streams. The peer needs a compatible transport and handler too.

```go
package usage

import (
    "context"
    "log"

    ezenki "github.com/ezenki-hq/ezenki-rpc/go"
)

func Connect(ctx context.Context, transport ezenki.Transport) (*ezenki.Session, error) {
    session, err := ezenki.NewSession(transport, ezenki.SessionConfig{
        HandleRequest: func(request *ezenki.IncomingRequest) {
            if request.NoReplyOrStreams() {
                log.Printf("notification: %q", request.Payload())
                return
            }
            // This application's echo operation expects no streams.
            if err := request.Reply(request.Context(), request.Payload()); err != nil {
                log.Printf("reply: %v", err)
            }
        },
    })
    if err != nil {
        return nil, err
    }
    if err := session.Initiate(ctx); err != nil {
        return nil, err
    }
    return session, nil
}
```

`Initiate`'s context applies only to startup. Its later cancellation does not
close the session. Each incoming handler runs in its own goroutine and may
initiate requests back to the peer. Protect shared application state and
observe `request.Context()` to stop work when the request completes, is
cancelled, or the session terminates. Returning from a handler does not send
a reply or cancel a normal request. Without a handler, normal requests are
cancelled automatically and notifications are ignored.

`CancelRetryInterval` defaults to one second when zero; negative values are
invalid. Choose a positive interval to change cancellation retransmission.

## Call the peer

Use `session.Call(ctx, payload)` for one request and its terminal reply.
Use `session.Notify(ctx, payload)` for fire-and-forget delivery. A notification
cannot have streams, a reply, or request cancellation; success means local
admission, not confirmation that the remote application processed it.

Use `StartRequest` when sending streams or retaining a request after a wait
deadline:

```go
package usage

import (
    "context"
    "time"

    ezenki "github.com/ezenki-hq/ezenki-rpc/go"
)

func StartWithDeadline(session *ezenki.Session) (*ezenki.OutgoingRequest, []byte, error) {
    ctx, cancel := context.WithTimeout(context.Background(), time.Second)
    defer cancel()
    request, err := session.StartRequest(ctx, []byte("hello"))
    if err != nil {
        return nil, nil, err
    }
    payload, err := request.WaitReply(ctx)
    return request, payload, err
}
```

If the wait times out after dispatch, the request remains active. Keep the
returned handle and call `WaitReply` again with a fresh context. A timed-out
`Call` also leaves an admitted request active, but does not return its handle.
The outgoing handle has no request-cancel method: only the request receiver
can issue request or stream cancellation. Define an application-level deadline
or use session cancellation if that broader effect is appropriate.

Dispatch methods generally return when admitted to the ordered outbound
sequence. They do not wait for remote processing, and later transport errors
terminate the session. Context cancellation before admission prevents dispatch;
cancelling a wait after admission does not undo it. Payloads are copied across
ownership boundaries.

## Send and receive streams

Only the request sender sends its streams. The receiver returns one terminal
reply; streaming responses require a separate request in the reverse direction.
The following sender uploads two chunks on stream 0:

```go
package usage

import (
    "context"

    ezenki "github.com/ezenki-hq/ezenki-rpc/go"
)

func Upload(ctx context.Context, session *ezenki.Session) ([]byte, error) {
    request, err := session.StartRequest(ctx, []byte("upload:one-stream"))
    if err != nil {
        return nil, err
    }
    if err := request.SendStream(ctx, 0, true, false, []byte("first")); err != nil {
        return nil, err
    }
    if err := request.SendStream(ctx, 0, false, true, []byte("last")); err != nil {
        return nil, err
    }
    return request.WaitReply(ctx)
}

// ReceiveUpload handles an operation whose schema requires exactly stream 0.
func ReceiveUpload(request *ezenki.IncomingRequest) error {
    for {
        chunk, err := request.ReceiveStream(request.Context())
        if err != nil {
            return err
        }
        if chunk.StreamID != 0 {
            return request.Cancel(request.Context())
        }
        // Consume chunk.Payload here, applying your application's size limits.
        if chunk.End {
            return request.Reply(request.Context(), []byte("stored"))
        }
    }
}
```

Route the upload operation to `ReceiveUpload` instead of the echo handler.
Handle its returned error in your handler. If a send fails after request
admission, the request may still be active; returning from `Upload` does not
cancel it.

Set `start` on the first chunk, `end` on the last, and both for a single-chunk
stream. Stream IDs are unsigned 16-bit values and cannot be reused within a
request. `ReceiveStream` multiplexes all streams for that request. There is no
automatic end-of-all-streams event: your payload schema must tell the receiver
which streams to expect. Consume their data and finish all expected streams
before replying. The core rejects a reply while a known stream is active or
its cancellation awaits acknowledgment.

## Cancel operations and check liveness

| Operation | Effect and completion |
| --- | --- |
| `request.Cancel(ctx)` on an incoming request | Ends that request and its streams locally; returns after dispatch, without waiting for acknowledgment. |
| `request.CancelStream(ctx, streamID)` | Ends a known stream and removes its queued data; leaves the request and sibling streams active. Returns after dispatch. |
| `session.Cancel(ctx)` | Ends current requests in both directions; waits for the matching session cancellation acknowledgment. |
| `session.Ping(ctx, id)` | Sends Ping and waits for the matching Pong; pass `nil` for no identifier or `*uint16` for an explicit identifier. |

Cancellation retransmits until acknowledged or the session terminates.
Session cancellation leaves the connection usable, but new `Call`,
`StartRequest`, and `Notify` operations return `ErrSessionCancelling` until
the acknowledgment arrives. A timeout waiting for session cancellation does
not undo the barrier or stop retransmission. Cancelled request IDs remain
retired for that session; normal replies allow ID reuse.

After stream cancellation, a reply may still return `ErrAPI` until the
acknowledgment arrives. There is no public per-stream acknowledgment wait;
coordinate any retry with your application's scheduling and deadline policy.
A timed-out Ping keeps its identifier reserved until Pong or session closure.
Do not reuse it while outstanding. The core answers incoming Ping automatically.

## Handle errors and shut down

| Error | Application handling |
| --- | --- |
| `*ezenki.ApplicationError` | Decode its opaque `Payload`; sent by `IncomingRequest.ReplyError`. The session can remain usable. |
| `ezenki.ErrAPI` | Invalid local operation; inspect with `errors.Is` and correct the call sequence. |
| `ezenki.ErrCancelled` | The operation was cancelled. |
| `ezenki.ErrRequestIDsExhausted` | All request IDs are active or retired; wait for normal completions or establish a fresh session. |
| `*ezenki.ProtocolError` | Peer lifecycle violation; the core terminates the session. |
| `*ezenki.TransportError` | Inspect `Operation` and the wrapped `Cause` with `errors.As`. |
| `*ezenki.SessionClosedError` | Inspect `Close` and `Cause`; `errors.Is(err, ezenki.ErrSessionTerminated)` identifies this terminal wrapper. |

Use `errors.As` for structured errors, including transport errors wrapped by a
terminal error. Protocol errors can be surfaced directly; do not rely solely
on `ErrSessionTerminated` to recognize every failure.

Call `session.Close(ctx, ezenki.Close{Code: 0})` to send a terminal Close and
close the transport. This terminates pending operations and discards queued
application frames; it does not drain work. Finish work first if delivery is
required. Unlike ordinary wait deadlines, a Close deadline aborts the
transport if sending cannot finish. Observe `<-session.Done()` and inspect
`session.Err()` for terminal state. Reconnection requires a new session.

The core's outbound and stream queues are unbounded and handlers are launched
concurrently. Apply application limits to request admission, payload sizes,
concurrent work, and queued stream data. Payload encoding, authentication,
authorization, retries, and connection policy belong to your application.

See the [protocol overview](../docs/overview.md) for lifecycle rules and the
[Rust usage guide](../rust/USAGE.md) for the other implementation.
