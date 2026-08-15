# Ezenki RPC Protocol Documentation Design

## Purpose

Create the initial documentation for Ezenki RPC: a compact protocol for fast
communication between modules, runtimes, and services. The first documentation
set will define transport-neutral behavior and the TCP/Unix-domain
`SOCK_STREAM` binding. Rust, Go, WASM, and other implementations are outside
this initial scope.

Ezenki RPC is designed for more than service-to-service communication. A peer
may be a host application, native module, WASM module, separate process, or
network service. The core documents therefore use the symmetric term `peer`
instead of assigning platform, client, or plugin roles.

## Documentation Structure

The documentation will use a layered structure:

- `README.md` introduces the project, its current status, major capabilities,
  and documentation links.
- `docs/overview.md` defines transport-neutral concepts, message semantics, and
  operation lifecycles.
- `docs/transports/tcp.md` defines binary framing over TCP and Unix-domain
  `SOCK_STREAM` sockets.

Future language bindings and transport bindings will receive separate sections
so that their implementation details do not alter the core protocol model.

The specifications will use `MUST`, `MUST NOT`, `SHOULD`, and `MAY` for
normative requirements and explain those terms near the beginning. Examples are
informative unless explicitly marked otherwise.

## Core Protocol Model

### Peers and Sessions

The protocol connects two symmetric peers. Either peer can initiate requests.
Applications may assign roles, permissions, or restrictions above the protocol.

A session is the lifecycle boundary for requests, streams, cancellation, and
cleanup. A binding determines how a session is represented. In the initial
TCP/Unix `SOCK_STREAM` binding, one connection carries one session.

### Requests and Replies

Request/reply is the primary interaction pattern. Requests may expect a reply or
may be fire-and-forget.

Each peer owns an independent unsigned 16-bit request-ID space for the requests
it initiates. Both peers may therefore have an active request with the same
numeric ID. Replies are matched to requests in the opposite direction.

A reply is terminal for its request. Every associated stream must have ended or
been cancelled before the reply is sent. No stream frame for that request may
follow the reply. A request ID completed normally by Reply becomes reusable
when the reply is received. A request ID whose Request is terminated by request
or session cancellation is retired and cannot be reused during that session.

A fire-and-forget request permits neither a reply nor associated streams. Its ID
is reusable as soon as the frame is dispatched.

### Streams

A stream transfers incremental data associated with a request. It is identified
by the pair `(request_id, stream_id)`, and one request may own multiple streams.
Only the Request sender sends its Stream frames, in the same direction as the
Request. The Request receiver sends the Reply and may send Cancel commands for
the Request or one of its Streams in the opposite direction.

The first frame for a Stream ID sets `start`. A later frame without flags is
ordinary data; `end` or `cancelled` terminates the Stream; and `start | end` is
a valid single-frame Stream. `cancelled` cannot be combined with `start` or
`end`. Duplicate `start`, frames after termination, and reuse of a Stream ID
within its parent Request are violations, except for the one `cancelled`
confirmation permitted after a Stream-targeting Cancel command.

Cancelling one stream ends only that stream. Its parent request and sibling
streams remain active and may continue toward a terminal reply.

### Cancellation and Close

A Cancel frame may target one request, one stream, or the whole session. A
Request receiver may send a Cancel command for that Request or one of its
Streams. The Request sender may answer a stream-targeting Cancel with one
Stream frame carrying the `cancelled` terminal flag to confirm termination;
that flag is not a Cancel command.

Cancelling a request terminates it and all associated streams. Cancellation is
terminal and does not produce a reply. The cancelled Request ID is retired for
the rest of the session, and later replies or streams for that operation are
lifecycle violations. Stream cancellation ends only that Stream and does not
retire the parent Request ID.

Cancelling the session terminates all active operations and retires their
Request IDs. It leaves the session and connection usable for new Requests whose
IDs have not been retired. Close is terminal: sending or receiving it stops all
protocol-frame transmission. The TCP/Unix `SOCK_STREAM` binding then closes the
underlying socket stream. Every frame after Close, including Ping, Pong, Cancel,
and repeated Close, is invalid.

### Liveness

Ping and Pong provide liveness checks without performing application work. A
Ping may carry a 16-bit ID. Its Pong mirrors whether the ID is present and
repeats the same value when present.

## TCP and Unix `SOCK_STREAM` Binding

TCP and Unix-domain `SOCK_STREAM` sockets use the same ordered binary frame
format. The byte stream consists of consecutive frames.

### Common Header

Every frame begins with one byte:

```text
bits 7-4: message type
bits 3-0: message-specific flags
```

Defined message types are:

```text
0x1 Request
0x2 Reply
0x3 Stream
0x4 Cancel
0x5 Close
0x6 Ping
0x7 Pong
```

Type `0x0` is not a Message frame and remains undefined. Types `0x8` through
`0xF` are reserved.

All multi-byte integers are unsigned and encoded in big-endian network byte
order. Payload lengths are unsigned 16-bit values, allowing a frame payload of
0 through 65,535 bytes. Larger logical values use streams. Payload bytes are
opaque to the transport.

### Frame Layouts

```text
Request: [header][request_id:u16][payload_length:u16][payload]
Reply:   [header][request_id:u16][payload_length:u16][payload]
Stream:  [header][request_id:u16][stream_id:u16][payload_length:u16][payload]

Cancel request: [header][request_id:u16]
Cancel stream:  [header][request_id:u16][stream_id:u16]
Cancel session: [header]

Close: [header][close_code:u8][payload_length:u16][payload]

Ping/Pong without ID: [header]
Ping/Pong with ID:    [header][ping_id:u16]
```

The Stream field formerly described as `parent_id` will be documented as the
request ID that owns the stream. This avoids implying that a stream can remain
active after a terminal reply.

### Flags

- Request bit 0: no Reply or Streams expected (fire-and-forget).
- Reply bit 0: application error.
- Stream bit 0: start.
- Stream bit 1: end.
- Stream bit 2: cancelled.
- Cancel bit 0: request target.
- Cancel bit 1: stream target.
- Cancel bit 2: session target.
- Close bit 0: error close.
- Ping bit 0: has ID.
- Pong bit 0: has ID.

All remaining flag positions are reserved. The specification will identify
invalid or unsupported flag combinations as protocol violations while leaving
the handling policy to the implementation.

An undefined type, or invalid or ambiguous flags that prevent determining the
frame length, makes the remaining byte stream undecodable. A decoder must stop
parsing that session and notify the implementer; no later frame can be decoded
from the stream. Logging and further cleanup remain implementation policy.

### Close Codes

The initial close-code registry is:

```text
0 normal
1 cancelled
2 protocol error
3 internal error
4 permission denied
5 timeout
6–127 reserved for future Ezenki RPC definitions
128–255 application-defined
```

A sender must not use reserved codes 6–127. Code 0 must not set the `error`
flag; codes 2–5 must set it; and code 1 and application-defined codes 128–255
may use either error state. A Close payload is optional and opaque to the
transport.

## Semantics and Error Boundaries

Each message's documentation will state its purpose, exact byte layout, fields,
flags, lifecycle effects, and an example.

Application failures and protocol violations are distinct:

- An application failure is represented by a Reply with the error flag and an
  application-defined payload.
- A protocol violation includes malformed framing, an undefined message type,
  invalid flags, an unknown or inactive ID, or a lifecycle violation.

Implementations notify their callers when they detect protocol violations. For
self-delimiting violations, reaction policy remains with the implementer. A
non-self-delimiting invalid header is the exception: the decoder must stop
parsing that session because it cannot locate any later frame. Close also has
the mandatory terminal behavior described above.

The core protocol does not prescribe payload encoding, authentication,
authorization, scheduling, backpressure, timeouts, handshake behavior, version
negotiation, initial requests, or disconnect policy. An application or future
binding may define these without changing the base frame formats.

## Examples and Conformance Guidance

The TCP/Unix `SOCK_STREAM` documentation will contain canonical examples with
exact hexadecimal bytes for:

- A request and successful reply
- An application-error reply
- A fire-and-forget request
- A single-frame stream
- A multi-frame stream followed by its terminal reply
- Request, stream, and session cancellation
- Normal and error Close frames
- Ping and Pong with and without IDs

A conformance checklist will summarize message parsing, big-endian integer
encoding, directional ID scope, legal lifecycle transitions, and violation
reporting. Future Rust and Go implementations can reuse the examples as shared
encoding and decoding test vectors.

## Success Criteria

The initial documentation is complete when:

1. A new reader can distinguish the transport-neutral RPC model from the
   TCP/Unix `SOCK_STREAM` binding.
2. Every defined frame can be encoded and parsed without consulting unstated
   assumptions.
3. Directional ownership plus request, stream, cancellation, reply, and
   ID-reuse lifecycles are explicit.
4. Implementer-defined policy is clearly separated from protocol requirements.
5. The hexadecimal examples are internally consistent with the documented
   layouts and can serve as future cross-language test vectors.
