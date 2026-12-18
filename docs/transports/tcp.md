# TCP and Unix `SOCK_STREAM` Framing

See the transport-neutral [protocol overview](../overview.md) for session,
request, stream, cancellation, and Close lifecycles.

TCP and Unix-domain `SOCK_STREAM` sockets use the same ordered framing. One
socket connection carries one session. The byte stream is a sequence of
consecutive frames; each frame begins with a one-byte header. Other Unix-domain
socket types are outside this binding.

## Transport lifecycle and ordering

Both TCP and Unix-domain `SOCK_STREAM` provide an ordered byte stream in each
direction. Implementations **MUST** assemble complete frames across partial
reads and serialize outbound frames so their bytes cannot interleave.
Concurrent Requests and Streams may produce frames concurrently, but the
binding **MUST** establish one outbound frame order per direction.

Protocol state transitions and outbound frame dispatch **MUST** preserve the
ordering requirements of the overview, including the boundary established by
Cancel Acknowledged. An outbound frame whose bytes have already begun
transmission **MUST** be completed before another frame is transmitted, unless
a transport failure closes the session. Frames not yet committed to the
outbound sequence may be discarded when their operation is cancelled.

End-of-stream, including a remote socket half-close, or a terminal socket error
closes the session. If end-of-stream interrupts a frame, the implementation
**MUST** surface the truncated frame as a framing violation. All outstanding
operations terminate and pending application operations are notified as
described in the [overview](../overview.md#sessions). No Close or cancellation
acknowledgment is required after disconnection.

## Common header

```text
bits 7-4: type
bits 3-0: type-specific flags
```

| High nibble | Type |
| --- | --- |
| `0x1` | Request |
| `0x2` | Reply |
| `0x3` | Stream |
| `0x4` | Cancel |
| `0x5` | Cancel Acknowledged |
| `0x6` | Close |
| `0x7` | Ping |
| `0x8` | Pong |

`0x0` and `0x9`–`0xF` are undefined or reserved. The low nibble contains
type-specific bit flags, which may be combined only where documented. Undefined
types and invalid flags are protocol violations.

Any type outside the registry, including a reserved type, does not provide a
frame length. If invalid or ambiguous flags likewise prevent the decoder from
determining the exact frame length, it **MUST** stop parsing the session and
notify the implementer. The decoder cannot recover by scanning for another
header: no later frame can be decoded from that byte stream. Logging and
additional cleanup remain implementation choices. An invalid flag combination
whose frame boundary is still unambiguous may be read to that boundary and
surfaced under the implementation's violation policy.

Every `u16` is unsigned and encoded in big-endian byte order. A
`payload_length:u16` allows a per-frame payload from 0 through 65,535 bytes.

## Direction

For each Request, frame ownership is fixed by the Request's direction:

| Frame | Sender relative to the Request | Direction |
| --- | --- | --- |
| Request | Request sender | Parent Request direction |
| Stream | Request sender | Parent Request direction |
| Reply | Request receiver | Opposite parent Request direction |
| Request- or Stream-targeting Cancel | Request receiver | Opposite parent Request direction |
| Request- or Stream-targeting Cancel Acknowledged | Request sender | Parent Request direction |

Session Cancel, session Cancel Acknowledged, Close, Ping, and Pong are not
attached to one Request. This matrix makes simultaneous equal numeric Request
IDs unambiguous: a Request identifier is interpreted in the Request sender's
independent ID space selected by the frame type and direction. Session cancellation IDs are similarly scoped
to the peer initiating the session Cancel.

## Request

```text
[header:u8][request_id:u16][payload_length:u16][payload:bytes]
```

The high nibble is `0x1`. Bit 0 is `no_reply_or_streams`; when set, the Request
is fire-and-forget. Bits 1–3 are reserved and conforming senders leave them
unset. Request IDs, directional ownership, completion, and fire-and-forget
semantics are defined in the [overview](../overview.md#request-identifiers) and
[Request lifecycle](../overview.md#request).

## Reply

```text
[header:u8][request_id:u16][payload_length:u16][payload:bytes]
```

The high nibble is `0x2`. Bit 0 is `error`; when set, the payload represents an
application error. Bits 1–3 are reserved and conforming senders leave them
unset. Every associated Stream **MUST** have ended or been cancelled, and
each outstanding Stream cancellation for that Request **MUST** have been
acknowledged before Reply is dispatched. Applications determine when no
additional Streams are expected. Reply matching and terminal behavior are
defined in the [overview](../overview.md#reply).

## Stream

```text
[header:u8][request_id:u16][stream_id:u16][payload_length:u16][payload:bytes]
```

The high nibble is `0x3`. `request_id` identifies the Request that owns the
Stream, and `stream_id` identifies the Stream within that Request.

| Bit | Name | Meaning |
| --- | --- | --- |
| 0 | `start` | Starts the Stream. |
| 1 | `end` | Ends the Stream normally. |
| 2 | reserved | Conforming senders leave it unset. |
| 3 | reserved | Conforming senders leave it unset. |

No flags means ordinary data. `start | end` is valid for a one-frame Stream.
Payload bytes may accompany `start` and/or `end`; a zero-length payload is
valid for lifecycle-only frames.

The first frame for a Stream ID **MUST** set `start`. A no-flags data frame and
an `end` frame without `start` are valid only after the initial `start`.
`end` terminates the Stream normally. A Stream may also be terminated by
Cancel, confirmed using Cancel Acknowledged rather than a Stream flag.

Duplicate `start`, any Stream frame after termination, and reuse of a Stream
ID within its parent Request are protocol violations, except for applicable
in-flight frames discarded during cancellation. The Request sender is the only
peer that sends Stream frames. Full lifecycle rules are defined in the
[overview](../overview.md#streams).

## Cancel

The high nibble is `0x4`. Each Cancel frame has exactly one target bit set:

```text
bit 0 request: [header:u8][request_id:u16]
bit 1 stream:  [header:u8][request_id:u16][stream_id:u16]
bit 2 session: [header:u8][cancel_id:u16]
```

| Target | Header | Total frame length |
| --- | --- | --- |
| Request | `0x41` | 3 bytes |
| Stream | `0x42` | 5 bytes |
| Session | `0x44` | 3 bytes |

Bit 3 is reserved and conforming senders leave it unset. Zero or multiple
target bits are protocol violations with no defined frame layout, so the
decoder **MUST** stop parsing as described under
[Common header](#common-header). If exactly one target bit is set, the layout
remains known even when bit 3 is set; that reserved flag is still a protocol
violation.

Only the Request receiver sends a Request- or Stream-targeting Cancel,
opposite the parent Request direction. A session Cancel may travel in either
direction. For a session target, `cancel_id` identifies that peer's session
cancellation operation; it is not a Request ID.

Cancel is a command, not a Reply. A Request-targeting Cancel terminates the
Request without a Reply and retires its ID. Session Cancel terminates active
operations in both directions and retires affected Request IDs; the connection
remains usable for new Requests after synchronization. The complete effects
are defined in the [overview](../overview.md#cancellation).

## Cancel Acknowledged

The high nibble is `0x5`. Cancel Acknowledged has exactly the same target bits
and fields as Cancel:

```text
bit 0 request: [header:u8][request_id:u16]
bit 1 stream:  [header:u8][request_id:u16][stream_id:u16]
bit 2 session: [header:u8][cancel_id:u16]
```

| Target | Header | Total frame length |
| --- | --- | --- |
| Request | `0x51` | 3 bytes |
| Stream | `0x52` | 5 bytes |
| Session | `0x54` | 3 bytes |

Bit 3 is reserved. Invalid target combinations and reserved flags have the
same decoding and violation rules as Cancel.

The acknowledgment **MUST** copy the target and all identifiers from the Cancel
it acknowledges. It is sent in the opposite direction from that Cancel and
has no payload. For Request and Stream targets, it therefore travels in the
parent Request's direction. It confirms protocol-level cancellation and is
not a Reply or an indication that application cleanup has finished.

### Retransmission and acknowledgment ordering

The cancellation sender **MUST** periodically retransmit the identical
Cancel frame until the matching Cancel Acknowledged is received or the session
closes. The application defines the retransmission interval. Only one
cancellation for a target may await acknowledgment; retransmissions retain
the same target and identifiers.

The peer receiving a Cancel **MUST** acknowledge it, including a duplicate
Cancel and a valid Stream Cancel which crosses normal Stream termination.
Duplicate Cancels **MUST NOT** reapply cancellation effects. The cancellation
sender matches incoming acknowledgments by direction, target, and all
identifiers. Duplicate acknowledgments **MUST** be ignored. An acknowledgment
that matches neither an outstanding cancellation nor a known completed
cancellation is a protocol violation.

When Cancel is processed, the acknowledgment **MUST** be committed to the
ordered outbound sequence after any previously committed affected frames and
before any subsequent frames that rely on the cancellation being complete.
No new data for the cancelled operation may be committed after processing
Cancel. The receiver of the acknowledgment discards applicable in-flight
operation frames arriving before it; further frames for that cancelled
operation after the acknowledgment are protocol violations, except for
cancellation control traffic handled under these rules.

An outstanding Stream cancellation **MUST** be acknowledged before the parent
Request receiver dispatches Reply. Any already committed retransmissions in
the Reply sender's direction therefore precede Reply on the byte stream.
Any acknowledgments they cause **MUST** be committed in the opposite direction
before a new Request reuses the parent Request ID.

Implementations **MUST** retain cancellation state sufficient to recognize
retransmitted commands and acknowledgments. For a normally completed Request
with cancelled Streams, the Request receiver retains the relevant
acknowledgment state until it observes a new Request using the same ID or the
session closes. The ordered byte stream ensures that duplicate
acknowledgments for that earlier Request precede the new Request. For retired
Requests, sufficient cancellation state is retained for the session.

### Session cancellation identifiers and synchronization

Each peer maintains its own unsigned 16-bit session cancellation ID counter,
independent of the other peer's counter and of Request, Stream, and Ping IDs.

- The first new session Cancel initiated by a peer uses ID 0.
- Each subsequent new session Cancel initiated by that peer uses the next
  consecutive ID, advancing modulo 65,536. The counter wraps from 65,535 to 0.
- A peer **MUST NOT** initiate another session cancellation of its own while
  waiting for acknowledgment of the previous one.
- Retransmitted session Cancels use the original ID and do not advance the
  counter.

For each direction, the receiving peer records the last processed session
cancellation ID. A received session Cancel equal to that last processed ID
is a retransmission: it **MUST** be acknowledged again without cancelling
new operations. Before any session Cancel has been processed in that
direction, ID 0 is expected; thereafter, the next consecutive ID is
expected for a new operation. Any other ID is a protocol violation.

The receiver **MUST** commit acknowledgments of session Cancels in the order
it processes the commands, including retransmissions. Together with ordered
delivery and the one-outstanding-cancellation rule, this ensures retries of
a previous session Cancel precede the next new session Cancel in the sending
direction, and the corresponding duplicate acknowledgments cannot be
confused with acknowledgment of a later cancellation, even after the
counter wraps. The initiator recognizes an acknowledgment of its most recently
completed session cancellation as a duplicate, including while it waits for
the next cancellation acknowledgment.

When initiating session Cancel, the peer **MUST** stop initiating new
Requests until it receives the matching session Cancel Acknowledged. It
**MUST** discard in-flight application frames received before that
acknowledgment, including in-flight Requests, and retire IDs for affected
tracked Requests as described in the overview. Cancellation commands and
acknowledgments remain processable during this interval.

On processing a new session Cancel, the other peer terminates its active
operations and commits the matching acknowledgment before dispatching any
new Request. It may initiate new Requests after dispatch of the acknowledgment
unless separately awaiting acknowledgment of its own session Cancel.

Concurrent session Cancels in opposite directions are independent, even
when their IDs are equal. Both **MUST** be acknowledged. Each initiator
remains subject to its own acknowledgment barrier. A broader cancellation
does not remove acknowledgment obligations for previously issued commands.

See the [session cancellation rules](../overview.md#session-cancellation).

## Close

```text
[header:u8][close_code:u8][payload_length:u16][payload:bytes]
```

The high nibble is `0x6`. Bit 0 is `error`; bits 1–3 are reserved and
conforming senders leave them unset. `close_code` has these values:

| Code | Meaning |
| --- | --- |
| 0 | normal |
| 1 | cancelled |
| 2 | protocol error |
| 3 | internal error |
| 4 | permission denied |
| 5 | timeout |
| 6–127 | reserved for future Ezenki RPC definitions |
| 128–255 | application-defined |

Codes 6–127 **MUST NOT** be sent. Code 0 **MUST NOT** set `error`; codes 2–5
**MUST** set `error`. Code 1 and application-defined codes 128–255 **MAY** use
either error state. The optional payload is opaque.

Sending or receiving Close is terminal. A sending peer writes the complete
Close frame as its final protocol frame, then closes the underlying TCP or Unix-domain
`SOCK_STREAM` socket stream. A peer receiving Close stops protocol-frame
transmission and closes the socket stream. No further protocol frames may
be transmitted after sending or processing Close, including Request, Reply,
Stream, Cancel, Cancel Acknowledged, repeated Close, Ping, and Pong. Frames
already in flight when the local session closes are not processed as new
application operations. See the transport-neutral
[Close rules](../overview.md#close).

## Ping

The high nibble is `0x7`. Bit 0 is `has_id`; bits 1–3 are reserved and
conforming senders leave them unset.

```text
without ID: [header:u8]
with ID:    [header:u8][ping_id:u16]
```

## Pong

The high nibble is `0x8`. Bit 0 is `has_id`; bits 1–3 are reserved and
conforming senders leave them unset.

```text
without ID: [header:u8]
with ID:    [header:u8][ping_id:u16]
```

Pong copies the Ping's `has_id` state and ID. Liveness semantics are defined in
the [overview](../overview.md#ping-and-pong).

## Canonical examples

The high nibble is the type and the low nibble is the flags; these vectors
therefore also show canonical header values.

Request ID 42, payload `01 02`:

```text
header=10 (Request, no flags) request_id=00 2A payload_length=00 02 payload=01 02
10 00 2A 00 02 01 02
```

Successful Reply 42, payload `FF`:

```text
header=20 (Reply, no flags) request_id=00 2A payload_length=00 01 payload=FF
20 00 2A 00 01 FF
```

Error Reply 42, empty payload:

```text
header=21 (Reply, error) request_id=00 2A payload_length=00 00 payload=<empty>
21 00 2A 00 00
```

Fire-and-forget Request 7, empty payload:

```text
header=11 (Request, no_reply_or_streams) request_id=00 07 payload_length=00 00 payload=<empty>
11 00 07 00 00
```

One-frame Stream for Request 42, Stream 3, payload `AA BB`:

```text
header=33 (Stream, start|end) request_id=00 2A stream_id=00 03 payload_length=00 02 payload=AA BB
33 00 2A 00 03 00 02 AA BB
```

Multi-frame Stream start/data/end for Request 42, Stream 3:

```text
header=31 (Stream, start) request_id=00 2A stream_id=00 03 payload_length=00 01 payload=AA
31 00 2A 00 03 00 01 AA

header=30 (Stream, no flags) request_id=00 2A stream_id=00 03 payload_length=00 01 payload=BB
30 00 2A 00 03 00 01 BB

header=32 (Stream, end) request_id=00 2A stream_id=00 03 payload_length=00 01 payload=CC
32 00 2A 00 03 00 01 CC

terminal successful Reply: header=20 (Reply, no flags) request_id=00 2A payload_length=00 01 payload=FF
20 00 2A 00 01 FF
```

Cancel Request 42, with acknowledgment:

```text
header=41 (Cancel, request) request_id=00 2A
41 00 2A

header=51 (Cancel Acknowledged, request) request_id=00 2A
51 00 2A
```

Cancel Stream 3 under Request 42, with acknowledgment:

```text
header=42 (Cancel, stream) request_id=00 2A stream_id=00 03
42 00 2A 00 03

header=52 (Cancel Acknowledged, stream) request_id=00 2A stream_id=00 03
52 00 2A 00 03
```

First session Cancel initiated by a peer, with acknowledgment:

```text
header=44 (Cancel, session) cancel_id=00 00
44 00 00

header=54 (Cancel Acknowledged, session) cancel_id=00 00
54 00 00
```

Retransmitting that session Cancel before acknowledgment uses the identical
frame. A subsequent new session Cancel uses ID 1:

```text
44 00 01
54 00 01
```

Session cancellation ID wraparound (after earlier IDs have been processed):

```text
44 FF FF
54 FF FF

44 00 00
54 00 00
```

Normal Close, code 0, empty payload:

```text
header=60 (Close, no flags) close_code=00 payload_length=00 00 payload=<empty>
60 00 00 00
```

Error Close, protocol-error code 2, empty payload:

```text
header=61 (Close, error) close_code=02 payload_length=00 00 payload=<empty>
61 02 00 00
```

Ping/Pong without ID:

```text
Ping: header=70 (Ping, no flags)
70

Pong: header=80 (Pong, no flags)
80
```

Ping/Pong with ID 42:

```text
Ping: header=71 (Ping, has_id) ping_id=00 2A
71 00 2A

Pong: header=81 (Pong, has_id) ping_id=00 2A
81 00 2A
```

### Cancellation ordering examples

These examples are independent. Each arrow identifies the transmitting peer
and shows illustrative transmission order; a frame may be received later.
The arrows and descriptions are not part of the wire format.

Stream cancellation with in-flight data and a retransmission:

```text
A -> B: 10 00 2A 00 00          Request 42
A -> B: 31 00 2A 00 03 00 01 AA  Stream 3 start
B -> A: 42 00 2A 00 03          Cancel Stream 3
A -> B: 30 00 2A 00 03 00 01 BB  Data sent before Cancel was processed; B discards it
B -> A: 42 00 2A 00 03          Retransmitted Cancel Stream 3
A -> B: 52 00 2A 00 03          Acknowledge Stream 3 cancellation
B -> A: 20 00 2A 00 00          Reply, after the first acknowledgment
A -> B: 52 00 2A 00 03          Duplicate acknowledgment; B ignores it
A -> B: 10 00 2A 00 00          Request ID 42 may be reused after Reply
```

Session cancellation with an in-flight Request in the opposite direction:

```text
A -> B: 44 00 00                A initiates session cancellation
B -> A: 10 00 07 00 00          B sent Request 7 before observing Cancel; A discards it
B -> A: 54 00 00                B processes Cancel and acknowledges; Request 7 is retired
B -> A: 10 00 08 00 00          B may send a new Request after acknowledgment
```

Session cancellation retransmission after the peer has created a new operation:

```text
A -> B: 44 00 00                A initiates session cancellation
A -> B: 44 00 00                A retransmits before receiving acknowledgment
B -> A: 54 00 00                B acknowledges the original Cancel
B -> A: 10 00 09 00 00          B initiates a new Request
B -> A: 54 00 00                B acknowledges the retry without cancelling Request 9
```

Concurrent session cancellation, with independent cancellation ID spaces:

```text
A -> B: 44 00 00                Session Cancel initiated by A
B -> A: 44 00 00                Session Cancel initiated by B
A -> B: 54 00 00                A acknowledges B's Cancel
B -> A: 54 00 00                B acknowledges A's Cancel
```

Both peers resume initiating Requests after receiving acknowledgment of their
own cancellation.

## Implementer conformance checklist

- [ ] Decode headers by nibble; stop parsing on an undefined type or other non-self-delimiting invalid header, and notify the implementer.
- [ ] Decode every `u16` as unsigned big-endian.
- [ ] Assemble complete frames from partial socket reads and read exactly the fixed fields implied by type and flags.
- [ ] Read exactly `payload_length` payload bytes when a frame has a payload.
- [ ] Serialize outbound frames and preserve cancellation and acknowledgment boundaries.
- [ ] Maintain independent Request ID state per direction and route Stream, Reply, Cancel, and Cancel Acknowledged using the direction matrix.
- [ ] Reject ID reuse while active or after retirement by Request or session cancellation; permit reuse after normal Reply.
- [ ] Enforce Stream first-frame, flag-combination, termination, and no-reuse rules; bits 2–3 are reserved.
- [ ] Enforce Reply and Request Cancel as terminal operation messages.
- [ ] Require acknowledgment of outstanding Stream cancellations before dispatching Reply.
- [ ] Prevent Replies, Streams, and Request-targeting Cancel on fire-and-forget operations.
- [ ] Verify exactly one target bit in Cancel and Cancel Acknowledged, and validate matching identifiers.
- [ ] Retransmit unacknowledged Cancel frames at the application-defined interval until acknowledged or the session closes.
- [ ] Acknowledge duplicate Cancels without repeating their effects and ignore duplicate acknowledgments.
- [ ] Discard applicable in-flight operation frames before the cancellation acknowledgment boundary.
- [ ] Track independent session cancellation counters, start at zero, advance modulo 65,536, and distinguish duplicates from new commands.
- [ ] Enforce independent session cancellation acknowledgment barriers and retire affected tracked Request IDs.
- [ ] Keep the connection usable after session cancellation synchronization.
- [ ] Validate Close code allocation and `error`-flag consistency.
- [ ] Stop all frame transmission and close the socket stream after sending or receiving Close.
- [ ] Close the session and notify pending operations after socket disconnection.
- [ ] Surface malformed or truncated frames, invalid flags, invalid IDs, and lifecycle violations.
- [ ] Leave logging and additional cleanup policy to the embedding application where the protocol does not mandate behavior.
