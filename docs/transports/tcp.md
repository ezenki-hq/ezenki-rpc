# TCP and Unix-Socket Framing

See the transport-neutral [protocol overview](../overview.md) for session,
request, stream, cancellation, and Close lifecycles.

TCP and Unix-domain sockets use the same ordered framing. One connection carries
one session. The byte stream is a sequence of consecutive frames; each frame
begins with a one-byte header.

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
| `0x5` | Close |
| `0x6` | Ping |
| `0x7` | Pong |

`0x0` and `0x8`–`0xF` are undefined or reserved. The low nibble contains
type-specific bit flags, which may be combined only where documented. Undefined
types and invalid flags are protocol violations.

Every `u16` is unsigned and encoded in big-endian byte order. A
`payload_length:u16` allows a per-frame payload from 0 through 65,535 bytes.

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
unset. Reply matching and terminal behavior are defined in the
[overview](../overview.md#reply).

## Stream

```text
[header:u8][request_id:u16][stream_id:u16][payload_length:u16][payload:bytes]
```

The high nibble is `0x3`. `request_id` identifies the Request that owns the
Stream, and `stream_id` identifies the Stream within that Request.

| Bit | Name | Meaning |
| --- | --- | --- |
| 0 | `start` | Starts the Stream. |
| 1 | `end` | Ends the Stream. |
| 2 | `cancelled` | Ends the Stream as cancelled. |
| 3 | reserved | Conforming senders leave it unset. |

No flags means ordinary data. `start | end` is valid for a one-frame Stream. A
zero-length payload is valid for lifecycle-only frames. Stream transition and
termination rules are defined in the [overview](../overview.md#streams).

## Cancel

The high nibble is `0x4`. Each Cancel frame has exactly one target bit set:

```text
bit 0 request: [header:u8][request_id:u16]
bit 1 stream:  [header:u8][request_id:u16][stream_id:u16]
bit 2 session: [header:u8]
```

Bit 3 is reserved and conforming senders leave it unset. Zero or multiple
target bits are protocol violations. The effect of each target, the resulting
terminal states, and the absence of cancellation replies are defined in the
[overview](../overview.md#cancellation).

## Close

```text
[header:u8][close_code:u8][payload_length:u16][payload:bytes]
```

The high nibble is `0x5`. Bit 0 is `error`; bits 1–3 are reserved and
conforming senders leave them unset. `close_code` has these values:

| Code | Meaning |
| --- | --- |
| 0 | normal |
| 1 | cancelled |
| 2 | protocol error |
| 3 | internal error |
| 4 | permission denied |
| 5 | timeout |

The optional payload is opaque. Close lifecycle effects are defined in the
[overview](../overview.md#close).

## Ping

The high nibble is `0x6`. Bit 0 is `has_id`; bits 1–3 are reserved and
conforming senders leave them unset.

```text
without ID: [header:u8]
with ID:    [header:u8][ping_id:u16]
```

## Pong

The high nibble is `0x7`. Bit 0 is `has_id`; bits 1–3 are reserved and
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
```

Cancel Request 42:

```text
header=41 (Cancel, request) request_id=00 2A
41 00 2A
```

Cancel Stream 3 under Request 42:

```text
header=42 (Cancel, stream) request_id=00 2A stream_id=00 03
42 00 2A 00 03
```

Cancel Session:

```text
header=44 (Cancel, session)
44
```

Normal Close, code 0, empty payload:

```text
header=50 (Close, no flags) close_code=00 payload_length=00 00 payload=<empty>
50 00 00 00
```

Error Close, protocol-error code 2, empty payload:

```text
header=51 (Close, error) close_code=02 payload_length=00 00 payload=<empty>
51 02 00 00
```

Ping/Pong without ID:

```text
Ping: header=60 (Ping, no flags)
60

Pong: header=70 (Pong, no flags)
70
```

Ping/Pong with ID 42:

```text
Ping: header=61 (Ping, has_id) ping_id=00 2A
61 00 2A

Pong: header=71 (Pong, has_id) ping_id=00 2A
71 00 2A
```

## Implementer conformance checklist

- [ ] Decode headers by nibble and detect and report undefined types.
- [ ] Decode every `u16` as unsigned big-endian.
- [ ] Read exactly the fixed fields implied by type and flags.
- [ ] Read exactly `payload_length` payload bytes.
- [ ] Maintain independent request-ID state per direction.
- [ ] Detect and report ID reuse while active.
- [ ] Enforce Stream start/end/cancel transitions.
- [ ] Enforce Reply and request Cancel as terminal.
- [ ] Prevent Streams on fire-and-forget Requests.
- [ ] Surface malformed frames, invalid flags, invalid IDs, and lifecycle violations.
- [ ] Leave reaction policy to the embedding application.
