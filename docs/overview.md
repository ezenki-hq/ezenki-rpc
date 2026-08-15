# Ezenki RPC Protocol Overview

Ezenki RPC defines communication semantics for two symmetric peers. A peer may
be a host application, module, runtime, process, or service. Transport bindings
define how these semantics are encoded and carried.

## Requirement language

The terms **MUST**, **MUST NOT**, **SHOULD**, and **MAY** describe normative
requirements. **MUST** and **MUST NOT** are required for conformance, **SHOULD**
describes a strong recommendation that may be overridden with an understood
reason, and **MAY** marks optional behavior. Examples are informative unless
explicitly identified as normative.

## Peers

The protocol connects two symmetric peers. Either peer **MAY** initiate a
Request. Application roles and permissions are outside the protocol.

## Sessions

A session scopes Requests, Streams, cancellation, liveness, and cleanup. Each
binding defines how it represents a session.

## Request identifiers

Each peer owns an independent unsigned 16-bit Request ID space for Requests it
sends. The same numeric Request ID **MAY** be active once in each direction. An
initiator **MUST NOT** reuse an ID while its Request is active or after that ID
has been retired by cancellation. An ID completed normally by Reply remains
reusable. A fire-and-forget ID is reusable immediately after dispatch.

For example, peer A can send Request 42 to peer B while peer B concurrently
sends Request 42 to peer A. Peer B's Reply 42 answers A's Request and travels
from B to A; peer A's Reply 42 answers B's Request and travels from A to B.

Message direction disambiguates the two Request 42 operations:

| Frame associated with A's Request | Sender | Direction |
| --- | --- | --- |
| Request and Stream | A | A to B |
| Reply and Request- or Stream-targeting Cancel | B | B to A |
| Stream with `cancelled` confirmation | A | A to B |

The same matrix applies with A and B exchanged for B's Request. A session
Cancel, Close, Ping, and Pong are not attached to one Request direction.

## Request

A normal Request expects exactly one terminal Reply. Only the peer that sends a
Request may send Streams attached to it; those Streams travel in the same
direction as their parent Request. A fire-and-forget Request expects neither a
Reply nor a Stream. Its ID is reusable immediately after dispatch. A Reply or
Stream for a fire-and-forget Request is a protocol violation.

## Reply

A Reply matches the Request ID it answers and may represent success or an
application error. Every associated Stream **MUST** end or be cancelled before
Reply. Reply is terminal: no Stream or second Reply may follow it. The
Request receiver sends the Reply in the direction opposite the Request. The
initiator may reuse the ID after receiving Reply.

## Streams

A Stream is incremental data identified by `(request_id, stream_id)`. One
Request may have multiple Streams. Within its parent Request, a Stream ID
**MUST NOT** be reused.

The first frame for a Stream ID **MUST** set `start`. `start | end` is valid as
a single-frame Stream. A frame with no flags is ordinary data and is valid only
after `start`. `end` or `cancelled` terminates the Stream, and `cancelled`
**MUST NOT** be combined with `start` or `end`. Duplicate `start` and any frame
after termination are protocol violations.

## Cancellation

A Cancel command targets a Stream, a Request, or a session. For a Request or
Stream target, only the Request receiver may send Cancel, in the direction
opposite the parent Request. The Request sender may send one Stream frame with
the `cancelled` flag to confirm that a targeted Stream terminated through
cancellation. That Stream flag is a terminal confirmation, not a Cancel
command; no other Stream frame is valid after the Cancel command.

| Cancel target | Effect |
| --- | --- |
| Stream | Ends only that Stream; its Request and sibling Streams remain active. The Request sender may send the one `cancelled` confirmation described above. |
| Request | Ends the Request and all its Streams without a Reply; retires its Request ID for the session. |
| Session | Ends all active operations and retires their Request IDs; leaves the session usable. |

A Request ID terminated by request or session cancellation is retired and
**MUST NOT** be reused during that session. Stream cancellation alone does not
retire the parent Request ID. After session Cancel, either peer **MAY** send a
new Request using an ID that has not been retired. Apart from the permitted
Stream `cancelled` confirmation, later frames for terminated operations are
protocol violations.

## Close

Close is terminal. After either peer sends or receives Close, it **MUST NOT**
send any protocol frame. Every frame after Close is invalid, including Request,
Reply, Stream, Cancel, Close, Ping, and Pong. A transport binding defines the
required connection shutdown; TCP and Unix-domain `SOCK_STREAM` close the
underlying socket stream.

## Ping and Pong

Ping and Pong perform no application work. Pong mirrors Ping's optional ID and
repeats it when present.

## Errors

Error Reply payloads represent application errors. Malformed frames, invalid
IDs or flags, and lifecycle violations are protocol violations. Implementations
surface protocol violations. Except for mandatory terminal states defined by a
binding or by Close, logging and additional cleanup are implementation choices.

## Application policy

Payload encoding, authentication, authorization, scheduling, backpressure,
timeouts, handshakes, version negotiation, initial requests, and disconnect
policy are explicitly outside the core protocol.
