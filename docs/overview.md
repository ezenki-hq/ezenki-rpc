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
binding defines how it represents a session and preserves protocol lifecycle
ordering.

A terminal transport disconnection closes the session. All active Requests and
Streams and all pending cancellations terminate. Implementations **MUST**
notify pending application operations of session termination and release
session-scoped state. No protocol frame, including Close or Cancel
Acknowledged, is required after disconnection. Reconnection and retry of
application Requests are outside the protocol.

## Request identifiers

Each peer owns an independent unsigned 16-bit Request ID space for Requests it
sends. The same numeric Request ID **MAY** be active once in each direction.
An initiator **MUST NOT** reuse an ID while its Request is active or after
that ID has been retired by cancellation. An ID completed normally by Reply
remains reusable. A fire-and-forget ID is reusable immediately after dispatch
into the binding's outbound frame sequence.

For example, peer A can send Request 42 to peer B while peer B concurrently
sends Request 42 to peer A. Peer B's Reply 42 answers A's Request and travels
from B to A; peer A's Reply 42 answers B's Request and travels from A to B.

Message direction disambiguates the two Request 42 operations:

| Frame associated with A's Request | Sender | Direction |
| --- | --- | --- |
| Request and Stream | A | A to B |
| Reply and Request- or Stream-targeting Cancel | B | B to A |
| Request- or Stream-targeting Cancel Acknowledged | A | A to B |

The same matrix applies with A and B exchanged for B's Request. Session Cancel,
session Cancel Acknowledged, Close, Ping, and Pong are not attached to one
Request direction.

## Request

A normal Request expects exactly one terminal Reply unless terminated by
cancellation or session closure. Only the peer that sends a Request may send
Streams attached to it; those Streams travel in the same direction as their
parent Request.

A fire-and-forget Request expects neither a Reply nor a Stream and has no
active Request lifecycle after dispatch. Its ID is reusable immediately after
dispatch, independently of application processing. A Reply, Stream, or
Request-targeting Cancel for a fire-and-forget Request is a protocol violation.

Applications are responsible for determining which Streams are expected for
a Request and when no additional Streams are required. The protocol does not
define a separate end-of-input message.

## Reply

A Reply matches the Request ID it answers and may represent success or an
application error. Every associated Stream **MUST** end or be cancelled, and
every outstanding Stream cancellation for that Request **MUST** be
acknowledged before Reply. The application **MUST** ensure that no further
Streams are expected for the Request before sending Reply.

Reply is terminal: no new Stream or second Reply may follow it. The Request
receiver sends the Reply in the direction opposite the Request. The initiator
may reuse the ID after receiving Reply. Retransmitted cancellation
acknowledgments are handled as described under Cancellation.

## Streams

A Stream is incremental data identified by `(request_id, stream_id)`. One
Request may have multiple Streams. Within its parent Request, a Stream ID
**MUST NOT** be reused.

The first frame for a Stream ID **MUST** set `start`. `start | end` is valid as
a single-frame Stream. A frame with no flags is ordinary data and is valid only
after `start`. The `end` flag terminates the Stream normally. A Stream may also
be terminated by a Cancel command; its cancellation is acknowledged using
Cancel Acknowledged, not a Stream flag.

Duplicate `start` and any Stream frame after termination are protocol
violations, except for applicable in-flight frames discarded during
cancellation.

## Cancellation

A Cancel command targets a Stream, a Request, or a session. For a Request or
Stream target, only the Request receiver may send Cancel, in the direction
opposite the parent Request. Either peer **MAY** send a session Cancel.

Cancel Acknowledged is a separate protocol message that mirrors the target
and identifiers of the Cancel command it acknowledges and travels in the
opposite direction from that command.

| Cancel target | Effect |
| --- | --- |
| Stream | Ends only that Stream; its Request and sibling Streams remain active. |
| Request | Ends the Request and all its Streams without a Reply; retires its Request ID for the session. |
| Session | Ends all active Requests and Streams in both directions and retires their Request IDs; leaves the session usable after synchronization. |

A Request ID terminated by Request or session cancellation is retired and
**MUST NOT** be reused by its owner during that session. Stream cancellation
alone does not retire the parent Request ID.

### Acknowledgment and retransmission

The peer issuing Cancel **MUST** apply its local cancellation state when it
issues the command. The peer receiving a valid Cancel **MUST** apply the
cancellation upon processing it, stop transmitting new data for the affected
operation, and return a corresponding Cancel Acknowledged.

Cancel Acknowledged confirms that the cancellation has been processed at the
protocol level. It does not require application-level cleanup to have
finished and is not a Reply to the cancelled Request.

Until the corresponding Cancel Acknowledged is received or the session
closes, the cancellation sender **MUST** periodically retransmit the same
Cancel command with the same target and identifiers. The retransmission
interval is application-defined.

Only one unacknowledged cancellation operation for the same target may be
outstanding at a time. Retransmissions belong to that operation and do not
create new cancellation operations.

Cancellation **MUST** be idempotent. A peer receiving a duplicate Cancel
**MUST** return another matching Cancel Acknowledged, without reapplying the
cancellation or repeating its effects. A valid Stream Cancel that crosses the
Stream's normal termination **MUST** still be acknowledged. Acknowledgments
for an already acknowledged cancellation are ignored.

A broader cancellation may terminate operations with cancellation commands
already outstanding. Those commands remain subject to acknowledgment and
retransmission until acknowledged or the session closes. They **MUST NOT**
repeat cancellation effects on subsequently created operations.

### In-flight frames

The cancellation sender **MUST** ignore applicable data and operation frames
that were already in flight when it issued Cancel. The peer receiving Cancel
**MUST NOT** transmit new frames for an operation terminated by that command,
other than cancellation control messages.

The acknowledgment establishes the completion boundary for the cancelled
operation. Transport bindings **MUST** preserve this ordering boundary so that
in-flight operation frames cannot be mistaken for new operations or valid
post-acknowledgment data.

Further operation frames for a cancelled operation after that boundary are
protocol violations. Retransmitted Cancel and Cancel Acknowledged messages
are handled under the acknowledgment rules rather than treated as invalid
operation frames.

### Session cancellation

Session Cancel carries an unsigned 16-bit cancellation ID. Each peer has
an independent session cancellation ID space, separate from Request and
liveness identifiers. The acknowledgment carries the same cancellation ID.
Retransmissions **MUST** retain the ID of the original session Cancel.

Each peer **MAY** have at most one session cancellation of its own awaiting
acknowledgment. A new session cancellation **MUST** be distinguishable from a
retransmission of a previous cancellation. A binding that permits reuse of
session cancellation IDs **MUST** define how it prevents an earlier command
or acknowledgment from being confused with a new cancellation.

When initiating session Cancel, the initiating peer terminates its active
operations in both directions and **MUST NOT** initiate new Requests until
it receives the corresponding Cancel Acknowledged. It **MUST** ignore
pre-acknowledgment application frames in the opposite direction, including
in-flight Requests, and retire IDs for affected tracked Requests. This does
not prevent it from processing cancellation control messages or Close.

When the other peer processes a new session Cancel, it terminates its
active operations in both directions and replies with the matching Cancel
Acknowledged. It **MAY** initiate new Requests after dispatching that
acknowledgment, provided it is not itself awaiting acknowledgment of an
independently initiated session Cancel.

Both peers **MAY** issue session Cancel concurrently. Each cancellation is
acknowledged independently. Neither peer may initiate new Requests while
awaiting acknowledgment of its own session Cancel.

A duplicate session Cancel is acknowledged again without cancelling any
operations created after the original cancellation was processed.

After session cancellation synchronization, either peer **MAY** send new
Requests using IDs that have not been retired. Request ID retirement is
authoritative at the peer that owns the ID; peers **MUST** retain sufficient
state to prevent cancelled operations and their retransmissions from being
confused with new operations.

## Close

Close is terminal. After a peer sends or receives Close, it **MUST NOT** send
any further protocol frame. Every frame transmitted by a peer after sending
Close is invalid, including Request, Reply, Stream, Cancel, Cancel
Acknowledged, Close, Ping, and Pong.

Frames already in flight when the local peer closes the session are not
processed as new application operations. A transport binding defines the
required connection shutdown; TCP and Unix-domain `SOCK_STREAM` close the
underlying socket stream.

All outstanding operations terminate as described under Sessions.

## Ping and Pong

Ping and Pong perform no application work. Pong mirrors Ping's optional ID
and repeats it when present.

## Errors

Error Reply payloads represent application errors. Malformed frames, invalid
IDs or flags, and lifecycle violations are protocol violations. Implementations
**MUST** surface protocol violations. Except for mandatory terminal states
defined by a binding or by Close, logging and additional cleanup are
implementation choices.

## Application policy

Payload encoding, authentication, authorization, scheduling, backpressure,
application operation timeouts, handshakes, version negotiation, initial
requests, reconnection policy, and disconnect policy beyond required session
termination are outside the core protocol.

The cancellation retransmission interval is application-defined; cancellation
acknowledgment, retransmission, and idempotency are protocol requirements.
