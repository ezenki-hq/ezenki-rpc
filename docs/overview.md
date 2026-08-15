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

Each peer owns an independent unsigned 16-bit Request ID space for Requests it sends.
The same numeric Request ID **MAY** be active once in each direction. An
initiator **MUST NOT** reuse one of its IDs while that Request is active.

For example, peer A can send Request 42 to peer B while peer B concurrently
sends Request 42 to peer A. Peer B's Reply 42 answers A's Request and travels
from B to A; peer A's Reply 42 answers B's Request and travels from A to B.

## Request

A normal Request expects exactly one terminal Reply. A fire-and-forget Request
expects neither a Reply nor a Stream. Its ID is reusable immediately after
dispatch. A Reply or Stream for a fire-and-forget Request is a protocol
violation.

## Reply

A Reply matches the Request ID it answers and may represent success or an
application error. Every associated Stream **MUST** end or be cancelled before
Reply. Reply is terminal: no Stream or second Reply may follow it. The
initiator may reuse the ID after receiving Reply.

## Streams

A Stream is incremental data identified by `(request_id, stream_id)`. One
Request may have multiple Streams. A Stream starts once and terminates through
end, stream cancellation, request cancellation, or session termination.

## Cancellation

A Cancel targets a Stream, a Request, or a session.

| Cancel target | Effect |
| --- | --- |
| Stream | Ends only that Stream; its Request and sibling Streams remain active. |
| Request | Ends the Request and all its Streams without a Reply. |
| Session | Ends all active operations without requiring the underlying connection to close. |

The relevant IDs become reusable when cancellation terminates their scope.
Later frames for terminated operations are protocol violations.

## Close

Close ends the session scope and forbids new Request, Reply, or Stream frames.

## Ping and Pong

Ping and Pong perform no application work. Pong mirrors Ping's optional ID and
repeats it when present.

## Errors

Error Reply payloads represent application errors. Malformed frames, invalid
IDs or flags, and lifecycle violations are protocol violations. Implementations
surface protocol violations but choose their own reaction.

## Application policy

Payload encoding, authentication, authorization, scheduling, backpressure,
timeouts, handshakes, version negotiation, initial requests, and disconnect
policy are explicitly outside the core protocol.
