# Ezenki RPC Go Core Design

## Scope

Build the first Go implementation of the symmetric Ezenki RPC protocol in a
dedicated `go/` module. The core exposes logical frames and manages one session
over an application-supplied transport. Future adapters can import the core
from subpackages in that module. The implementation uses the Go standard
library and includes a test-only in-memory transport.

The [protocol overview](../../overview.md) defines the lifecycle and
direction rules. The [TCP and Unix specification](../../transports/tcp.md)
provides context for ordering and future adapter compatibility. Wire encoding,
transport construction, and adapter-specific validation belong to the
transport packages. Application payloads remain opaque.

## Approaches

A session mutex and a single outbound FIFO let state transitions establish the
order of their frames atomically. A dedicated writer owns transport sends. The
receive loop can apply incoming transitions while Send is blocked, and handlers
run in their own goroutines. This is the proposed design.

A command loop could own the same state without a mutex. It would require
handoff and response channels for application operations and a writer handoff
with the same ordering guarantees. Two synchronous paths sharing a lock across
transport calls would couple incoming progress to writer backpressure.

## Modules and API

- Use module `github.com/ezenki-hq/ezenki-rpc/go`, package `ezenki`, with a Go
  1.22 language baseline.
- Define a sealed `Frame` interface for the eight logical frame structs and a
  sealed `CancelTarget` interface for request, stream, and session target
  structs. Use explicit boolean flags and fixed-width IDs and Close codes.
- Define `Transport` with context-aware `Initiate`, `Send`, and `Receive`,
  and an idempotent `Close` that unblocks transport operations. An adapter may
  open or adopt its connection during Initiate. A session needs independent
  ordered delivery in each direction and concurrent progress of Send and
  Receive. Send hands off a committed frame to the adapter. Send must
  respect cancellation before starting transmission. A transport Close
  after a successful final Send must preserve that final frame.
- Use `NewSession` with a transport and `SessionConfig` containing the
  incoming handler and the cancellation retransmission interval. A zero
  interval selects the one-second default. An explicit `Initiate(ctx)`
  starts the session. Session lifetime is independent of the context used to
  initiate it.
- Use `StartRequest` to return an outgoing handle after dispatch into the
  session's outbound sequence, `Call` to start and await a Reply, and
  `Notify` for fire-and-forget. A reply wait context limits the application's
  wait. The operation lives until Reply, protocol cancellation, or session
  termination.
- Expose IDs and payloads on both handles. On an outgoing handle,
  `SendStream` sends a chunk with application-selected ID and start/end flags,
  and `WaitReply` returns success bytes or a typed application error.
  On an incoming handle, `ReceiveStream` yields chunks in arrival order
  with their stream IDs and flags. The handle exposes success and error
  replies, Request Cancel and Stream Cancel, and a context that signals when the
  Request ends. A fire-and-forget handle permits access to its ID and payload,
  and its handler uses the session lifetime. A session configured without a
  handler cancels unhandled normal Requests and discards unhandled
  fire-and-forget Requests.
- `Session.Cancel` starts or joins local session cancellation and waits for
  synchronization. `Session.Ping` sends an optionally identified Ping and
  awaits its matching Pong. Incoming Ping receives an automatic Pong. One
  Ping may await Pong per identifier, with absence as its own key. A wait
  timeout keeps the key reserved until Pong or session termination so a late
  Pong cannot satisfy a newer Ping. Close carries the caller's logical Close
  frame and shuts down the session.
  `Done` and `Err` expose terminal state to the embedding application.

## State and ordering

The session serializes state transitions and frame commitment under one mutex.
Commitment means admission to the core's ordered outbound sequence. It sets
the ordering boundary and can precede transmission by the adapter.
The writer drains committed frames in order and uses the session context for
transport calls. Application dispatch contexts are checked before commitment.
Blocking waits and application callbacks happen outside the mutex. The
receive loop enqueues incoming stream chunks and can continue processing
control frames if the application has yet to read them. The library copies
payloads across application or transport ownership boundaries.

Maintain separate incoming and outgoing Request state by numeric ID. Allocate
outgoing IDs across the full 16-bit space, skipping active and retired IDs.
Release normally completed IDs when their Reply is dispatched or consumed, as
appropriate to the direction. Fire-and-forget reserves no lifecycle state
after commitment to the outbound sequence. Handles retain the identity of the
original operation even if the numeric ID becomes reusable. Retire cancelled
Request IDs for the session in both directions.

Track each Stream's start, completion, and cancellation under its Request.
A Stream Cancel applies only to its target. An ended outgoing Stream can
acknowledge a valid Cancel that crossed its end. A Reply requires terminal
Streams and acknowledgment of every outstanding Stream Cancel for the
Request. Applications decide which Streams they expect.

## Cancellation

Apply local cancellation and enqueue its command together. Retransmit each
pending cancellation on the configured interval. Keep narrower commands
pending even if a broader cancellation covers their target. A peer's first
valid Cancel applies its effects and commits an acknowledgment behind
already committed frames. A valid duplicate commits an acknowledgment
without changing operations created since the original. A duplicate
acknowledgment has no effect. Data covered by a local cancellation is
discarded before its acknowledgment boundary. The same data after the
boundary is a protocol violation.

Retain at most one queued retransmission per cancellation while the writer
is backpressured. On acknowledgment, discard retransmissions that have not
started transport Send. Link queued retries to the cancellation instance so
an older retry entry cannot survive into a reused cancellation ID.

Retain enough per-Request cancellation history to validate duplicates across
normal Reply and Request ID reuse, including reuse by fire-and-forget.
Ordered delivery places all Cancel retransmissions ahead of the terminal
Reply and their acknowledgments ahead
of a new Request reusing that ID. For a retired Request, retain the
cancellation state needed for valid crossed or retransmitted control frames
until session termination.

Use the consecutive modulo-65,536 session cancellation sequence, beginning
at zero independently in each direction. One local ID may await
acknowledgment. An ordered transport and an acknowledgment committed for
each command in arrival order make the most recent peer ID sufficient to
recognize retransmissions, and the most recently completed local ID
sufficient to recognize duplicate acknowledgments through wraparound.
Cancel retires tracked active Requests in both directions. During a local
session cancellation, suppress new outgoing Requests, drop pre-acknowledgment
application frames, and retire the IDs of discarded normal Requests whose
operations overlap the barrier. Cancellation control, liveness, and Close
remain processable. Concurrent session cancellations keep independent
acknowledgment barriers. A remote acknowledgment precedes any new outgoing
Request that depends on its commitment.

## Termination and verification

Distinguish remote application-error Reply, protocol violation, local API
misuse, operation cancellation, and session termination. Surface a protocol
violation as a typed terminal cause and close the transport. A terminal
transport error preserves its cause. Local Close ends application operations
and accepts no further frames into the outbound sequence when it commits the
terminal frame. It closes the transport after Send completes and aborts the
transport if its caller's context expires first. A received Close terminates
the session promptly, cancelling a blocked Send and discarding remaining
queued frames. All terminal paths unblock waiters, cancel handler contexts,
and release session state.

Use a controllable, ordered in-memory transport to test two full peers and a
peer driven by raw logical frames. Exercise Request ID reuse and exhaustion,
incremental Streams, crossed and repeated cancellations, independent
simultaneous barriers, terminal errors, and nested calls from a handler.
Verify from `go/` with `go test ./...`, `go vet ./...`, and
`go test -race ./...`.
