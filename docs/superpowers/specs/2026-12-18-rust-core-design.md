# Ezenki RPC Rust Core Design

## Intent and scope

Build a standalone library crate in `rust/`, package `ezenki-rpc`, library
`ezenki_rpc`, version `0.1.0`. It provides symmetric asynchronous RPC over an
application-supplied transport. Tokio supplies tasks, channels, timers, and
shutdown notification. There are no transport bindings in this change.

[The protocol overview](../../overview.md) is authoritative for core semantics.
[The TCP specification](../../transports/tcp.md) supplies ordering examples and
the session cancellation ID sequence used by the existing implementation.
The Go library is a reference for behavior and test cases, not API shape.
No wire handshake is defined by the core protocol.

The user approved the session-task approach and this written design in the
conversation, including supplying a transport through `Arc<dyn Transport>`.
This document is the approved contract for implementation planning.

## Approaches

1. **Chosen: a session task owns protocol state.** Public handles submit
   commands; independent reader and writer tasks perform transport operations.
   One owner establishes state changes and frame ordering without holding a
   lock across transport awaits. This makes Rust ownership straightforward,
   at the cost of command and completion channels.
2. **Shared state and a mutex.** This follows Go more closely, but requires
   careful lock boundaries, notification handling, and shutdown coordination
   throughout each public operation.

Both support independent receive progress while sends are blocked. An event
loop that awaits transport sends directly cannot meet that requirement.

## Crate and dependency boundaries

- Use Rust edition 2021 and stable Rust. Document the compiler used for
  validation; do not promise an untested minimum compiler version.
- Production dependencies are Tokio and, if useful, a small error-derivation
  dependency. Use standard-library boxed futures for transport methods.
  Avoid a serialization framework or an async-trait dependency.
- `Cargo.toml` has `default = []`. Core functionality always remains
  available with `--no-default-features`. Future bindings each get their own
  `#[cfg(feature = "...")]` module and optional dependencies; introduce no
  placeholder TCP feature or transport module now.
- Include package description, repository, readme, keywords, categories, and
  an explicit package file list. Do not invent a license grant: this repository
  currently has no license file. Document that licensing must be resolved by
  the owner before distribution; packaging checks may report missing license
  metadata. This does not block building or testing the crate.
- Keep the Go module and protocol specifications unchanged. Update the root
  README to link the Rust library and accurately describe transport status.
- No TCP, Unix socket, WebSocket, WASM binding, codec, byte header parser,
  payload length limit, authentication, reconnect, or application retry policy.

## Logical frames and transport

Use owned `Vec<u8>` payloads, unsigned 16-bit identifiers, and Rust enums with
associated data structures:

- `Frame::{Request(RequestFrame), Reply(ReplyFrame), Stream(StreamFrame),
  Cancel(CancelTarget), CancelAcknowledged(CancelTarget), Close(CloseFrame),
  Ping(Option<u16>), Pong(Option<u16>)}`.
- Request has `request_id`, `no_reply_or_streams`, and `payload`.
- Reply has `request_id`, `error`, and `payload`.
- Stream has `request_id`, `stream_id`, `start`, `end`, and `payload`.
- `CancelTarget::{Request { request_id }, Stream { request_id, stream_id },
  Session { cancel_id }}` is copyable, comparable, and hashable.
- Close has `code: u8`, `error: bool`, and `payload`. Close code allocation
  and wire flag validation belong to a future binding. The core treats Close
  metadata as opaque, matching the transport-neutral protocol and Go core.

Export a future alias `TransportFuture<'a, T> = Pin<Box<dyn
Future<Output = Result<T, TransportError>> + Send + 'a>>` and an object-safe
`Transport: Send + Sync + 'static`:

```rust
fn initiate(&self) -> TransportFuture<'_, ()>;
fn send(&self, frame: Frame) -> TransportFuture<'_, ()>;
fn receive(&self) -> TransportFuture<'_, Frame>;
fn close(&self) -> Result<(), TransportError>;
```

`TransportError` preserves a boxed `Error + Send + Sync` source and can be
constructed by third-party adapters. `close` is idempotent, prompt, and
unblocks all active operations. A successful send followed by close preserves
the final frame. Send and receive progress independently, with exactly one
active send and one active receive per session. Delivery is reliable and
ordered within each direction. A failed operation is terminal; there is no
core retry of application frames. Cancellation retransmission is distinct.

Dropping a transport future during terminal shutdown must stop its activity;
an adapter cannot leave a detached operation transmitting after close.
Normal event-loop selection must not repeatedly drop partial receive/send
futures. Independent I/O tasks await each transport operation to completion.
Adapters establish/adopt connections in `initiate`; the core sends no frame
until initiation succeeds. Framing failures surface through the transport
error source, while state violations have a distinct core protocol error.

## Public asynchronous API

Proposed stable names/signatures (all errors below use the public `Error`):

```rust
Session::initiate(transport: Arc<dyn Transport>, config: SessionConfig)
    -> impl Future<Output = Result<(Session, IncomingRequests), Error>>;
Session::start_request(&self, payload: Vec<u8>)
    -> impl Future<Output = Result<OutgoingRequest, Error>>;
Session::call(&self, payload: Vec<u8>)
    -> impl Future<Output = Result<Vec<u8>, Error>>;
Session::notify(&self, payload: Vec<u8>)
    -> impl Future<Output = Result<(), Error>>;
Session::cancel(&self) -> impl Future<Output = Result<(), Error>>;
Session::ping(&self, id: Option<u16>)
    -> impl Future<Output = Result<(), Error>>;
Session::close(&self, frame: CloseFrame)
    -> impl Future<Output = Result<(), Error>>;
Session::abort(&self);
Session::closed(&self) -> impl Future<Output = Error>;
IncomingRequests::recv(&mut self)
    -> impl Future<Output = Result<IncomingRequest, Error>>;
OutgoingRequest::id(&self) -> u16;
OutgoingRequest::reply(&self)
    -> impl Future<Output = Result<Vec<u8>, Error>>;
OutgoingRequest::send_stream(&self, chunk: StreamChunk)
    -> impl Future<Output = Result<(), Error>>;
IncomingRequest::id(&self) -> u16;
IncomingRequest::payload(&self) -> &[u8];
IncomingRequest::no_reply_or_streams(&self) -> bool;
IncomingRequest::recv_stream(&mut self)
    -> impl Future<Output = Result<StreamChunk, Error>>;
IncomingRequest::reply(&self, payload: Vec<u8>)
    -> impl Future<Output = Result<(), Error>>;
IncomingRequest::reply_error(&self, payload: Vec<u8>)
    -> impl Future<Output = Result<(), Error>>;
IncomingRequest::cancel(&self)
    -> impl Future<Output = Result<(), Error>>;
IncomingRequest::cancel_stream(&self, stream_id: u16)
    -> impl Future<Output = Result<(), Error>>;
IncomingRequest::finished(&self) -> impl Future<Output = Result<(), Error>>;
```

`Session` is cloneable. `IncomingRequests` has one consumer; request handles
need not be cloneable. `StreamChunk` contains `stream_id`, `start`, `end`, and
owned `payload`; its parent ID comes from the handle. Session configuration
contains `cancel_retry_interval: Duration`, defaults to one second, and
rejects zero. No application callback runs in the state-owning task.

`start_request`, notify, reply, stream send, and scoped cancellation return
when admitted to the outbound sequence, rather than awaiting network I/O.
`cancel` starts or joins the single local session cancellation and waits for
its matching acknowledgment. `ping` waits for Pong. `close` terminates local
application operations immediately, then waits for final Close send and
transport shutdown. `abort` terminates promptly without sending Close.

Timeouts use `tokio::time::timeout` or `select!`. Once a command is committed,
dropping its future does not undo the command or remove cancellation retry
obligations. Before commitment the actor skips commands whose response
receiver was dropped. Dropping an individual reply, cancellation, or ping
wait does not cancel the protocol operation. A dropped Ping wait keeps its
optional identifier reserved until Pong or termination. Abandoning a Close
wait leaves graceful Close progressing; use `abort` to interrupt a blocked
send. Dropping initiation before completion closes the transport and leaves
no spawned session tasks.

An incoming handle's `finished` reports normal Reply completion, cancellation,
or terminal session error. Dropping a normal incoming request without a
terminal action issues Request cancellation; fire-and-forget needs no action.
Dropping the incoming-request receiver cancels queued and future normal
requests and discards notifications, without disabling outgoing requests.
Dropping an outgoing handle does not send cancellation, since only the
request receiver is permitted to cancel that request. All application-facing
owners share a lifetime guard; when the last session/receiver/request owner
is dropped, the transport and driver tasks terminate. Tasks themselves do
not retain this ownership guard.

## State ownership and delivery

The session task owns directional request tables, stream states, ID allocators,
all cancellation history, pending ping waiters, and the outbound FIFO.
An independent writer takes one entry at a time. State transitions append
frames atomically in actor order; the reader remains independent of blocked
send. Do not place a blocking application delivery await on this path.

Use session-managed delivery queues for incoming requests and stream chunks,
with wake notifications to public consumers. Protocol lifecycle remains owned
by the actor; a short synchronous queue mutex is permitted for atomic consumer
dequeue and actor purge, and is never held across await. Purge cancelled
buffered operations before delivery and wake pending reads. Dropping a receive
future must not lose an item: dequeue only in the consumer's returning poll,
with no later await. A notification handoff alone must not consume the item.
Store internal request records in the pending-delivery queue, not public
handles containing the application lifetime guard. Construct public ownership
only when delivering to the consumer; driver tasks must not retain that guard
indirectly through queues or protocol records.
Unbounded buffering is an explicit base-library policy; applications must
consume data and enforce resource policy. No implicit truncation or dropped
data. Arbitrary bounded application queues must not stall cancellation.

Each request handle has an internal generation/operation identity independent
of its numeric ID. All commands validate that identity, including reply,
stream send, cancellation, stream receive, and Drop cleanup. An old handle
must never affect a newly allocated request using the same numeric ID.

Allocate the full 0..=65,535 outgoing ID range, wrapping and skipping active
and retired IDs. Track incoming IDs independently. Equal numbers in opposite
directions are valid. Normal Reply frees IDs; notification IDs are reusable
after commitment. A notification has no request/stream/reply/cancel lifecycle.
Reject invalid local operations without terminating an otherwise usable
session. Remote lifecycle violations terminate it with a protocol cause.

Streams travel only from request sender to receiver. Track never-started,
open, ended, and cancelled states; retain terminated IDs within a parent.
First chunk requires start, start|end and empty payloads are valid, duplicate
start and post-terminal chunks are invalid. Reply is allowed only after all
known streams terminate and all pending stream cancellations are acknowledged.
The application decides when no additional streams are expected.

## Cancellation and ordering

Apply a local cancellation and enqueue its Cancel together. Request cancellation
retires the incoming request ID and terminates all streams; Stream cancellation
only affects that stream and purges its unread chunks. The Cancel receiver
modifies outgoing request/stream state and commits a mirrored acknowledgment
behind any previously committed frames. No new affected application frames
may be committed. A valid Stream Cancel crossing normal end is acknowledged.

Periodically retransmit the identical target until acknowledgment or session
termination. There is at most one pending operation per target and at most
one queued retry per operation. Queue entries carry operation identity, so
the writer discards retries that have not started when acknowledgment arrives.
Broader cancellations preserve narrower acknowledgment and retry obligations.

Retain cancellation history so duplicates are acknowledged without effects,
duplicate acknowledgments are ignored, and unknown acknowledgments fail.
Discard applicable in-flight operation frames before the matching boundary;
after it they are protocol violations. Cancellation control always remains
processable. A session acknowledgment closes all prior discard allowances,
even while narrower cancellations continue to await their own acknowledgments.
An incoming new session Cancel also supersedes old scoped discard allowances.

For normally replied requests with cancelled streams, retain duplicate-control
history until ordering proves it obsolete: incoming stream acknowledgment
history until a new Request with that ID; outgoing received-Cancel history
until allocating a new Request/notification with that ID. Retired requests
retain sufficient stream and cancellation metadata for the session. Stale
history must never cancel a new generation.

Session cancellation terminates tracked operations in both directions and
retires their IDs. While awaiting the local session acknowledgment, reject
new outgoing requests/notifications and discard incoming application frames;
retire incoming normal request IDs observed during that interval. Keep
Close, cancellation commands/acknowledgments, and ping/pong processable.

Use independent consecutive session cancellation IDs beginning at zero,
advancing modulo 65,536. Recognize the last received ID as a duplicate and
the next ID as new; other IDs violate this ordering contract. Retain the
most recently completed local ID for duplicate acknowledgments, including
while awaiting the next ID. Do not retain all historical session IDs across
wraparound. The core documents ordered delivery as a transport requirement,
which permits this sequence independently of wire encoding.

Commit acknowledgment of a new remote session Cancel before allowing any
new outgoing request. Concurrent local/remote session cancellations have
independent barriers, even when IDs are equal. Duplicate session Cancel must
not cancel operations created after its original processing.

## Termination and errors

Expose typed local misuse, ID exhaustion, session cancellation in progress,
operation cancelled, application-error payload, protocol violation, transport
failure with operation/source, and session termination with Close metadata
or terminal cause. Shared terminal causes may use `Arc` to remain clonable
and preserve `std::error::Error::source`. Avoid string-only transport errors.

Incoming Ping gets an automatic Pong with the same `Option<u16>`. Only one
outstanding local Ping per key (None differs from Some(0)); an unmatched Pong
is a protocol violation, following the Go policy. Waiter timeout does not
release the key early.

Local Close stops application operations and rejects further admissions,
discards unsent queue entries, and sends Close after any frame whose Send
has already started. Close must be the last transmitted frame; shutdown
preserves it when Send succeeds. Remote Close, abort, protocol error, or any
transport error terminates promptly, closes transport, interrupts active I/O,
discards queues, releases protocol state, and wakes all waiters exactly once.
Never wait for a blocked writer to process remote Close. Preserve the first
terminal cause. No frame is required after terminal disconnection.

## Verification and documentation

Provide a test-only mock transport supporting paired peers, raw frame
injection, send capture, initiation/send/receive failures, controlled blocking,
close notification, and deterministic acknowledgment gates. Use paused Tokio
time and explicit barriers rather than timing-sensitive sleeps for retry tests.

Test normal/error requests, equal directional IDs, nested symmetric calls,
notifications, ID reuse/wrap/exhaustion/retirement, stale handles, stream
lifecycles, duplicate/crossed/scoped/session cancellations, in-flight discard
boundaries, pending narrow commands across broader cancellations, concurrent
barriers, session cancellation counter wrap, blocked-writer queue behavior,
cancelled async waits, incoming-consumer drop, final-owner drop, Close, and all
transport failure paths. Include payloads larger than 65,535 bytes to prove the
core has not inherited a TCP per-frame length limit.

Public rustdoc and a crate README explain lifecycle, transport contracts,
feature boundaries, drop/timeout semantics, buffering policy, and application
responsibility before Reply. Include a compiling example using a small mock
adapter; no socket dependencies. Link protocol docs using repository URLs so
the packaged README works outside this checkout.

Acceptance commands from the repository root:

```text
cargo fmt --manifest-path rust/Cargo.toml -- --check
cargo test --manifest-path rust/Cargo.toml --no-default-features
cargo test --manifest-path rust/Cargo.toml --all-features
cargo clippy --manifest-path rust/Cargo.toml --all-targets --all-features -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --manifest-path rust/Cargo.toml --no-deps --all-features
cargo package --manifest-path rust/Cargo.toml
```

Install a stable Rust toolchain during implementation if unavailable; it is
absent in the initial environment. No registry publication or push is requested.
Before completion compare actual work with every approved plan task, preserve
unfinished work in the repository, and report any worktree's merge status and
offer the user the option to merge it.

## Decisions left to implementation

Private module layout, internal command enum variants, notification primitives,
error helper names, and test fixture helpers may be chosen by the implementer
while preserving the contracts above. The implementation plan will lock down
file boundaries and task interfaces. Avoid unsafe code and unrelated changes.
