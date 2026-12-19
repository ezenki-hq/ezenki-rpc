# TCP and Unix stream transport bindings

Status: approved by the user in Sol on 2026-12-19. Implementation waits for
implementation-plan review and the user's switch to Luna. No implementation
worktree has been created.

## Intent and authority

Provide interoperable Go and Rust implementations of the ordered byte-stream
binding, usable with established TCP, Unix-domain SOCK_STREAM, and compatible
TLS streams. `docs/overview.md` and `docs/transports/tcp.md` are authoritative.
One connection carries one session. The existing cores retain all request,
stream, cancellation, retransmission, ID, and liveness lifecycle management.

The requested outcome includes both bindings, canonical wire tests, real
socket and failure tests, repeatable four-direction interoperability tests,
and updated setup and usage documentation. Neither library's core API breaks.

## Approaches

Approved approach: perform I/O directly with independent read and
write serialization. The existing sessions already run independent readers
and ordered writers. Each adapter owns framing, connection termination, and
cancellation safety, without another outbound queue or protocol state machine.

An alternative is adapter-owned background reader/writer tasks. These can
retain partial frames when a caller abandons a wait, but introduce additional
queueing, delivery, task-lifetime, and backpressure policy. They are unnecessary
for the existing core contract. A single loop that blocks reading while it
writes fails the independent-progress requirement and is excluded.

Direct-I/O cancellation policy: cancellation before acquiring the relevant
direction or starting I/O leaves the connection usable. Cancellation after
entering frame I/O closes the whole transport, even if no bytes are known to
have moved yet. The connection is never reused after abandoning partial I/O.
Cancelling a core reply/application wait retains its current core semantics;
it does not cancel the session's transport I/O.

## Public boundaries

Go adds package `github.com/ezenki-hq/ezenki-rpc/go/tcp` inside the existing
module. `tcp.New(conn net.Conn) (*Transport, error)` adopts a non-nil established
connection and returns an implementation of `ezenki.Transport`. Failed
construction does not transfer ownership; successful construction does.
Use only the standard library. Keep encoding and decoding unexported.

Rust adds `ezenki_rpc::tcp::TcpTransport` under `#[cfg(feature = "tcp")]`.
`TcpTransport::new<S>(stream: S) -> Self` accepts
`S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static`.
It implements the existing object-safe `Transport`, including use via
`Arc<dyn Transport>`. The constructor consumes and owns the stream. Type erase
internally if useful; no framing API is public. Construction needs no spawned
task. Feature `tcp` enables Tokio `io-util` and `net`; preserve `default = []`
and use no additional production crate. Platform-specific Unix examples/tests
are gated appropriately.

Both constructors immediately transfer exclusive I/O ownership on success.
Applications must stop reading/writing/closing the adopted connection and must
not wrap the same connection in two sessions. `Initiate`/`initiate` adopts the
connection without sending bytes or adding a protocol handshake. Closing the
transport releases owned resources. Rust additionally releases ownership on
Drop; Go callers must explicitly close the transport or its owning session.
Rust cancellation must not leave a detached task retaining the connection.

Connection establishment, listeners, TLS setup/handshake, socket settings,
automatic reconnection, payload encoding and application scheduling remain
application responsibilities. Generic stream compatibility supports TLS;
no TLS implementation/dependency is added.

## Framing and validation

Implement every frame from the TCP registry (Request, Reply, Stream, all three
Cancel and acknowledgment targets, Close, Ping and Pong). Encode all u16
fields big-endian. Read exactly the header, its fixed fields and any declared
payload. Never read into the following frame or scan for a replacement header.

Use all canonical examples in the TCP document as shared test vectors,
including all Stream flag forms, optional ping IDs, cancellation ID progression
and wraparound, and normal/error Close. Shared fixtures also represent the
wire sequences in the cancellation ordering examples; lifecycle scenarios
exercise those boundaries using the existing cores.

Request, Reply, Close, Ping and Pong permit only flag bit 0. Stream permits
bits 0 and 1. Cancel and acknowledgment flags must be exactly 1, 2 or 4.
Reject undefined types and all reserved/invalid flags. The chosen violation
policy closes on every malformed inbound frame, including violations whose
boundary could otherwise be determined; recovery is not required by the spec.

Close code 0 requires error=false; codes 2 through 5 require error=true;
code 1 and codes 128 through 255 permit either flag; codes 6 through 127 are
invalid. Payload lengths 0 through 65,535 are accepted. Reject 65,536 and
larger outbound payloads before writing any bytes, with no truncation or
implicit splitting. Validate outbound frame fields (including nil Go frame
and target pointers) before I/O. Local invalid input is an error, with no
partial frame emitted. The core may terminate on such a Send failure under
its existing contract; no core pre-admission payload limit is added.

Use the existing Go ProtocolError and Rust ProtocolError as discoverable
sources for inbound framing violations. Rust wraps these in TransportError;
Go errors must remain discoverable through errors.As. Local validation and
I/O errors must be distinguishable from peer framing violations without
parsing strings. Do not duplicate lifecycle validation in the bindings.

## I/O, cancellation and terminal state

Each direction has its own cancellation-aware serialization gate; concurrent
callers cannot interleave frame bytes or consume one another's frame fields.
The cores establish protocol ordering before calling Send/send; the adapters
preserve that sequence. Concurrent raw calls acquire an outbound total order;
they have no implied ordering before acquiring the direction gate.

Loop for partial writes and reads, including short writes with no error;
reject zero-progress writes. A successful Send/send includes flushing buffered
asynchronous output before returning, so a subsequent Close cannot discard a
successfully sent final frame on a compatible TLS or buffered stream.

Go uses context-aware direction acquisition and cancellation notification to
close the connection when an active operation is cancelled. Clean up callbacks
and synchronize their completion so a late callback cannot close the
connection after a successfully completed operation has returned. Prefer
closing over per-operation deadline mutation of an application-supplied Conn.

Rust splits the owned asynchronous stream for independent directions and uses
a shared terminal signal. Active operations select I/O against closure. An
armed drop guard terminates the transport if an in-progress send or receive
future is dropped. Dropping a future waiting for a direction gate does not
terminate the connection. Close drops idle stream halves and wakes active
operations, which must drop their halves rather than return them to usable
state. Account for the generic stream's ownership on every path; no detached
cleanup or continuing writer is permitted. Runtime scheduling remains the
normal cooperative Tokio scheduling model.

EOF before a new header is a terminal disconnection, including remote
half-close. EOF after any frame byte is a ProtocolError describing truncation.
Terminal socket errors close both directions and unblock all pending calls.
Return the originating error, not an incidental later closed-socket error.
Subsequent calls fail promptly. Close is idempotent and races safely with I/O.

Sending Close writes and flushes the entire frame as the final frame and
closes the connection before reporting success. Receiving Close returns that
decoded frame once while terminating the connection and stopping transmission.
Queued operations cannot send after either Close boundary. Receiving Close
may abort an in-flight write by closing the connection; it must not wait on
the write serialization gate. Abrupt closure sends no additional protocol
frame. The cores fan out terminal errors to all pending application operations.

## Verification

Use one language-neutral fixture set under `tests/interop/` for canonical
bytes and descriptions, consumed by both codec test suites. Assert encoding
bytes and decoded logical values independently, not only round trips.

Both languages test every header/flag combination, Close code/flag allocation,
zero/maximum/oversized payloads for all payload-bearing frame kinds, and all
truncation offsets for representative fixed/payload layouts. Exercise nonempty
Close payloads and high-bit IDs. Verify rejected local frames emit no bytes.

Use scripted small-read/small-write and stalled-I/O wrappers, real loopback
TCP connections and Unix sockets, and Rust Tokio duplex streams. Prove blocked
writes do not block reading; concurrent sends remain decodable; Close wakes
pending reader/writer/gate waiters; mid-frame cancellation/drop is terminal;
pre-I/O cancellation is harmless; clean EOF differs from truncation; malformed
input never allows a later valid-looking header to be processed. Test output
flush, Close racing a blocked write, connection ownership/resource release,
and no repeated frames after Close. Use bounded deadlines, channels/barriers
and process cleanup; avoid correctness depending on arbitrary sleeps.

Run session-level tests over real bindings for equal numeric IDs in opposite
directions, success and error Reply, notifications, all Stream chunk forms,
Request and Stream cancellation, acknowledgment before Reply/ID reuse,
session cancellation and continued use, concurrent session cancellation,
duplicate controls/retries and liveness with/without IDs. Include all TCP
specification cancellation ordering examples as deterministic scenarios.

Create Go and Rust interop peer executables and a repeatable local runner.
The runner builds them and tests Go-to-Go, Rust-to-Rust, Go-to-Rust and
Rust-to-Go, over TCP and Unix sockets on supported platforms. Both peers use
the public session APIs for operations; control/ready signals are application
test orchestration, never a new transport handshake. Run operations in both
directions, including concurrent traffic and termination. Assert outcomes,
payloads and cancellation completion with deadlines and failure diagnostics.
Use raw/scripted peers for malformed and deliberately delayed control traffic
that the public cores correctly refuse to generate.

Run existing and new Go tests, Go race tests, existing and new Rust tests
with default/empty features and with tcp, documentation tests/examples,
formatting, and the complete interoperability matrix. Record exact commands
and outcomes. Compare implementation against every approved-plan task before
declaring completion; preserve remaining work and verification status in the
repository across interruptions.

## Documentation and workspace

Update `go/README.md`, `rust/README.md`, `rust/USAGE.md` and root status links;
add `go/USAGE.md` if splitting Go setup from the existing guide helps clarity.
Include compiling setup examples for established TCP and Unix streams,
feature activation, application-configured TLS wrapping, ownership transfer,
payload limits, error/cancellation behavior, close/abort behavior and the
interop command. Preserve the existing custom-transport documentation.

The checkout already has changes in README.md, codex-exec.sh, rust/Cargo.toml,
rust/README.md and untracked go/README.md and rust/USAGE.md. Preserve them;
do not reset, overwrite wholesale, or include unrelated changes in commits.
Baseline: `/usr/local/go/bin/go test ./...` in go/ and
`cargo test --no-default-features --locked` in rust/ both pass. Go is installed
at `/usr/local/go/bin/go` but absent from the current PATH.

Builder choices within these constraints include private helper names/file
splits, fixture and interop orchestration format, detailed test utility design,
and platform-specific test gating. No external service is needed. If an
implementation worktree is used, report its final merge status and offer the
user a merge option. The user switches from Sol to Luna for implementation.
