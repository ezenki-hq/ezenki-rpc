# Ezenki RPC Protocol Documentation Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Publish the initial Ezenki RPC overview and normative TCP/Unix `SOCK_STREAM` frame specification with consistent lifecycle rules and verified hexadecimal examples.

**Architecture:** Use a layered documentation set: the root README is the concise entry point, `docs/overview.md` owns transport-neutral semantics, and `docs/transports/tcp.md` owns byte-level framing. Keep application policy and payload schemas outside the protocol while linking the layers so readers can move from concepts to encoding details.

**Tech Stack:** CommonMark/GitHub-Flavored Markdown, POSIX shell checks, Git

## Global Constraints

- Use symmetric `peer` terminology; examples may identify a host, module, runtime, process, or service.
- Describe one logical session per TCP or Unix-domain `SOCK_STREAM` connection.
- Support bidirectional request initiation with independent unsigned 16-bit request-ID spaces per peer.
- Send Streams in the same direction as their parent Request; send Reply and Request- or Stream-targeting Cancel in the opposite direction.
- Encode every multi-byte integer as unsigned big-endian network byte order.
- Keep payload bytes opaque and limit each frame payload to 65,535 bytes.
- Permit Request ID reuse after normal Reply, but retire IDs whose Requests terminate by request or session cancellation for the rest of the session.
- Enforce the complete Stream first-frame, flag, termination, and no-reuse state machine.
- A fire-and-forget Request permits no Reply or Streams and immediately releases its request ID.
- Keep the connection usable after session Cancel, but make Close terminal and close the underlying socket stream.
- Stop parsing after any invalid header that prevents determining frame length; notify the implementer and leave logging and additional cleanup as policy.
- Do not specify payload encoding, authentication, authorization, scheduling, backpressure, timeouts, handshakes, version negotiation, initial requests, or disconnect policy.
- Do not implement Rust, Go, WASM, or any protocol library in this plan.

---

## File Map

- `README.md`: brief project introduction, capability summary, project status, and links to specifications.
- `docs/overview.md`: normative transport-neutral peer, session, request, reply, stream, cancellation, close, liveness, and policy-boundary semantics.
- `docs/transports/tcp.md`: normative TCP/Unix `SOCK_STREAM` message registry, binary layouts, fields, flags, lifecycle constraints, close codes, canonical byte vectors, and implementer conformance checklist.

### Task 1: Project Entry Point

**Files:**
- Create: `README.md`
- Reference: `docs/superpowers/specs/2026-08-15-protocol-documentation-design.md`

**Interfaces:**
- Consumes: approved project purpose, scope, and terminology from the design spec.
- Produces: stable links to `docs/overview.md` and `docs/transports/tcp.md` and the concise public description used by repository visitors.

- [ ] **Step 1: Write the README**

Create `README.md` with this exact section order and content requirements:

```markdown
# Ezenki RPC

Ezenki RPC is a compact protocol for fast communication between modules,
runtimes, processes, and services.

It defines symmetric request/reply communication, fire-and-forget requests,
incremental streams, cancellation, session close, and liveness checks. Either
peer may initiate requests. Application payloads and policies remain under the
implementer's control.

## Status

Ezenki RPC is currently a protocol specification. The first transport binding
targets TCP and Unix-domain `SOCK_STREAM` sockets. Rust, Go, WASM, and other
integrations are planned but are not implemented yet.

## Documentation

- [Protocol overview](docs/overview.md) — transport-neutral concepts and
  lifecycle rules.
- [TCP and Unix `SOCK_STREAM` transport](docs/transports/tcp.md) — binary frame
  layouts, flags, examples, and conformance guidance.

## Design priorities

- Small binary frames
- Concurrent bidirectional calls
- First-class streaming and cancellation
- Runtime- and payload-encoding independence
- Implementer control over policy
```

- [ ] **Step 2: Check the README terminology and links**

Run:

```bash
rg -n '\b(plugin|platform|client)\b' README.md || true
test "$(rg -o 'docs/overview\.md' README.md | wc -l)" -eq 1
test "$(rg -o 'docs/transports/tcp\.md' README.md | wc -l)" -eq 1
```

Expected: the first command prints nothing, and both `test` commands exit 0.

- [ ] **Step 3: Commit the entry point**

```bash
git add README.md
git commit -m "docs: introduce Ezenki RPC"
```

### Task 2: Transport-Neutral Protocol Overview

**Files:**
- Create: `docs/overview.md`
- Reference: `docs/superpowers/specs/2026-08-15-protocol-documentation-design.md`

**Interfaces:**
- Consumes: the public terminology established in `README.md`.
- Produces: the normative concepts and lifecycle rules referenced by the TCP binding; defines `peer`, `session`, `Request`, `Reply`, `Stream`, `Cancel`, `Close`, `Ping`, and `Pong`.

- [ ] **Step 1: Write the overview introduction and normative-language rules**

Create `docs/overview.md` beginning with:

```markdown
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
```

- [ ] **Step 2: Document peers, sessions, and directional ID ownership**

Add sections named `Peers`, `Sessions`, and `Request identifiers` that state:

```text
- Either peer MAY initiate a Request.
- Application roles and permissions are outside the protocol.
- A session scopes Requests, Streams, cancellation, liveness, and cleanup.
- Each binding defines how it represents a session.
- Each peer owns an independent 16-bit Request ID space for Requests it sends.
- The same numeric Request ID MAY be active once in each direction.
- An initiator MUST NOT reuse one of its IDs while active or after cancellation retires it.
- An ID completed normally by Reply remains reusable.
```

Include a compact example in which peer A and peer B both concurrently initiate
Request 42. Include a direction matrix showing that Request and Stream travel
from the Request sender to receiver, while Reply and Request- or Stream-targeting
Cancel travel in the opposite direction. Trace both Request 42 operations to
show that frame direction selects the correct peer-owned ID space.

- [ ] **Step 3: Document Request and Reply lifecycles**

Add `Request` and `Reply` sections with these normative rules:

```text
- A normal Request expects exactly one terminal Reply.
- A fire-and-forget Request expects neither a Reply nor a Stream.
- A fire-and-forget ID is reusable immediately after dispatch.
- A Reply matches the Request ID it answers.
- A Reply may represent success or an application error.
- Every associated Stream MUST end or be cancelled before Reply.
- Reply is terminal; no Stream or second Reply may follow it.
- The Request receiver sends Reply opposite the Request direction.
- The initiator may reuse the ID after receiving Reply because normal completion does not retire it.
```

- [ ] **Step 4: Document Stream and cancellation lifecycles**

Add `Streams` and `Cancellation` sections. Define a Stream as incremental data
identified by `(request_id, stream_id)`. State that only the Request sender may
send Streams, in the same direction as the Request, and that one Request may
have multiple Streams. Specify this state machine exactly:

```text
- The first frame for a Stream ID MUST set start.
- start | end is a valid single-frame Stream.
- No flags is ordinary data and is valid only after start.
- end or cancelled terminates the Stream.
- cancelled MUST NOT be combined with start or end.
- Duplicate start and frames after termination are violations.
- A Stream ID MUST NOT be reused within its parent Request.
```

Distinguish the Cancel command sent by the Request receiver from the optional
Stream `cancelled` terminal confirmation sent by the Request sender.

Include these target effects as a table:

```markdown
| Cancel target | Effect |
| --- | --- |
| Stream | Ends only that Stream; its Request and sibling Streams remain active. The sender may confirm with one Stream `cancelled` frame. |
| Request | Ends the Request and all its Streams without a Reply; retires its Request ID. |
| Session | Ends all active operations, retires their Request IDs, and leaves the session usable. |
```

State that a Request ID terminated by request or session cancellation **MUST
NOT** be reused during that session, while stream cancellation alone does not
retire the parent ID. After session Cancel, a never-used or otherwise
non-retired ID may be used for a new Request. Apart from the one permitted
Stream `cancelled` confirmation, later frames for terminated operations are
protocol violations.

- [ ] **Step 5: Document Close, liveness, errors, and policy boundaries**

Add sections named `Close`, `Ping and Pong`, `Errors`, and `Application policy`.
They must distinguish:

```text
- Close is terminal and every later frame type is invalid, including repeated Close, Ping, Pong, and Cancel.
- TCP and Unix-domain SOCK_STREAM close the underlying socket stream after sending or receiving Close.
- Ping and Pong perform no application work.
- Pong mirrors Ping's optional ID and repeats it when present.
- Error Reply payloads represent application errors.
- Malformed frames, invalid IDs/flags, and lifecycle violations are protocol violations.
- A decoder stops parsing after an invalid header that prevents determining frame length and notifies the implementer.
- Logging and additional cleanup remain implementation choices where behavior is not otherwise mandated.
```

List payload encoding, authentication, authorization, scheduling, backpressure,
timeouts, handshakes, version negotiation, initial requests, and disconnect
policy as explicitly outside the core protocol.

- [ ] **Step 6: Verify overview coverage and language**

Run:

```bash
for heading in 'Peers' 'Sessions' 'Request identifiers' 'Request' 'Reply' 'Streams' 'Cancellation' 'Close' 'Ping and Pong' 'Errors' 'Application policy'; do
  rg -q "^## ${heading}$" docs/overview.md || exit 1
done
rg -n '\b(plugin|platform|client)\b' docs/overview.md && exit 1 || true
rg -q 'independent.*16-bit' docs/overview.md
rg -q 'fire-and-forget' docs/overview.md
rg -q 'without a Reply' docs/overview.md
```

Expected: exit 0 with no terminology matches.

- [ ] **Step 7: Commit the core overview**

```bash
git add docs/overview.md
git commit -m "docs: define core RPC semantics"
```

### Task 3: TCP and Unix `SOCK_STREAM` Frame Specification

**Files:**
- Create: `docs/transports/tcp.md`
- Reference: `docs/overview.md`
- Reference: `docs/superpowers/specs/2026-08-15-protocol-documentation-design.md`

**Interfaces:**
- Consumes: lifecycle definitions from `docs/overview.md`.
- Produces: an exact byte-level binding for TCP and Unix-domain `SOCK_STREAM` sockets plus canonical cross-language test vectors.

- [ ] **Step 1: Define binding scope, byte order, and common header**

Begin `docs/transports/tcp.md` with a link to `../overview.md`. State that one
connection carries one session and that TCP and Unix-domain `SOCK_STREAM`
sockets use the same ordered framing; other Unix socket types are outside the
binding. Define unsigned big-endian `u16` fields and the 65,535-byte maximum
per-frame payload.

Add this message registry:

```markdown
| High nibble | Type |
| --- | --- |
| `0x1` | Request |
| `0x2` | Reply |
| `0x3` | Stream |
| `0x4` | Cancel |
| `0x5` | Close |
| `0x6` | Ping |
| `0x7` | Pong |
```

State that `0x0` and `0x8`–`0xF` are undefined/reserved and that the low nibble
contains type-specific bit flags that may be combined only where documented.
An undefined type, or invalid or ambiguous flags that prevent determining frame
length, require the decoder to stop parsing the session and notify the
implementer; no later frame can be decoded from that byte stream. Logging and
additional cleanup remain implementation choices.

- [ ] **Step 2: Specify Request and Reply frames**

Document both layouts as:

```text
[header:u8][request_id:u16][payload_length:u16][payload:bytes]
```

Define Request bit 0 as `no_reply_or_streams` and Reply bit 0 as `error`. State
that reserved bits are unset by conforming senders. Cross-link the lifecycle
rules in `../overview.md` rather than redefining them inconsistently.

Add a direction matrix: the Request sender sends Request and Stream in one
direction; the Request receiver sends Reply and Request- or Stream-targeting
Cancel in the other. Note that a Stream `cancelled` confirmation travels with
the parent Request and that direction disambiguates simultaneous equal numeric
Request IDs.

- [ ] **Step 3: Specify Stream frames**

Document the layout:

```text
[header:u8][request_id:u16][stream_id:u16][payload_length:u16][payload:bytes]
```

Use `request_id`, not `parent_id`. Define bit 0 `start`, bit 1 `end`, and bit 2
`cancelled`; bit 3 is reserved. Specify that the first frame must set `start`,
no flags is ordinary data only after `start`, `start | end` is a valid one-frame
Stream, and `end` or `cancelled` terminates. Forbid `cancelled` combined with
`start` or `end`, duplicate `start`, frames after termination, and Stream-ID
reuse within the parent Request. State that a zero-length payload is valid for
lifecycle-only frames.

- [ ] **Step 4: Specify all Cancel variants**

Define exactly one target bit on each Cancel frame:

```text
bit 0 request: [header:u8][request_id:u16]
bit 1 stream:  [header:u8][request_id:u16][stream_id:u16]
bit 2 session: [header:u8]
```

State that zero or multiple target bits are non-self-delimiting protocol
violations that stop parsing. The Request receiver alone sends Request- or
Stream-targeting Cancel opposite the Request direction; either peer may send
session Cancel. Distinguish the Cancel command from the Stream `cancelled`
terminal confirmation. State that request Cancel retires the Request ID, while
session Cancel retires all active Request IDs but leaves the connection usable
with IDs that have not been retired. Refer to the overview for the complete
effects and absence of cancellation replies.

- [ ] **Step 5: Specify Close, Ping, and Pong**

Document Close as:

```text
[header:u8][close_code:u8][payload_length:u16][payload:bytes]
```

Define Close bit 0 as `error` and codes 0 normal, 1 cancelled, 2 protocol error,
3 internal error, 4 permission denied, and 5 timeout. Reserve codes 6–127 for
future Ezenki RPC definitions and forbid sending them; define codes 128–255 as
application-defined. Require code 0 without `error` and codes 2–5 with `error`;
allow either error state for code 1 and application-defined codes. State that
the optional payload is opaque. Sending or receiving Close stops every further
protocol frame and closes the underlying socket stream; explicitly list all
seven frame types, including repeated Close, as invalid afterward.

Document Ping and Pong bit 0 as `has_id` with these layouts:

```text
without ID: [header:u8]
with ID:    [header:u8][ping_id:u16]
```

State that Pong copies the Ping's `has_id` state and ID.

- [ ] **Step 6: Add canonical hexadecimal vectors**

Add a `Canonical examples` section. For every example, show a field breakdown
and the complete bytes. Use these vectors:

```text
Request ID 42, payload 01 02:
10 00 2A 00 02 01 02

Successful Reply 42, payload FF:
20 00 2A 00 01 FF

Error Reply 42, empty payload:
21 00 2A 00 00

Fire-and-forget Request 7, empty payload:
11 00 07 00 00

One-frame Stream for Request 42, Stream 3, payload AA BB:
33 00 2A 00 03 00 02 AA BB

Multi-frame Stream start/data/end for Request 42, Stream 3:
31 00 2A 00 03 00 01 AA
30 00 2A 00 03 00 01 BB
32 00 2A 00 03 00 01 CC
terminal successful Reply:
20 00 2A 00 01 FF

Cancel Request 42:
41 00 2A

Cancel Stream 3 under Request 42:
42 00 2A 00 03

Cancel Session:
44

Normal Close, code 0, empty payload:
50 00 00 00

Error Close, protocol-error code 2, empty payload:
51 02 00 00

Ping/Pong without ID:
60
70

Ping/Pong with ID 42:
61 00 2A
71 00 2A
```

Explain that the high nibble is the type and the low nibble is the flags, so
the vectors double as header-value examples.

- [ ] **Step 7: Add implementer conformance checklist**

End with a checklist covering:

```text
- Decode headers by nibble; stop parsing on non-self-delimiting invalid headers and notify the implementer.
- Decode every u16 as unsigned big-endian.
- Read exactly the fixed fields implied by type and flags.
- Read exactly payload_length payload bytes.
- Maintain independent request-ID state per direction and enforce the frame-direction matrix.
- Reject ID reuse while active or retired; allow reuse after normal Reply.
- Enforce every Stream first-frame, flag, terminal, and no-reuse rule.
- Enforce Reply and request Cancel as terminal.
- Prevent Streams on fire-and-forget Requests.
- Retire active IDs but preserve the connection after session Cancel.
- Validate Close code allocation and error-flag consistency.
- Stop all frame transmission and close the socket after Close.
- Surface malformed frames, invalid flags, invalid IDs, and lifecycle violations.
- Leave logging and additional cleanup policy to the embedding application where not mandated.
```

- [ ] **Step 8: Validate framing content and vectors**

Run:

```bash
for type in Request Reply Stream Cancel Close Ping Pong; do
  rg -q "^## ${type}" docs/transports/tcp.md || exit 1
done
rg -q 'big-endian' docs/transports/tcp.md
rg -q '65,535' docs/transports/tcp.md
rg -q '33 00 2A 00 03 00 02 AA BB' docs/transports/tcp.md
rg -q '61 00 2A' docs/transports/tcp.md
rg -q 'SOCK_STREAM' docs/transports/tcp.md
rg -q '6–127' docs/transports/tcp.md
rg -q 'terminal successful Reply' docs/transports/tcp.md
rg -n '\b(parent_id|Message frame|plugin|platform|client)\b' docs/transports/tcp.md && exit 1 || true
```

Expected: exit 0 with no obsolete-terminology matches.

- [ ] **Step 9: Commit the transport specification**

```bash
git add docs/transports/tcp.md
git commit -m "docs: specify TCP and Unix socket framing"
```

### Task 4: Cross-Document Verification

**Files:**
- Modify if needed: `README.md`
- Modify if needed: `docs/overview.md`
- Modify if needed: `docs/transports/tcp.md`

**Interfaces:**
- Consumes: all three public documentation files.
- Produces: a coherent documentation set with valid links, consistent terminology, complete requirements, and mechanically checked vectors.

- [ ] **Step 1: Check links and required files**

Run:

```bash
test -f README.md
test -f docs/overview.md
test -f docs/transports/tcp.md
test -f "$(dirname docs/overview.md)/transports/tcp.md"
test -f "$(dirname docs/transports/tcp.md)/../overview.md"
```

Expected: exit 0.

- [ ] **Step 2: Check prose formatting and stale terminology**

Run:

```bash
git diff --check
rg -n '\b(plugin|platform|client|parent_id)\b' README.md docs/overview.md docs/transports/tcp.md && exit 1 || true
rg -n 'TBD|TODO|FIXME' README.md docs/overview.md docs/transports/tcp.md && exit 1 || true
for file in README.md docs/overview.md docs/transports/tcp.md; do
  rg -q 'SOCK_STREAM' "$file" || exit 1
done
```

Expected: exit 0 and no matches.

- [ ] **Step 3: Manually trace lifecycle consistency**

Read the Request, Reply, Stream, and Cancellation sections together and verify
this trace is legal in both documents:

```text
Request 42 -> Stream 3 start -> Stream 3 end -> Reply 42 -> reuse Request 42
Session Cancel -> new Request on a never-used/non-retired ID
```

Verify these traces are explicitly violations:

```text
Request 42 -> Reply 42 -> Stream 3 start
Fire-and-forget Request 7 -> Reply 7
Request 42 -> Cancel Request 42 -> reuse Request 42
Close -> Request, Reply, Stream, Cancel, Close, Ping, or Pong
```

Also trace simultaneous Request ID 42 in both directions against the direction
matrix and confirm that every Stream and Request- or Stream-targeting Cancel is
associated unambiguously. Confirm that session Cancel retires IDs for all
operations active at that moment without retiring an unused ID.

If any result is unclear, edit the owning document to state the rule directly
and rerun Step 2.

- [ ] **Step 4: Verify every vector against its declared fields**

For each canonical vector, count fixed bytes, decode every `u16` in big-endian
order, and confirm the remaining byte count equals `payload_length`. Confirm the
header nibble and flags match the example label. Correct any mismatch and rerun
Task 3 Step 8. Treat the terminal successful Reply appended to the multi-frame
Stream example as its own byte vector.

- [ ] **Step 5: Review the final diff**

Run:

```bash
git log --oneline --decorate -5
git diff 970d51b..HEAD -- README.md docs/overview.md docs/transports/tcp.md
git status --short
```

Expected: the documentation commits after the design commit plus any final
review correction; only pre-existing ignored workflow artifacts may remain
outside the documentation work.

- [ ] **Step 6: Commit verification corrections if needed**

If verification required edits:

```bash
git add README.md docs/overview.md docs/transports/tcp.md
git commit -m "docs: align protocol specifications"
```

If no edits were required, do not create an empty commit.
