# SDD ledger — plan: docs/superpowers/plans/2026-12-18-rust-core.md

Design and plan were approved before implementation. Work was completed in
Luna on branch `2026-12-18-rust-core`; no worktree was created. The existing
`codex-exec.sh` user change was preserved and excluded from implementation
commits. Repository protocol documentation was treated as authoritative; Go
was used as a behavior reference. jcodemunch was used for repository routing;
its indexed head was stale, so current source was inspected directly.

## Completed work

- Task 1: standalone `ezenki-rpc` 0.1.0 package, empty default feature set,
  Tokio dependency, logical frames, source-preserving errors, object-safe
  `Transport`, and controllable mock transports.
- Tasks 2–6: actor-owned protocol state with independent reader/writer tasks;
  session initiation and terminal handling; symmetric request/reply and
  notifications; generation-checked handles and ID allocation; stream
  lifecycle and cancellation-safe delivery; scoped/session cancellation,
  acknowledgments, retries and ordering boundaries; Ping/Pong; owner lifetime,
  Close and abort.
- Task 7: public API documentation, compiling rustdoc/example, package README,
  and root README status/link update. No concrete transport or codec was added.

The implementation uses fewer internal modules than the plan's suggested file
table: session state and public handles are organized in `session/mod.rs`, with
driver and delivery modules. The ownership boundaries and behavior match the
approved design. The integration suite covers paired sessions, nested and
simultaneous calls, opaque large payloads, notification handling, stream
validation, cancellation/retry/boundary behavior, session barriers, liveness,
initiation failures, blocked I/O, shutdown, and source-preserving terminal
errors. Private unit tests cover allocator exhaustion/wrap and session cancel
ID wrap.

Completion audit compared the runtime logic with the protocol overview, TCP
ordering rules, and Go test names. It found and fixed two directional ID
history mistakes: unrelated same-number IDs no longer erase cancellation
history across peer namespaces, and notifications now clear the correct
incoming/outgoing history at the reuse boundary. The audit also found that an
incoming Request Cancel allowance could incorrectly discard a Reply for an
opposite-direction Request with the same number; Reply admission now uses only
the opposite-direction Cancel allowance. Notifications overlapping active
incoming IDs are rejected, notification stream receive returns a local
`InvalidOperation`, request-handle generations stop at exhaustion instead of
wrapping, and the first terminal cause remains stable. Regression coverage was
added for each case.

## Verification

Compiler: `rustc 1.100.1`, `cargo 1.100.1`.

Final acceptance passed after the audit fixes:

- `cargo fmt -- --check`
- `cargo test --no-default-features` and `cargo test --all-features`: each
  passed 5 unit tests, 69 integration tests, and 1 rustdoc test.
- `cargo clippy --all-targets --all-features -- -D warnings`
- `RUSTDOCFLAGS='-D warnings' cargo doc --no-deps --all-features`
- `cargo run --example mock_peer` (printed `world`)
- `git diff --check`
- `cargo package --list` and `cargo package --allow-dirty`: Cargo built the
  extracted crate successfully. The package contains 21 files. `--allow-dirty`
  was needed solely because the pre-existing `codex-exec.sh` change is outside
  the crate. Cargo emitted only the expected missing-license metadata warning;
  no license was invented.

An earlier clippy run found `async_yields_async` in the ping reservation race
test. The test was corrected before the final lint run. The complete suite,
lint, docs, example, package file list, and extracted-crate verification all
pass against the final audited source.

Final audited implementation commit: `0e50583` (`fix(rust): preserve
directional RPC lifecycle histories`). Its parent implementation commit is
`ee19884` (`feat(rust): implement transport-neutral RPC session core`). Earlier
package setup commit: `85a3921`. Planning commits: `b6ddcaa` and `de230b3`.
