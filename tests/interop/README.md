# Go/Rust stream interoperability tests

The repeatable runner builds the Go and Rust public-Session peer programs and
checks every language direction over TCP and Unix-domain stream sockets. It
uses only Python's standard library and the Go/Rust toolchains:

```sh
python3 tests/interop/run.py --go /usr/local/go/bin/go
```

If `go` is on `PATH`, `--go` may be omitted. `--cargo PATH` selects Cargo and
`--timeout SECONDS` bounds each case. Unix cases run where `AF_UNIX` is
available and are explicitly reported as skipped elsewhere. A missing Go or
Cargo executable, build error, failed assertion, timeout, or leaked peer makes
the runner exit nonzero with the pair, network, and scenario in its diagnostic.
The runner builds Rust's `interop_peer` example with the optional `tcp` feature
and queries Cargo's JSON build output for its executable.

The matrix covers Go-to-Go, Rust-to-Rust, Go-to-Rust, and Rust-to-Go for:

- Requests including simultaneous ID 0 use, reverse calls, error Replies,
  fire-and-forget notifications, empty payloads, and maximum-size Request,
  Reply, Stream, and Close payloads.
- Multipart and one-frame Streams, sibling Streams, request cancellation,
  stream cancellation, Ping/Pong with absent, zero, and maximum identifiers.
- Session cancellation and simultaneous session cancellations with test-pipe
  barriers around committed Cancel frames and acknowledgments.
- Graceful Close with metadata and abrupt connection termination, each
  initiated by both listener and connector.
- Oversized admitted Requests fail at the binding and terminate the Session
  without truncation or splitting.

Both peers establish their TCP or Unix stream connection before constructing
the transport. TCP chooses an ephemeral loopback port and prints `READY ADDRESS`;
Unix uses a temporary short socket path. The control pipe synchronizes test
barriers and is not part of the framed protocol byte stream.

## Peer scenario payloads

Payloads are test application data, not part of the Ezenki binding:

| Payload | Behavior |
| --- | --- |
| `echo:<bytes>` | Reply with the suffix. Untagged payloads echo exactly. |
| `error:<bytes>` | Send an error Reply with the suffix preserved. |
| `nested:<bytes>` | Make a reverse `echo:` call and return its result. |
| `upload:<label>` | Receive stream 0 (`AA`, empty, `BB`, `CC`) and stream 1 (`DD`); reply `AABBCCDD`. |
| `max-stream` | Receive one 65,535-byte stream frame and echo it in a Reply. |
| `cancel-request:<label>` | Receiver cancels the request. |
| `stream-cancel:<label>` | Cancel stream 0, retain sibling stream 1 and reply `kept`. |
| `hold` | Stay pending until cancellation or connection termination. |
| `notify:seen` | Record a fire-and-forget notification. |

Run an individual pairing or scenario while debugging:

```sh
python3 tests/interop/run.py --pair 'go->rust' --network unix --scenario operations
```

Verify that an intentionally wrong expected payload fails with useful runner
diagnostics using `python3 tests/interop/run.py --inject-mismatch`.
