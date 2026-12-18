// Package ezenki implements the transport independent core of the Ezenki RPC
// protocol. Applications provide a Transport that moves logical frames.
//
// A Session has one reader and one ordered writer. Incoming Request handlers
// run concurrently and may start additional Requests. Applications decide
// which Streams to read and when all expected Streams have completed so that
// they can send a terminal Reply. Payloads are opaque. The package copies
// payloads when crossing ownership boundaries.
//
// Contexts on dispatch methods cancel admission before the frame is committed
// to the outbound sequence. Contexts on waits stop only that wait. For example,
// a timed out Reply wait leaves its Request active until Reply, protocol
// cancellation, or session termination. Successful dispatch returns when the
// frame is admitted to the ordered sequence. Later transport errors terminate
// the Session and notify all pending operations.
//
// Transport configuration belongs to the Transport implementation.
package ezenki
