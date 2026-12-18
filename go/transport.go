package ezenki

import "context"

// Transport moves logical frames between two peers. Initiate may establish a
// new connection or adopt an existing one. It exchanges no protocol frame.
// Send and Receive make progress independently and preserve frame order in
// each direction. Send returns when its context is canceled, including before
// a frame starts transmission. Close is idempotent and unblocks active calls.
// A frame successfully sent remains preserved when Close follows.
type Transport interface {
	Initiate(context.Context) error
	Send(context.Context, Frame) error
	Receive(context.Context) (Frame, error)
	Close() error
}
