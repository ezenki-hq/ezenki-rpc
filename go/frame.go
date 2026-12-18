package ezenki

// Frame is a logical Ezenki RPC message. Implementations cannot add frame
// types outside this package.
type Frame interface{ isFrame() }

// Request asks the remote peer to perform an operation.
type Request struct {
	RequestID        uint16
	NoReplyOrStreams bool
	Payload          []byte
}

func (*Request) isFrame() {}

// Reply is the terminal result of a Request.
type Reply struct {
	RequestID uint16
	Error     bool
	Payload   []byte
}

func (*Reply) isFrame() {}

// Stream carries an incremental payload associated with a Request.
type Stream struct {
	RequestID, StreamID uint16
	Start, End          bool
	Payload             []byte
}

func (*Stream) isFrame() {}

// CancelTarget identifies the operation a cancellation affects.
type CancelTarget interface{ isCancelTarget() }

// RequestTarget identifies one Request.
type RequestTarget struct{ RequestID uint16 }

func (*RequestTarget) isCancelTarget() {}

// StreamTarget identifies one Stream.
type StreamTarget struct{ RequestID, StreamID uint16 }

func (*StreamTarget) isCancelTarget() {}

// SessionTarget identifies a session cancellation operation.
type SessionTarget struct{ CancelID uint16 }

func (*SessionTarget) isCancelTarget() {}

// Cancel requests cancellation of the target.
type Cancel struct{ Target CancelTarget }

func (*Cancel) isFrame() {}

// CancelAcknowledged confirms processing of a Cancel.
type CancelAcknowledged struct{ Target CancelTarget }

func (*CancelAcknowledged) isFrame() {}

// Close terminates the session.
type Close struct {
	Code    uint8
	Error   bool
	Payload []byte
}

func (*Close) isFrame() {}

// Ping requests a liveness response.
type Ping struct {
	HasID bool
	ID    uint16
}

func (*Ping) isFrame() {}

// Pong mirrors a Ping.
type Pong struct {
	HasID bool
	ID    uint16
}

func (*Pong) isFrame() {}
