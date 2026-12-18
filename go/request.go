package ezenki

import (
	"context"
	"errors"
	"fmt"
)

var ErrRequestIDsExhausted = errors.New("ezenki: request ID space exhausted")
var ErrCancelled = errors.New("ezenki: operation cancelled")

// ApplicationError is the opaque payload of an error Reply.
type ApplicationError struct{ Payload []byte }

func (e *ApplicationError) Error() string { return "ezenki application error" }

// OutgoingRequest tracks one Request independently of any one waiter.
type OutgoingRequest struct {
	session     *Session
	id          uint16
	payload     []byte
	done        chan struct{}
	reply       *Reply
	err         error
	sendStreams map[uint16]streamState
}

func (r *OutgoingRequest) ID() uint16      { return r.id }
func (r *OutgoingRequest) Payload() []byte { return append([]byte(nil), r.payload...) }
func (r *OutgoingRequest) finish(reply *Reply, err error) {
	select {
	case <-r.done:
		return
	default:
		r.reply = reply
		if reply != nil {
			c := *reply
			c.Payload = append([]byte(nil), reply.Payload...)
			r.reply = &c
		}
		r.err = err
		close(r.done)
	}
}

// WaitReply waits for the terminal Reply. A context timeout ends only this wait.
func (r *OutgoingRequest) WaitReply(ctx context.Context) ([]byte, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-r.done:
	}
	if r.err != nil {
		return nil, r.err
	}
	if r.reply.Error {
		return nil, &ApplicationError{Payload: append([]byte(nil), r.reply.Payload...)}
	}
	return append([]byte(nil), r.reply.Payload...), nil
}

// IncomingRequest is a Request delivered to the configured handler.
type IncomingRequest struct {
	session          *Session
	id               uint16
	payload          []byte
	noReply          bool
	ctx              context.Context
	cancel           context.CancelFunc
	done             chan struct{}
	err              error
	streamQueue      []Stream
	streamWake       chan struct{}
	cancelIssued     bool
	cancelledStreams map[uint16]bool
	sendStreams      map[uint16]streamState
	recvStreams      map[uint16]streamState
}

func (r *IncomingRequest) ID() uint16               { return r.id }
func (r *IncomingRequest) Payload() []byte          { return append([]byte(nil), r.payload...) }
func (r *IncomingRequest) Context() context.Context { return r.ctx }
func (r *IncomingRequest) NoReplyOrStreams() bool   { return r.noReply }
func (r *IncomingRequest) finish(err error) {
	select {
	case <-r.done:
		return
	default:
		r.err = err
		r.streamQueue = nil
		close(r.done)
		r.cancel()
	}
}

// Reply sends a successful terminal Reply.
func (r *IncomingRequest) Reply(ctx context.Context, payload []byte) error {
	return r.reply(ctx, false, payload)
}

// ReplyError sends an application-error terminal Reply.
func (r *IncomingRequest) ReplyError(ctx context.Context, payload []byte) error {
	return r.reply(ctx, true, payload)
}
func (r *IncomingRequest) reply(ctx context.Context, isErr bool, payload []byte) error {
	s := r.session
	s.mu.Lock()
	defer s.mu.Unlock()
	if r.noReply {
		return fmt.Errorf("%w: fire-and-forget Request has no Reply", ErrAPI)
	}
	if s.terminated {
		return s.err
	}
	if s.incoming[r.id] != r {
		return fmt.Errorf("%w: Request is no longer active", ErrAPI)
	}
	if s.hasPendingStreamCancelLocked(r.id) {
		return fmt.Errorf("%w: Stream cancellation is awaiting acknowledgment", ErrAPI)
	}
	for id, state := range r.recvStreams {
		if state != streamEnded && !(state == streamCancelled && s.pendingCancels[streamCancelKey(r.id, id)] == nil) {
			return fmt.Errorf("%w: associated Stream is active", ErrAPI)
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	s.enqueueLocked(outbound{frame: &Reply{RequestID: r.id, Error: isErr, Payload: append([]byte(nil), payload...)}})
	delete(s.incoming, r.id)
	r.finish(nil)
	return nil
}

// StartRequest dispatches a Request and returns its handle without waiting for Reply.
func (s *Session) StartRequest(ctx context.Context, payload []byte) (*OutgoingRequest, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.started || s.terminated || s.closing {
		return nil, ErrSessionTerminated
	}
	if s.localSessionCancel != nil {
		return nil, ErrSessionCancelling
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	id, err := s.allocateIDLocked()
	if err != nil {
		return nil, err
	}
	for key := range s.remoteCancels {
		if key.request == id {
			delete(s.remoteCancels, key)
		}
	}
	r := &OutgoingRequest{session: s, id: id, payload: append([]byte(nil), payload...), done: make(chan struct{})}
	s.outgoing[id] = r
	s.enqueueLocked(outbound{frame: &Request{RequestID: id, Payload: append([]byte(nil), payload...)}})
	return r, nil
}
func (s *Session) allocateIDLocked() (uint16, error) {
	for i := 0; i < 1<<16; i++ {
		id := s.nextID
		s.nextID++
		if s.outgoing[id] == nil && !s.retired[id] {
			return id, nil
		}
	}
	return 0, ErrRequestIDsExhausted
}

// Call dispatches a Request and waits for its Reply.
func (s *Session) Call(ctx context.Context, payload []byte) ([]byte, error) {
	r, err := s.StartRequest(ctx, payload)
	if err != nil {
		return nil, err
	}
	return r.WaitReply(ctx)
}

// Notify dispatches a fire-and-forget Request.
func (s *Session) Notify(ctx context.Context, payload []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.started || s.terminated || s.closing {
		return ErrSessionTerminated
	}
	if s.localSessionCancel != nil {
		return ErrSessionCancelling
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	id, err := s.allocateIDLocked()
	if err != nil {
		return err
	}
	for key := range s.remoteCancels {
		if key.request == id {
			delete(s.remoteCancels, key)
		}
	}
	for key := range s.remoteCancels {
		if key.request == id {
			delete(s.remoteCancels, key)
		}
	}
	s.enqueueLocked(outbound{frame: &Request{RequestID: id, NoReplyOrStreams: true, Payload: append([]byte(nil), payload...)}})
	return nil
}
func (s *Session) receiveRequest(f *Request) {
	s.mu.Lock()
	if s.closing || s.terminated {
		s.mu.Unlock()
		return
	}
	if s.localSessionCancel != nil {
		if !f.NoReplyOrStreams {
			s.retiredIncoming[f.RequestID] = true
		}
		s.mu.Unlock()
		return
	}
	if s.retiredIncoming[f.RequestID] || s.incoming[f.RequestID] != nil {
		s.mu.Unlock()
		s.terminate(&ProtocolError{Reason: "Request ID already active"})
		return
	}
	rctx, cancel := s.ctx, func() {}
	if !f.NoReplyOrStreams {
		rctx, cancel = context.WithCancel(s.ctx)
	}
	for key := range s.completedCancels {
		if key.kind == 2 && key.request == f.RequestID {
			delete(s.completedCancels, key)
		}
	}
	r := &IncomingRequest{session: s, id: f.RequestID, payload: append([]byte(nil), f.Payload...), noReply: f.NoReplyOrStreams, ctx: rctx, cancel: cancel, done: make(chan struct{}), streamWake: make(chan struct{}, 1), recvStreams: make(map[uint16]streamState), cancelledStreams: make(map[uint16]bool)}
	if !f.NoReplyOrStreams {
		s.incoming[f.RequestID] = r
	}
	handler := s.config.HandleRequest
	s.mu.Unlock()
	if handler == nil {
		if !f.NoReplyOrStreams {
			go func() { _ = r.Cancel(context.Background()) }()
		}
		return
	}
	go handler(r)
}
func (s *Session) receiveReply(f *Reply) {
	s.mu.Lock()
	if s.localSessionCancel != nil {
		s.mu.Unlock()
		return
	}
	r := s.outgoing[f.RequestID]
	if r == nil {
		s.mu.Unlock()
		s.terminate(&ProtocolError{Reason: "Reply for unknown Request"})
		return
	}
	for _, state := range r.sendStreams {
		if state == streamOpen {
			s.mu.Unlock()
			s.terminate(&ProtocolError{Reason: "Reply received while an outgoing Stream is active"})
			return
		}
	}
	delete(s.outgoing, f.RequestID)
	r.finish(f, nil)
	s.mu.Unlock()
}
