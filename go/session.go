package ezenki

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// SessionConfig controls protocol behavior independently of transport setup.
type SessionConfig struct {
	CancelRetryInterval time.Duration
	HandleRequest       func(*IncomingRequest)
}
type outbound struct {
	frame    Frame
	after    func()
	retryKey cancelKey
	retry    *pendingCancel
}

// Session owns protocol state and serializes outbound logical frames.
type Session struct {
	transport                    Transport
	config                       SessionConfig
	mu                           sync.Mutex
	started, closing, terminated bool
	err                          error
	ctx                          context.Context
	cancel                       context.CancelFunc
	done                         chan struct{}
	outWake                      chan struct{}
	outQueue                     []outbound
	closeOnce                    sync.Once
	closeDone                    chan struct{}
	closeErr                     error
	nextID                       uint16
	outgoing                     map[uint16]*OutgoingRequest
	incoming                     map[uint16]*IncomingRequest
	retired                      map[uint16]bool
	retiredIncoming              map[uint16]bool
	pendingCancels               map[cancelKey]*pendingCancel
	remoteCancels                map[cancelKey]bool
	cancelledIncoming            map[uint16]bool
	cancelledOutgoingStreams     map[uint16]map[uint16]streamState
	awaitingRequestCancelAck     map[uint16]bool
	awaitingStreamCancelAck      map[cancelKey]bool
	completedCancels             map[cancelKey]bool
	nextSessionCancelID          uint16
	lastRemoteSessionCancel      uint16
	haveRemoteSessionCancel      bool
	localSessionCancel           *pendingCancel
	localSessionDone             chan struct{}
	lastLocalSessionID           uint16
	haveLocalSessionID           bool
	pings                        map[pingKey]chan struct{}
}

// NewSession constructs a session around an application supplied transport.
func NewSession(transport Transport, config SessionConfig) (*Session, error) {
	if transport == nil {
		return nil, fmt.Errorf("%w: nil transport", ErrAPI)
	}
	if config.CancelRetryInterval == 0 {
		config.CancelRetryInterval = time.Second
	}
	if config.CancelRetryInterval < 0 {
		return nil, fmt.Errorf("%w: negative cancellation interval", ErrAPI)
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Session{transport: transport, config: config, ctx: ctx, cancel: cancel, done: make(chan struct{}), outWake: make(chan struct{}, 1), closeDone: make(chan struct{}), outgoing: make(map[uint16]*OutgoingRequest), incoming: make(map[uint16]*IncomingRequest), retired: make(map[uint16]bool), retiredIncoming: make(map[uint16]bool), pendingCancels: make(map[cancelKey]*pendingCancel), remoteCancels: make(map[cancelKey]bool), cancelledIncoming: make(map[uint16]bool), cancelledOutgoingStreams: make(map[uint16]map[uint16]streamState), pings: make(map[pingKey]chan struct{}), awaitingRequestCancelAck: make(map[uint16]bool), awaitingStreamCancelAck: make(map[cancelKey]bool), completedCancels: make(map[cancelKey]bool)}, nil
}

// Initiate prepares the transport and starts its reader and writer. Its
// context applies only to initiation.
func (s *Session) Initiate(ctx context.Context) error {
	s.mu.Lock()
	if s.started || s.terminated {
		s.mu.Unlock()
		return fmt.Errorf("%w: session already initiated or terminated", ErrAPI)
	}
	s.started = true
	s.mu.Unlock()
	if err := s.transport.Initiate(ctx); err != nil {
		e := &TransportError{Operation: "initiate", Cause: err}
		s.terminate(e)
		return e
	}
	s.mu.Lock()
	dead := s.terminated
	s.mu.Unlock()
	if dead {
		return s.Err()
	}
	go s.writer()
	go s.reader()
	return nil
}
func (s *Session) writer() {
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-s.outWake:
			s.mu.Lock()
			if len(s.outQueue) == 0 {
				s.mu.Unlock()
				continue
			}
			item := s.outQueue[0]
			s.outQueue[0] = outbound{}
			s.outQueue = s.outQueue[1:]
			if len(s.outQueue) > 0 {
				select {
				case s.outWake <- struct{}{}:
				default:
				}
			}
			s.mu.Unlock()
			if item.retry != nil {
				s.mu.Lock()
				valid := s.pendingCancels[item.retryKey] == item.retry
				item.retry.retryQueued = false
				s.mu.Unlock()
				if !valid {
					continue
				}
			}
			if item.frame == nil {
				continue
			}
			if err := s.transport.Send(s.ctx, item.frame); err != nil {
				s.mu.Lock()
				closed := s.terminated
				s.mu.Unlock()
				if !closed {
					s.terminate(&TransportError{Operation: "send", Cause: err})
				}
				return
			}
			if item.after != nil {
				item.after()
			}
			if closeFrame, ok := item.frame.(*Close); ok {
				s.terminate(&SessionClosedError{Close: cloneClose(closeFrame)})
				s.finishClose(nil)
				return
			}
		}
	}
}
func (s *Session) enqueueLocked(item outbound) {
	s.outQueue = append(s.outQueue, item)
	select {
	case s.outWake <- struct{}{}:
	default:
	}
}
func (s *Session) reader() {
	for {
		frame, err := s.transport.Receive(s.ctx)
		if err != nil {
			s.mu.Lock()
			closed := s.terminated
			closing := s.closing
			s.mu.Unlock()
			// Sending our own final Close also closes the transport. Its reader
			// can therefore observe EOF before the writer publishes the Close
			// result. The writer owns that terminal transition; only it can tell
			// whether the final frame completed or failed.
			if !closed && !closing {
				s.terminate(&TransportError{Operation: "receive", Cause: err})
			}
			return
		}
		if err := validateFrame(frame); err != nil {
			s.terminate(err)
			return
		}
		s.mu.Lock()
		closing := s.closing
		s.mu.Unlock()
		if closing {
			if _, remoteClose := frame.(*Close); remoteClose {
				s.terminate(&SessionClosedError{Close: cloneClose(frame.(*Close))})
				return
			}
			continue
		}
		switch f := frame.(type) {
		case *Close:
			s.terminate(&SessionClosedError{Close: cloneClose(f)})
			return
		case *Ping:
			s.mu.Lock()
			if !s.terminated && !s.closing {
				s.enqueueLocked(outbound{frame: &Pong{HasID: f.HasID, ID: f.ID}})
			}
			s.mu.Unlock()
		case *Request:
			s.receiveRequest(f)
		case *Reply:
			s.receiveReply(f)
		case *Pong:
			s.receivePong(f)
		case *Stream:
			s.receiveStream(f)
		case *Cancel:
			s.receiveCancel(f)
		case *CancelAcknowledged:
			s.receiveCancelAck(f)
		default:
			s.terminate(&ProtocolError{Reason: fmt.Sprintf("unexpected %T before request support", frame)})
			return
		}
	}
}
func validateFrame(f Frame) error {
	if f == nil {
		return &ProtocolError{Reason: "nil frame"}
	}
	switch v := f.(type) {
	case *Request:
		if v == nil {
			return &ProtocolError{Reason: "nil Request"}
		}
	case *Reply:
		if v == nil {
			return &ProtocolError{Reason: "nil Reply"}
		}
	case *Stream:
		if v == nil {
			return &ProtocolError{Reason: "nil Stream"}
		}
	case *Cancel:
		if v == nil || !validTarget(v.Target) {
			return &ProtocolError{Reason: "invalid Cancel target"}
		}
	case *CancelAcknowledged:
		if v == nil || !validTarget(v.Target) {
			return &ProtocolError{Reason: "invalid Cancel Acknowledged target"}
		}
	case *Close:
		if v == nil {
			return &ProtocolError{Reason: "nil Close"}
		}
	case *Ping:
		if v == nil {
			return &ProtocolError{Reason: "nil Ping"}
		}
	case *Pong:
		if v == nil {
			return &ProtocolError{Reason: "nil Pong"}
		}
	default:
		return &ProtocolError{Reason: fmt.Sprintf("unknown frame type %T", f)}
	}
	return nil
}
func validTarget(t CancelTarget) bool {
	switch v := t.(type) {
	case *RequestTarget:
		return v != nil
	case *StreamTarget:
		return v != nil
	case *SessionTarget:
		return v != nil
	default:
		return false
	}
}
func cloneClose(c *Close) *Close {
	if c == nil {
		return nil
	}
	r := *c
	r.Payload = append([]byte(nil), c.Payload...)
	return &r
}

// Close sends the terminal Close frame, then closes the transport. If its
// context expires while Send is blocked, the transport is aborted.
func (s *Session) Close(ctx context.Context, frame Close) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	if s.terminated {
		err := s.err
		s.mu.Unlock()
		return err
	}
	if !s.started {
		s.mu.Unlock()
		return fmt.Errorf("%w: session is not initiated", ErrAPI)
	}
	if s.closing {
		s.mu.Unlock()
		return fmt.Errorf("%w: Close already in progress", ErrAPI)
	}
	s.closing = true
	s.failOperationsLocked(&SessionClosedError{Close: cloneClose(&frame)})
	s.outQueue = nil
	s.enqueueLocked(outbound{frame: cloneClose(&frame)})
	s.mu.Unlock()
	select {
	case <-ctx.Done():
		s.terminate(ctx.Err())
		return ctx.Err()
	case <-s.closeDone:
		if closed, ok := s.closeErr.(*SessionClosedError); ok && closed.Close != nil && closed.Cause == nil {
			return nil
		}
		return s.closeErr
	}
}
func (s *Session) finishClose(err error) {
	s.closeOnce.Do(func() { s.closeErr = err; close(s.closeDone) })
}
func (s *Session) terminate(cause error) {
	s.mu.Lock()
	if s.terminated {
		s.mu.Unlock()
		return
	}
	s.terminated = true
	if cause == nil {
		cause = ErrSessionTerminated
	}
	if !errors.Is(cause, ErrSessionTerminated) {
		if _, ok := cause.(*ProtocolError); !ok {
			cause = &SessionClosedError{Cause: cause}
		}
	}
	s.err = cause
	s.failOperationsLocked(cause)
	s.outQueue = nil
	clear(s.pendingCancels)
	clear(s.remoteCancels)
	clear(s.completedCancels)
	clear(s.pings)
	clear(s.awaitingRequestCancelAck)
	clear(s.awaitingStreamCancelAck)
	clear(s.cancelledIncoming)
	clear(s.cancelledOutgoingStreams)
	clear(s.retired)
	clear(s.retiredIncoming)
	s.localSessionCancel = nil
	s.localSessionDone = nil
	close(s.done)
	s.cancel()
	s.mu.Unlock()
	_ = s.transport.Close()
	s.finishClose(cause)
}
func (s *Session) failOperationsLocked(err error) {
	for id, request := range s.outgoing {
		request.finish(nil, err)
		delete(s.outgoing, id)
	}
	for id, request := range s.incoming {
		request.finish(err)
		delete(s.incoming, id)
	}
}

// Done closes when the session becomes terminal.
func (s *Session) Done() <-chan struct{} { return s.done }

// Err returns the terminal session cause, or nil while active.
func (s *Session) Err() error { s.mu.Lock(); defer s.mu.Unlock(); return s.err }
