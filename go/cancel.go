package ezenki

import (
	"context"
	"fmt"
	"reflect"
	"time"
)

type cancelKey struct {
	kind                     uint8
	request, stream, session uint16
}
type pendingCancel struct {
	target     CancelTarget
	generation uint64
}

func requestCancelKey(id uint16) cancelKey     { return cancelKey{kind: 1, request: id} }
func streamCancelKey(id, sid uint16) cancelKey { return cancelKey{kind: 2, request: id, stream: sid} }
func sessionCancelKey(id uint16) cancelKey     { return cancelKey{kind: 3, session: id} }
func keyForTarget(t CancelTarget) (cancelKey, bool) {
	switch v := t.(type) {
	case *RequestTarget:
		if v != nil {
			return requestCancelKey(v.RequestID), true
		}
	case *StreamTarget:
		if v != nil {
			return streamCancelKey(v.RequestID, v.StreamID), true
		}
	case *SessionTarget:
		if v != nil {
			return sessionCancelKey(v.CancelID), true
		}
	}
	return cancelKey{}, false
}
func (s *Session) hasPendingStreamCancelLocked(id uint16) bool {
	for k := range s.pendingCancels {
		if k.kind == 2 && k.request == id {
			return true
		}
	}
	return false
}

// Cancel terminates this incoming Request and waits only for cancellation dispatch.
func (r *IncomingRequest) Cancel(ctx context.Context) error {
	return r.cancelTarget(ctx, &RequestTarget{RequestID: r.id})
}

// CancelStream terminates one Stream without cancelling its Request.
func (r *IncomingRequest) CancelStream(ctx context.Context, id uint16) error {
	return r.cancelTarget(ctx, &StreamTarget{RequestID: r.id, StreamID: id})
}
func (r *IncomingRequest) cancelTarget(ctx context.Context, target CancelTarget) error {
	s := r.session
	s.mu.Lock()
	if s.terminated {
		s.mu.Unlock()
		return s.err
	}
	if r.noReply || s.incoming[r.id] != r {
		s.mu.Unlock()
		return fmt.Errorf("%w: cancellation target is not active", ErrAPI)
	}
	key, _ := keyForTarget(target)
	if existing := s.pendingCancels[key]; existing != nil {
		s.mu.Unlock()
		return nil
	}
	if key.kind == 2 {
		state, ok := r.recvStreams[key.stream]
		if !ok {
			s.mu.Unlock()
			return fmt.Errorf("%w: unknown Stream", ErrAPI)
		}
		if state == streamEnded { /* a crossed end remains cancellable */
		}
		r.recvStreams[key.stream] = streamCancelled
	} else {
		delete(s.incoming, r.id)
		s.cancelledIncoming[r.id] = true
		r.finish(ErrCancelled)
	}
	pc := &pendingCancel{target: target, generation: uint64(time.Now().UnixNano())}
	s.pendingCancels[key] = pc
	s.out <- outbound{frame: &Cancel{Target: target}}
	s.mu.Unlock()
	go s.retryCancel(key, pc)
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
		return nil
	}
}
func (s *Session) retryCancel(key cancelKey, pc *pendingCancel) {
	ticker := time.NewTicker(s.config.CancelRetryInterval)
	defer ticker.Stop()
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-ticker.C:
			s.mu.Lock()
			if s.pendingCancels[key] != pc || s.terminated {
				s.mu.Unlock()
				return
			}
			s.out <- outbound{frame: &Cancel{Target: pc.target}}
			s.mu.Unlock()
		}
	}
}
func (s *Session) receiveCancel(frame *Cancel) {
	key, ok := keyForTarget(frame.Target)
	if !ok {
		s.terminate(&ProtocolError{Reason: "invalid Cancel target"})
		return
	}
	s.mu.Lock()
	if s.remoteCancels[key] {
		s.out <- outbound{frame: &CancelAcknowledged{Target: frame.Target}}
		s.mu.Unlock()
		return
	}
	switch target := frame.Target.(type) {
	case *RequestTarget:
		r := s.outgoing[target.RequestID]
		if r == nil {
			s.mu.Unlock()
			s.terminate(&ProtocolError{Reason: "Cancel for unknown Request"})
			return
		}
		delete(s.outgoing, target.RequestID)
		s.retired[target.RequestID] = true
		r.finish(nil, ErrCancelled)
	case *StreamTarget:
		r := s.outgoing[target.RequestID]
		if r == nil {
			s.mu.Unlock()
			s.terminate(&ProtocolError{Reason: "Cancel for unknown Request"})
			return
		}
		if r.sendStreams == nil {
			r.sendStreams = make(map[uint16]streamState)
		}
		state, exists := r.sendStreams[target.StreamID]
		if !exists {
			s.mu.Unlock()
			s.terminate(&ProtocolError{Reason: "Cancel for unknown Stream"})
			return
		}
		if state == streamOpen {
			r.sendStreams[target.StreamID] = streamCancelled
		}
	}
	s.remoteCancels[key] = true
	s.out <- outbound{frame: &CancelAcknowledged{Target: frame.Target}}
	s.mu.Unlock()
}
func (s *Session) receiveCancelAck(frame *CancelAcknowledged) {
	key, ok := keyForTarget(frame.Target)
	if !ok {
		s.terminate(&ProtocolError{Reason: "invalid Cancel Acknowledged target"})
		return
	}
	s.mu.Lock()
	pc := s.pendingCancels[key]
	if pc == nil {
		if s.remoteCancels[key] {
			s.mu.Unlock()
			return
		}
		s.mu.Unlock()
		s.terminate(&ProtocolError{Reason: "unsolicited Cancel Acknowledged"})
		return
	}
	if !reflect.DeepEqual(pc.target, frame.Target) {
		s.mu.Unlock()
		s.terminate(&ProtocolError{Reason: "Cancel Acknowledged target mismatch"})
		return
	}
	delete(s.pendingCancels, key)
	s.mu.Unlock()
}
