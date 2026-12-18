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
	target      CancelTarget
	generation  uint64
	retryQueued bool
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
	if err := ctx.Err(); err != nil {
		s.mu.Unlock()
		return err
	}
	if s.terminated {
		s.mu.Unlock()
		return s.err
	}
	if r.noReply {
		s.mu.Unlock()
		return fmt.Errorf("%w: cancellation target is not active", ErrAPI)
	}
	key, _ := keyForTarget(target)
	if key.kind == 1 && r.cancelIssued {
		s.mu.Unlock()
		return nil
	}
	if key.kind == 2 && r.cancelledStreams[key.stream] {
		s.mu.Unlock()
		return nil
	}
	if s.incoming[r.id] != r {
		s.mu.Unlock()
		return fmt.Errorf("%w: cancellation target is not active", ErrAPI)
	}
	if existing := s.pendingCancels[key]; existing != nil {
		s.mu.Unlock()
		return nil
	}
	if key.kind == 2 {
		s.awaitingStreamCancelAck[key] = true
		state, ok := r.recvStreams[key.stream]
		if !ok {
			s.mu.Unlock()
			return fmt.Errorf("%w: unknown Stream", ErrAPI)
		}
		if state == streamEnded { /* a crossed end remains cancellable */
		}
		r.recvStreams[key.stream] = streamCancelled
		r.cancelledStreams[key.stream] = true
		kept := r.streamQueue[:0]
		for _, chunk := range r.streamQueue {
			if chunk.StreamID != key.stream {
				kept = append(kept, chunk)
			}
		}
		r.streamQueue = kept
	} else {
		r.cancelIssued = true
		s.awaitingRequestCancelAck[r.id] = true
		s.retiredIncoming[r.id] = true
		delete(s.incoming, r.id)
		s.cancelledIncoming[r.id] = true
		r.finish(ErrCancelled)
	}
	pc := &pendingCancel{target: target, generation: uint64(time.Now().UnixNano())}
	s.pendingCancels[key] = pc
	s.enqueueLocked(outbound{frame: &Cancel{Target: target}})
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
			if !pc.retryQueued {
				pc.retryQueued = true
				s.enqueueLocked(outbound{frame: &Cancel{Target: pc.target}, retryKey: key, retry: pc})
			}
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
	if sessionTarget, isSession := frame.Target.(*SessionTarget); isSession {
		expected := uint16(0)
		if s.haveRemoteSessionCancel {
			expected = s.lastRemoteSessionCancel + 1
		}
		if s.haveRemoteSessionCancel && sessionTarget.CancelID == s.lastRemoteSessionCancel {
			s.enqueueLocked(outbound{frame: &CancelAcknowledged{Target: frame.Target}})
			s.mu.Unlock()
			return
		}
		if sessionTarget.CancelID != expected {
			s.mu.Unlock()
			s.terminate(&ProtocolError{Reason: "unexpected session cancellation ID"})
			return
		}
		s.haveRemoteSessionCancel = true
		s.lastRemoteSessionCancel = sessionTarget.CancelID
		// The newly received session command supersedes operation-frame
		// discard allowances, while scoped cancellation acknowledgments remain due.
		clear(s.awaitingRequestCancelAck)
		clear(s.awaitingStreamCancelAck)
		for id, r := range s.outgoing {
			copyStreams := make(map[uint16]streamState, len(r.sendStreams))
			for streamID, state := range r.sendStreams {
				copyStreams[streamID] = state
			}
			s.cancelledOutgoingStreams[id] = copyStreams
			delete(s.outgoing, id)
			s.retired[id] = true
			r.finish(nil, ErrCancelled)
		}
		for id, r := range s.incoming {
			delete(s.incoming, id)
			s.cancelledIncoming[id] = true
			s.retiredIncoming[id] = true
			r.finish(ErrCancelled)
		}
		s.enqueueLocked(outbound{frame: &CancelAcknowledged{Target: frame.Target}})
		s.mu.Unlock()
		return
	}
	if s.remoteCancels[key] {
		s.enqueueLocked(outbound{frame: &CancelAcknowledged{Target: frame.Target}})
		s.mu.Unlock()
		return
	}
	switch target := frame.Target.(type) {
	case *RequestTarget:
		r := s.outgoing[target.RequestID]
		if r == nil {
			if s.retired[target.RequestID] {
				s.remoteCancels[key] = true
				s.enqueueLocked(outbound{frame: &CancelAcknowledged{Target: frame.Target}})
				s.mu.Unlock()
				return
			}
			s.mu.Unlock()
			s.terminate(&ProtocolError{Reason: "Cancel for unknown Request"})
			return
		}
		copyStreams := make(map[uint16]streamState, len(r.sendStreams))
		for streamID, state := range r.sendStreams {
			copyStreams[streamID] = state
		}
		s.cancelledOutgoingStreams[target.RequestID] = copyStreams
		delete(s.outgoing, target.RequestID)
		s.retired[target.RequestID] = true
		r.finish(nil, ErrCancelled)
	case *StreamTarget:
		r := s.outgoing[target.RequestID]
		if r == nil {
			if streams, exists := s.cancelledOutgoingStreams[target.RequestID]; exists {
				if _, known := streams[target.StreamID]; known {
					s.remoteCancels[key] = true
					s.enqueueLocked(outbound{frame: &CancelAcknowledged{Target: frame.Target}})
					s.mu.Unlock()
					return
				}
			}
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
	s.enqueueLocked(outbound{frame: &CancelAcknowledged{Target: frame.Target}})
	s.mu.Unlock()
}
func (s *Session) receiveCancelAck(frame *CancelAcknowledged) {
	key, ok := keyForTarget(frame.Target)
	if !ok {
		s.terminate(&ProtocolError{Reason: "invalid Cancel Acknowledged target"})
		return
	}
	s.mu.Lock()
	if sessionTarget, isSession := frame.Target.(*SessionTarget); isSession && s.localSessionCancel == nil && s.haveLocalSessionID && sessionTarget.CancelID == s.lastLocalSessionID {
		s.mu.Unlock()
		return
	}
	pc := s.pendingCancels[key]
	if pc == nil {
		if s.completedCancels[key] {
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
	s.completedCancels[key] = true
	if key.kind == 1 {
		delete(s.awaitingRequestCancelAck, key.request)
	}
	if key.kind == 2 {
		delete(s.awaitingStreamCancelAck, key)
	}
	if sessionTarget, isSession := frame.Target.(*SessionTarget); isSession {
		s.localSessionCancel = nil
		// A session acknowledgment closes every in-flight data boundary, even
		// when narrower cancellation commands still await their own acknowledgments.
		clear(s.awaitingRequestCancelAck)
		clear(s.awaitingStreamCancelAck)
		s.lastLocalSessionID = sessionTarget.CancelID
		s.haveLocalSessionID = true
		if s.localSessionDone != nil {
			close(s.localSessionDone)
			s.localSessionDone = nil
		}
	}
	s.mu.Unlock()
}

// Cancel synchronizes a session-wide cancellation. Timing out the wait does not
// undo the committed barrier or its retransmission.
func (s *Session) Cancel(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	if s.terminated {
		s.mu.Unlock()
		return s.Err()
	}
	if !s.started || s.closing {
		s.mu.Unlock()
		return fmt.Errorf("%w: session is not accepting cancellation", ErrAPI)
	}
	if s.localSessionCancel == nil {
		id := s.nextSessionCancelID
		s.nextSessionCancelID++
		target := &SessionTarget{CancelID: id}
		key := sessionCancelKey(id)
		pc := &pendingCancel{target: target, generation: uint64(time.Now().UnixNano())}
		s.localSessionCancel = pc
		s.pendingCancels[key] = pc
		s.localSessionDone = make(chan struct{})
		for rid, r := range s.outgoing {
			copyStreams := make(map[uint16]streamState, len(r.sendStreams))
			for streamID, state := range r.sendStreams {
				copyStreams[streamID] = state
			}
			s.cancelledOutgoingStreams[rid] = copyStreams
			delete(s.outgoing, rid)
			s.retired[rid] = true
			r.finish(nil, ErrCancelled)
		}
		for rid, r := range s.incoming {
			delete(s.incoming, rid)
			s.cancelledIncoming[rid] = true
			s.retiredIncoming[rid] = true
			r.finish(ErrCancelled)
		}
		s.enqueueLocked(outbound{frame: &Cancel{Target: target}})
		go s.retryCancel(key, pc)
	}
	done := s.localSessionDone
	s.mu.Unlock()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-done:
		return nil
	case <-s.done:
		return s.Err()
	}
}
