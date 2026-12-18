package ezenki

import (
	"context"
	"fmt"
)

type streamState uint8

const (
	streamOpen streamState = iota + 1
	streamEnded
	streamCancelled
)

// SendStream sends one incremental chunk on a Stream owned by this Request.
func (r *OutgoingRequest) SendStream(ctx context.Context, id uint16, start, end bool, payload []byte) error {
	s := r.session
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.terminated {
		return s.err
	}
	if s.outgoing[r.id] != r {
		return fmt.Errorf("%w: Request is not active", ErrAPI)
	}
	if r.sendStreams == nil {
		r.sendStreams = make(map[uint16]streamState)
	}
	state, exists := r.sendStreams[id]
	if !exists && !start {
		return fmt.Errorf("%w: first Stream chunk requires start", ErrAPI)
	}
	if exists && state != streamOpen {
		return fmt.Errorf("%w: Stream ID already terminated", ErrAPI)
	}
	if exists && start {
		return fmt.Errorf("%w: duplicate Stream start", ErrAPI)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if end {
		r.sendStreams[id] = streamEnded
	} else {
		r.sendStreams[id] = streamOpen
	}
	s.enqueueLocked(outbound{frame: &Stream{RequestID: r.id, StreamID: id, Start: start, End: end, Payload: append([]byte(nil), payload...)}})
	return nil
}

// ReceiveStream receives the next incremental chunk associated with this Request.
func (r *IncomingRequest) ReceiveStream(ctx context.Context) (Stream, error) {
	if r.noReply {
		return Stream{}, fmt.Errorf("%w: fire-and-forget Request has no Streams", ErrAPI)
	}
	for {
		r.session.mu.Lock()
		select {
		case <-r.done:
			err := r.err
			r.session.mu.Unlock()
			if err != nil {
				return Stream{}, err
			}
			return Stream{}, ErrSessionTerminated
		default:
		}
		if len(r.streamQueue) > 0 {
			chunk := r.streamQueue[0]
			r.streamQueue[0] = Stream{}
			r.streamQueue = r.streamQueue[1:]
			if len(r.streamQueue) > 0 {
				select {
				case r.streamWake <- struct{}{}:
				default:
				}
			}
			r.session.mu.Unlock()
			return cloneStream(chunk), nil
		}
		r.session.mu.Unlock()
		select {
		case <-ctx.Done():
			return Stream{}, ctx.Err()
		case <-r.done:
			r.session.mu.Lock()
			err := r.err
			r.session.mu.Unlock()
			if err != nil {
				return Stream{}, err
			}
			return Stream{}, ErrSessionTerminated
		case <-r.streamWake:
		}
	}
}
func cloneStream(s Stream) Stream { s.Payload = append([]byte(nil), s.Payload...); return s }

func (s *Session) receiveStream(f *Stream) {
	s.mu.Lock()
	if s.localSessionCancel != nil {
		s.mu.Unlock()
		return
	}
	if s.cancelledIncoming[f.RequestID] {
		if !s.awaitingRequestCancelAck[f.RequestID] {
			s.mu.Unlock()
			s.terminate(&ProtocolError{Reason: "Stream after Request cancellation acknowledgment"})
			return
		}
		s.mu.Unlock()
		return
	}
	r := s.incoming[f.RequestID]
	if r == nil || r.noReply {
		s.mu.Unlock()
		s.terminate(&ProtocolError{Reason: "Stream for unknown or fire-and-forget Request"})
		return
	}
	state, exists := r.recvStreams[f.StreamID]
	if !exists && !f.Start {
		s.mu.Unlock()
		s.terminate(&ProtocolError{Reason: "first Stream chunk lacks start"})
		return
	}
	if exists && state == streamCancelled && s.awaitingStreamCancelAck[streamCancelKey(f.RequestID, f.StreamID)] {
		s.mu.Unlock()
		return
	}
	if exists && (state != streamOpen || f.Start) {
		s.mu.Unlock()
		s.terminate(&ProtocolError{Reason: "duplicate or post-terminal Stream chunk"})
		return
	}
	if f.End {
		r.recvStreams[f.StreamID] = streamEnded
	} else {
		r.recvStreams[f.StreamID] = streamOpen
	}
	r.streamQueue = append(r.streamQueue, cloneStream(*f))
	select {
	case r.streamWake <- struct{}{}:
	default:
	}
	s.mu.Unlock()
}
