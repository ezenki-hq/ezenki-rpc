package ezenki

import (
	"context"
	"fmt"
)

type pingKey struct {
	hasID bool
	id    uint16
}

// Ping sends a liveness frame and waits for its matching Pong. A wait timeout
// leaves its identifier reserved until the late Pong arrives or the session ends.
func (s *Session) Ping(ctx context.Context, id *uint16) error {
	key := pingKey{}
	frame := &Ping{}
	if id != nil {
		key = pingKey{hasID: true, id: *id}
		frame.HasID = true
		frame.ID = *id
	}
	s.mu.Lock()
	if !s.started || s.terminated || s.closing {
		s.mu.Unlock()
		return fmt.Errorf("%w: session is not accepting Ping", ErrAPI)
	}
	if err := ctx.Err(); err != nil {
		s.mu.Unlock()
		return err
	}
	if _, exists := s.pings[key]; exists {
		s.mu.Unlock()
		return fmt.Errorf("%w: Ping identifier is already outstanding", ErrAPI)
	}
	waiter := make(chan struct{})
	s.pings[key] = waiter
	s.enqueueLocked(outbound{frame: frame})
	s.mu.Unlock()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-waiter:
		return nil
	case <-s.done:
		return s.Err()
	}
}
func (s *Session) receivePong(frame *Pong) {
	s.mu.Lock()
	key := pingKey{hasID: frame.HasID, id: frame.ID}
	waiter := s.pings[key]
	if waiter == nil {
		s.mu.Unlock()
		s.terminate(&ProtocolError{Reason: "Pong has no matching Ping"})
		return
	}
	delete(s.pings, key)
	close(waiter)
	s.mu.Unlock()
}
