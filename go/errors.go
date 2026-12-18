package ezenki

import (
	"errors"
	"fmt"
)

var ErrSessionTerminated = errors.New("ezenki: session terminated")
var ErrAPI = errors.New("ezenki: invalid local operation")
var ErrSessionCancelling = errors.New("ezenki: session cancellation is awaiting acknowledgment")

// ProtocolError reports a peer message that violates protocol state.
type ProtocolError struct{ Reason string }

func (e *ProtocolError) Error() string { return "ezenki protocol violation: " + e.Reason }

// TransportError identifies a transport operation that failed.
type TransportError struct {
	Operation string
	Cause     error
}

func (e *TransportError) Error() string {
	return fmt.Sprintf("ezenki transport %s: %v", e.Operation, e.Cause)
}
func (e *TransportError) Unwrap() error { return e.Cause }

// SessionClosedError describes terminal session state.
type SessionClosedError struct {
	Close *Close
	Cause error
}

func (e *SessionClosedError) Error() string {
	if e.Cause != nil {
		return fmt.Sprintf("%v: %v", ErrSessionTerminated, e.Cause)
	}
	return ErrSessionTerminated.Error()
}
func (e *SessionClosedError) Unwrap() error {
	if e.Cause != nil {
		return e.Cause
	}
	return ErrSessionTerminated
}
func (e *SessionClosedError) Is(target error) bool {
	return target == ErrSessionTerminated || errors.Is(e.Cause, target)
}
