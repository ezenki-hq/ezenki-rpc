package ezenki

import (
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"
)

func TestInitiateAndClose(t *testing.T) {
	left, right := memoryPair()
	ctx, cancel := context.WithCancel(context.Background())
	a, _ := NewSession(left, SessionConfig{})
	b, _ := NewSession(right, SessionConfig{})
	if err := a.Initiate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := b.Initiate(context.Background()); err != nil {
		t.Fatal(err)
	}
	cancel()
	done := make(chan error, 1)
	go func() { done <- a.Close(context.Background(), Close{Code: 0}) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("close blocked")
	}
	select {
	case <-b.Done():
	case <-time.After(time.Second):
		t.Fatal("peer did not close")
	}
	if err := a.Err(); err == nil {
		t.Fatal("expected terminal state")
	}
}

func TestCloseInterruptsBlockedSend(t *testing.T) {
	left, right := memoryPair()
	left.sendGate = make(chan struct{})
	a, _ := NewSession(left, SessionConfig{})
	b, _ := NewSession(right, SessionConfig{})
	_ = a.Initiate(context.Background())
	_ = b.Initiate(context.Background())
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	err := a.Close(ctx, Close{})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Close error = %v", err)
	}
	select {
	case <-a.Done():
	case <-time.After(time.Second):
		t.Fatal("session stayed live")
	}
}

func TestRemoteCloseInterruptsBlockedSend(t *testing.T) {
	left, right := memoryPair()
	left.sendGate = make(chan struct{})
	a, _ := NewSession(left, SessionConfig{})
	b, _ := NewSession(right, SessionConfig{})
	_ = a.Initiate(context.Background())
	_ = b.Initiate(context.Background())
	result := make(chan error, 1)
	go func() { result <- a.Close(context.Background(), Close{}) }()
	time.Sleep(10 * time.Millisecond)
	left.inject(&Close{Code: 0})
	select {
	case <-a.Done():
	case <-time.After(time.Second):
		t.Fatal("remote Close did not terminate blocked Send")
	}
	select {
	case <-result:
	case <-time.After(time.Second):
		t.Fatal("Close caller remained blocked")
	}
}

func TestCloseSendFailureIsReturned(t *testing.T) {
	left, right := memoryPair()
	left.sendErr = io.ErrClosedPipe
	a, _ := NewSession(left, SessionConfig{})
	_ = a.Initiate(context.Background())
	err := a.Close(context.Background(), Close{})
	if !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("Close error %v", err)
	}
	_ = right
}

func TestTransportTermination(t *testing.T) {
	left, _ := memoryPair()
	s, _ := NewSession(left, SessionConfig{})
	_ = s.Initiate(context.Background())
	left.failReceive(io.EOF)
	select {
	case <-s.Done():
	case <-time.After(time.Second):
		t.Fatal("session stayed live")
	}
	if s.Err() == nil {
		t.Fatal("missing termination cause")
	}
}

func TestInitiateFailure(t *testing.T) {
	left, _ := memoryPair()
	left.initErr = io.ErrClosedPipe
	a, _ := NewSession(left, SessionConfig{})
	err := a.Initiate(context.Background())
	if !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("init error %v", err)
	}
	select {
	case <-a.Done():
	default:
		t.Fatal("failed initiation left active session")
	}
}

func TestSendFailureTerminatesPendingRequest(t *testing.T) {
	left, _ := memoryPair()
	a, _ := NewSession(left, SessionConfig{})
	_ = a.Initiate(context.Background())
	left.sendErr = io.ErrClosedPipe
	r, err := a.StartRequest(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.WaitReply(context.Background()); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("wait error %v", err)
	}
}

func TestMalformedLogicalFrame(t *testing.T) {
	left, _ := memoryPair()
	s, _ := NewSession(left, SessionConfig{})
	_ = s.Initiate(context.Background())
	left.inject(nil)
	select {
	case <-s.Done():
	case <-time.After(time.Second):
		t.Fatal("session stayed live")
	}
	var violation *ProtocolError
	if !errors.As(s.Err(), &violation) {
		t.Fatalf("error = %T %v", s.Err(), s.Err())
	}
}

type memoryTransport struct {
	in       chan Frame
	out      chan Frame
	closed   chan struct{}
	once     sync.Once
	sendGate <-chan struct{}
	sendErr  error
	initErr  error
}

func memoryPair() (*memoryTransport, *memoryTransport) {
	aToB, bToA := make(chan Frame, 32), make(chan Frame, 32)
	return &memoryTransport{in: bToA, out: aToB, closed: make(chan struct{})}, &memoryTransport{in: aToB, out: bToA, closed: make(chan struct{})}
}
func (m *memoryTransport) Initiate(context.Context) error { return m.initErr }
func (m *memoryTransport) Send(ctx context.Context, f Frame) error {
	if m.sendErr != nil {
		return m.sendErr
	}
	if m.sendGate != nil {
		select {
		case <-m.sendGate:
		case <-ctx.Done():
			return ctx.Err()
		case <-m.closed:
			return io.ErrClosedPipe
		}
	}
	select {
	case m.out <- f:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-m.closed:
		return io.ErrClosedPipe
	}
}
func (m *memoryTransport) Receive(ctx context.Context) (Frame, error) {
	select {
	case f := <-m.in:
		return f, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-m.closed:
		return nil, io.EOF
	}
}
func (m *memoryTransport) Close() error          { m.once.Do(func() { close(m.closed) }); return nil }
func (m *memoryTransport) inject(f Frame)        { m.in <- f }
func (m *memoryTransport) failReceive(err error) { m.Close() }
