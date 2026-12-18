package ezenki

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestPingPongMirrorsOptionalID(t *testing.T) {
	a, _ := sessions(t, SessionConfig{}, SessionConfig{})
	for _, id := range []*uint16{nil, ptr16(0), ptr16(42)} {
		if err := a.Ping(context.Background(), id); err != nil {
			t.Fatal(err)
		}
	}
}
func TestPingTimeoutKeepsCorrelation(t *testing.T) {
	at, _ := memoryPair()
	a, _ := NewSession(at, SessionConfig{})
	_ = a.Initiate(context.Background())
	id := uint16(7)
	ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond*10)
	defer cancel()
	first := make(chan error, 1)
	go func() { first <- a.Ping(ctx, &id) }()
	_ = <-at.out
	if err := <-first; !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Ping error %v", err)
	}
	a.mu.Lock()
	if len(a.pings) != 1 {
		t.Fatal("timed-out Ping lost correlation")
	}
	a.mu.Unlock()
	if err := a.Ping(context.Background(), &id); !errors.Is(err, ErrAPI) {
		t.Fatalf("duplicate Ping error %v", err)
	}
	at.inject(&Pong{HasID: true, ID: id})
	time.Sleep(5 * time.Millisecond)
	done := make(chan error, 1)
	go func() { done <- a.Ping(context.Background(), &id) }()
	ping := <-at.out
	if frame, ok := ping.(*Ping); !ok || frame.ID != id {
		t.Fatalf("Ping frame %#v", ping)
	}
	at.inject(&Pong{HasID: true, ID: id})
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
func TestPongViolationAndPingDisconnect(t *testing.T) {
	a, _ := sessions(t, SessionConfig{}, SessionConfig{})
	a.transport.(*memoryTransport).inject(&Pong{HasID: true, ID: 9})
	select {
	case <-a.Done():
	case <-time.After(time.Second):
		t.Fatal("unmatched Pong accepted")
	}
	if _, ok := a.Err().(*ProtocolError); !ok {
		t.Fatalf("error %T", a.Err())
	}
}

func TestPingWaitTerminatesOnDisconnect(t *testing.T) {
	at, _ := memoryPair()
	a, _ := NewSession(at, SessionConfig{})
	_ = a.Initiate(context.Background())
	result := make(chan error, 1)
	go func() { result <- a.Ping(context.Background(), nil) }()
	_ = <-at.out
	at.Close()
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("Ping succeeded after disconnect")
		}
	case <-time.After(time.Second):
		t.Fatal("Ping waiter survived disconnect")
	}
}
func ptr16(v uint16) *uint16 { return &v }
