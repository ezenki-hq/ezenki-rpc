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
	if err := a.Ping(ctx, &id); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Ping error %v", err)
	}
	a.mu.Lock()
	if len(a.pings) != 1 {
		t.Fatal("timed-out Ping lost correlation")
	}
	a.mu.Unlock()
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
func ptr16(v uint16) *uint16 { return &v }
