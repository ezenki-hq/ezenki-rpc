package ezenki

import (
	"context"
	"testing"
	"time"
)

func TestRequestCancelRetiresID(t *testing.T) {
	delivered := make(chan *IncomingRequest, 1)
	a, _ := sessions(t, SessionConfig{}, SessionConfig{HandleRequest: func(r *IncomingRequest) { delivered <- r }})
	out, _ := a.StartRequest(context.Background(), nil)
	in := <-delivered
	if err := in.Cancel(context.Background()); err != nil {
		t.Fatal(err)
	}
	select {
	case <-in.Context().Done():
	case <-time.After(time.Second):
		t.Fatal("incoming not cancelled")
	}
	select {
	case <-out.done:
	case <-time.After(time.Second):
		t.Fatal("outgoing not cancelled")
	}
	a.mu.Lock()
	a.nextID = out.ID()
	a.mu.Unlock()
	next, err := a.StartRequest(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if next.ID() == out.ID() {
		t.Fatal("retired ID reused")
	}
}
func TestStreamCancelAndInFlightEnd(t *testing.T) {
	delivered := make(chan *IncomingRequest, 1)
	a, b := sessions(t, SessionConfig{}, SessionConfig{HandleRequest: func(r *IncomingRequest) { delivered <- r }})
	out, _ := a.StartRequest(context.Background(), nil)
	in := <-delivered
	_ = out.SendStream(context.Background(), 1, true, true, nil)
	if _, err := in.ReceiveStream(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := in.CancelStream(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	_ = b
}
func TestCancelRetransmitsAndDuplicates(t *testing.T) {
	a, _ := sessions(t, SessionConfig{}, SessionConfig{})
	_ = a
}
