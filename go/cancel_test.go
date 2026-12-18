package ezenki

import (
	"context"
	"errors"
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
	at, _ := memoryPair()
	delivered := make(chan *IncomingRequest, 1)
	a, _ := NewSession(at, SessionConfig{HandleRequest: func(r *IncomingRequest) { delivered <- r }})
	_ = a.Initiate(context.Background())
	at.inject(&Request{RequestID: 9})
	r := <-delivered
	at.inject(&Stream{RequestID: 9, StreamID: 1, Start: true, End: true})
	if _, err := r.ReceiveStream(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := r.CancelStream(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	command := (<-at.out).(*Cancel)
	if err := r.Reply(context.Background(), nil); !errors.Is(err, ErrAPI) {
		t.Fatalf("Reply before ack: %v", err)
	}
	at.inject(&CancelAcknowledged{Target: command.Target})
	time.Sleep(time.Millisecond)
	if err := r.Reply(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
}
func TestCancelRetransmitsAndDuplicates(t *testing.T) {
	at, _ := memoryPair()
	handler := make(chan *IncomingRequest, 1)
	a, _ := NewSession(at, SessionConfig{CancelRetryInterval: 10 * time.Millisecond, HandleRequest: func(r *IncomingRequest) { handler <- r }})
	_ = a.Initiate(context.Background())
	at.inject(&Request{RequestID: 5})
	r := <-handler
	if err := r.Cancel(context.Background()); err != nil {
		t.Fatal(err)
	}
	firstFrame := <-at.out
	retryFrame := <-at.out
	first, ok := firstFrame.(*Cancel)
	if !ok {
		t.Fatalf("frame %T", firstFrame)
	}
	retry, ok := retryFrame.(*Cancel)
	if !ok || first.Target != retry.Target {
		t.Fatalf("retry changed target: %#v %#v", firstFrame, retryFrame)
	}
	at.inject(&CancelAcknowledged{Target: first.Target})
	at.inject(&CancelAcknowledged{Target: first.Target})
	time.Sleep(10 * time.Millisecond)
	if err := a.Err(); err != nil {
		t.Fatalf("duplicate acknowledgment terminated session: %v", err)
	}
	select {
	case <-at.out:
		t.Fatal("retry after acknowledgment")
	case <-time.After(40 * time.Millisecond):
	}
}

func TestStreamCancelHistoryAfterReply(t *testing.T) {
	at, _ := memoryPair()
	delivered := make(chan *IncomingRequest, 2)
	a, _ := NewSession(at, SessionConfig{HandleRequest: func(r *IncomingRequest) { delivered <- r }})
	_ = a.Initiate(context.Background())
	at.inject(&Request{RequestID: 22})
	r := <-delivered
	at.inject(&Stream{RequestID: 22, StreamID: 3, Start: true, End: true})
	if _, err := r.ReceiveStream(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := r.CancelStream(context.Background(), 3); err != nil {
		t.Fatal(err)
	}
	command := (<-at.out).(*Cancel)
	ack := &CancelAcknowledged{Target: command.Target}
	at.inject(ack)
	time.Sleep(5 * time.Millisecond)
	if err := r.Reply(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	_ = <-at.out
	at.inject(ack)
	time.Sleep(5 * time.Millisecond)
	if err := a.Err(); err != nil {
		t.Fatalf("duplicate acknowledgment before ID reuse: %v", err)
	}
	at.inject(&Request{RequestID: 22})
	next := <-delivered
	if next.ID() != 22 {
		t.Fatalf("reused ID %d", next.ID())
	}
}

func TestUnhandledRequest(t *testing.T) {
	at, bt := memoryPair()
	a, _ := NewSession(at, SessionConfig{})
	b, _ := NewSession(bt, SessionConfig{})
	_ = a.Initiate(context.Background())
	_ = b.Initiate(context.Background())
	request, err := b.StartRequest(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = request.WaitReply(context.Background()); err != ErrCancelled {
		t.Fatalf("unhandled Request result %v", err)
	}
}
