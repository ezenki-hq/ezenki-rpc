package ezenki

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestConcurrentSessionCancels(t *testing.T) {
	at, bt := memoryPair()
	barrier := &cancelReceiveBarrier{ready: make(chan struct{})}
	gatedA := &ackReceiveGate{Transport: at, gate: make(chan struct{}), ackSeen: make(chan struct{}, 1), barrier: barrier}
	gatedB := &ackReceiveGate{Transport: bt, gate: make(chan struct{}), ackSeen: make(chan struct{}, 1), barrier: barrier}
	a, _ := NewSession(gatedA, SessionConfig{})
	b, _ := NewSession(gatedB, SessionConfig{})
	_ = a.Initiate(context.Background())
	_ = b.Initiate(context.Background())
	errs := make(chan error, 2)
	go func() { errs <- a.Cancel(context.Background()) }()
	go func() { errs <- b.Cancel(context.Background()) }()
	<-gatedA.ackSeen
	<-gatedB.ackSeen
	close(gatedA.gate)
	select {
	case err := <-errs:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("B did not finish after its acknowledgment")
	}
	select {
	case err := <-errs:
		t.Fatalf("A finished without its acknowledgment: %v", err)
	case <-time.After(10 * time.Millisecond):
	}
	if _, err := a.StartRequest(context.Background(), nil); err != nil {
		t.Fatalf("A did not leave its acknowledged barrier: %v", err)
	}
	if _, err := b.StartRequest(context.Background(), nil); !errors.Is(err, ErrSessionCancelling) {
		t.Fatalf("B crossed its unacknowledged barrier: %v", err)
	}
	close(gatedB.gate)
	select {
	case err := <-errs:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("A did not finish after its acknowledgment")
	}
}

type cancelReceiveBarrier struct {
	mu    sync.Mutex
	count int
	ready chan struct{}
}
type ackReceiveGate struct {
	Transport
	gate    chan struct{}
	ackSeen chan struct{}
	barrier *cancelReceiveBarrier
}

func (g *ackReceiveGate) Receive(ctx context.Context) (Frame, error) {
	frame, err := g.Transport.Receive(ctx)
	if err != nil {
		return nil, err
	}
	if cancel, ok := frame.(*Cancel); ok {
		if _, session := cancel.Target.(*SessionTarget); session {
			g.barrier.mu.Lock()
			g.barrier.count++
			if g.barrier.count == 2 {
				close(g.barrier.ready)
			}
			ready := g.barrier.ready
			g.barrier.mu.Unlock()
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-ready:
			}
		}
	}
	if _, ok := frame.(*CancelAcknowledged); ok {
		g.ackSeen <- struct{}{}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-g.gate:
		}
	}
	return frame, nil
}
func TestSessionCancelIDValidationAndWrap(t *testing.T) {
	a, _ := sessions(t, SessionConfig{}, SessionConfig{})
	a.transport.(*memoryTransport).inject(&Cancel{Target: &SessionTarget{CancelID: 1}})
	select {
	case <-a.Done():
	case <-time.After(time.Second):
		t.Fatal("invalid session cancellation ID accepted")
	}
}

func TestSessionCancelBarrier(t *testing.T) {
	at, _ := memoryPair()
	handled := make(chan *IncomingRequest, 2)
	a, _ := NewSession(at, SessionConfig{HandleRequest: func(r *IncomingRequest) { handled <- r }})
	_ = a.Initiate(context.Background())
	request, _ := a.StartRequest(context.Background(), nil)
	if _, ok := (<-at.out).(*Request); !ok {
		t.Fatal("Request not dispatched")
	}
	result := make(chan error, 1)
	go func() { result <- a.Cancel(context.Background()) }()
	cancelFrame, ok := (<-at.out).(*Cancel)
	if !ok {
		t.Fatal("Cancel not dispatched")
	}
	at.inject(&Request{RequestID: 40, Payload: []byte("in flight")})
	select {
	case <-handled:
		t.Fatal("pre-ack Request was dispatched")
	case <-time.After(15 * time.Millisecond):
	}
	if _, err := a.StartRequest(context.Background(), nil); err != ErrSessionCancelling {
		t.Fatalf("dispatch during barrier: %v", err)
	}
	at.inject(&CancelAcknowledged{Target: cancelFrame.Target})
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	select {
	case <-request.done:
	case <-time.After(time.Second):
		t.Fatal("active Request was not cancelled")
	}
	if _, err := a.StartRequest(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
}

func TestSessionCancelDuplicateLeavesNewRequestActive(t *testing.T) {
	at, _ := memoryPair()
	a, _ := NewSession(at, SessionConfig{})
	_ = a.Initiate(context.Background())
	target := &SessionTarget{CancelID: 0}
	at.inject(&Cancel{Target: target})
	if _, ok := (<-at.out).(*CancelAcknowledged); !ok {
		t.Fatal("missing first acknowledgment")
	}
	r, err := a.StartRequest(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	_ = <-at.out
	at.inject(&Cancel{Target: target})
	duplicateAck := <-at.out
	if _, ok := duplicateAck.(*CancelAcknowledged); !ok {
		t.Fatalf("duplicate ack %T", duplicateAck)
	}
	a.mu.Lock()
	active := a.outgoing[r.ID()] == r
	a.mu.Unlock()
	if !active {
		t.Fatal("duplicate Cancel terminated new Request")
	}
}

func TestSessionCancelIDWrap(t *testing.T) {
	at, _ := memoryPair()
	a, _ := NewSession(at, SessionConfig{})
	_ = a.Initiate(context.Background())
	a.mu.Lock()
	a.nextSessionCancelID = 65535
	a.mu.Unlock()
	for _, want := range []uint16{65535, 0} {
		done := make(chan error, 1)
		go func() { done <- a.Cancel(context.Background()) }()
		frame := <-at.out
		command, ok := frame.(*Cancel)
		if !ok {
			t.Fatalf("frame %T", frame)
		}
		target := command.Target.(*SessionTarget)
		if target.CancelID != want {
			t.Fatalf("cancel ID %d, want %d", target.CancelID, want)
		}
		at.inject(&CancelAcknowledged{Target: target})
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
}

func TestSessionCancelPreservesScopedObligations(t *testing.T) {
	at, _ := memoryPair()
	delivered := make(chan *IncomingRequest, 1)
	a, _ := NewSession(at, SessionConfig{CancelRetryInterval: time.Millisecond * 5, HandleRequest: func(r *IncomingRequest) { delivered <- r }})
	_ = a.Initiate(context.Background())
	at.inject(&Request{RequestID: 30})
	r := <-delivered
	if err := r.Cancel(context.Background()); err != nil {
		t.Fatal(err)
	}
	scoped := (<-at.out).(*Cancel)
	done := make(chan error, 1)
	go func() { done <- a.Cancel(context.Background()) }()
	sessionCancel := (<-at.out).(*Cancel)
	at.inject(&CancelAcknowledged{Target: sessionCancel.Target})
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	a.mu.Lock()
	_, pending := a.pendingCancels[requestCancelKey(30)]
	allowance := a.awaitingRequestCancelAck[30]
	a.mu.Unlock()
	if !pending {
		t.Fatal("narrow cancellation obligation was dropped")
	}
	if allowance {
		t.Fatal("session acknowledgment left an in-flight data allowance")
	}
	select {
	case retry := <-at.out:
		frame, ok := retry.(*Cancel)
		if !ok || frame.Target.(*RequestTarget).RequestID != 30 {
			t.Fatalf("narrow retry %#v", retry)
		}
	case <-time.After(time.Second):
		t.Fatal("narrow cancellation did not retransmit")
	}
	at.inject(&CancelAcknowledged{Target: scoped.Target})
	time.Sleep(10 * time.Millisecond)
	at.inject(&Stream{RequestID: 30, StreamID: 1, Start: true})
	select {
	case <-a.Done():
	case <-time.After(time.Second):
		t.Fatal("post-session-boundary Stream discarded")
	}
	if scoped.Target.(*RequestTarget).RequestID != 30 {
		t.Fatal("scoped target changed")
	}
}

func TestRemoteSessionCancelSupersedesDataAllowance(t *testing.T) {
	at, _ := memoryPair()
	delivered := make(chan *IncomingRequest, 1)
	a, _ := NewSession(at, SessionConfig{HandleRequest: func(r *IncomingRequest) { delivered <- r }})
	_ = a.Initiate(context.Background())
	at.inject(&Request{RequestID: 34})
	r := <-delivered
	_ = r.Cancel(context.Background())
	_ = <-at.out
	at.inject(&Cancel{Target: &SessionTarget{CancelID: 0}})
	if _, ok := (<-at.out).(*CancelAcknowledged); !ok {
		t.Fatal("missing session acknowledgment")
	}
	a.mu.Lock()
	_, pending := a.pendingCancels[requestCancelKey(34)]
	allowance := a.awaitingRequestCancelAck[34]
	a.mu.Unlock()
	if !pending || allowance {
		t.Fatalf("pending %v discard allowance %v", pending, allowance)
	}
	at.inject(&Stream{RequestID: 34, StreamID: 1, Start: true})
	select {
	case <-a.Done():
	case <-time.After(time.Second):
		t.Fatal("post remote session boundary frame discarded")
	}
}
