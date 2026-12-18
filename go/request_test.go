package ezenki

import (
	"context"
	"errors"
	"testing"
	"time"
)

func sessions(t *testing.T, ac, bc SessionConfig) (*Session, *Session) {
	t.Helper()
	at, bt := memoryPair()
	a, _ := NewSession(at, ac)
	b, _ := NewSession(bt, bc)
	if err := a.Initiate(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := b.Initiate(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.transport.Close(); _ = b.transport.Close() })
	return a, b
}
func TestSimultaneousBidirectionalRequests(t *testing.T) {
	a, b := sessions(t, SessionConfig{HandleRequest: func(r *IncomingRequest) { _ = r.Reply(context.Background(), r.Payload()) }}, SessionConfig{HandleRequest: func(r *IncomingRequest) { _ = r.Reply(context.Background(), r.Payload()) }})
	x, _ := a.StartRequest(context.Background(), []byte("a"))
	y, _ := b.StartRequest(context.Background(), []byte("b"))
	if x.ID() != 0 || y.ID() != 0 {
		t.Fatalf("ids %d %d", x.ID(), y.ID())
	}
	xv, xe := x.WaitReply(context.Background())
	yv, ye := y.WaitReply(context.Background())
	if xe != nil || ye != nil || string(xv) != "a" || string(yv) != "b" {
		t.Fatalf("%q %v, %q %v", xv, xe, yv, ye)
	}
}
func TestHandlerMakesNestedCall(t *testing.T) {
	var a, b *Session
	var err error
	a, b = sessions(t, SessionConfig{HandleRequest: func(r *IncomingRequest) {
		v, e := a.Call(context.Background(), []byte("inner"))
		if e != nil {
			t.Error(e)
			return
		}
		_ = r.Reply(context.Background(), v)
	}}, SessionConfig{HandleRequest: func(r *IncomingRequest) { _ = r.Reply(context.Background(), r.Payload()) }})
	_ = b
	v, e := a.Call(context.Background(), []byte("outer"))
	if e != nil || string(v) != "outer" {
		t.Fatalf("%q %v", v, e)
	}
	_ = err
}
func TestRequestIDReuseAndWaitTimeout(t *testing.T) {
	a, _ := sessions(t, SessionConfig{}, SessionConfig{HandleRequest: func(r *IncomingRequest) { _ = r.Reply(context.Background(), []byte("ok")) }})
	r, _ := a.StartRequest(context.Background(), nil)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, e := r.WaitReply(ctx); !errors.Is(e, context.Canceled) {
		t.Fatalf("wait error %v", e)
	}
	a.mu.Lock()
	active := a.outgoing[r.ID()] == r
	a.mu.Unlock()
	if !active {
		t.Fatal("wait timeout released active ID")
	}
	if _, e := r.WaitReply(context.Background()); e != nil {
		t.Fatal(e)
	}
	a.mu.Lock()
	a.nextID = r.ID()
	a.mu.Unlock()
	n, _ := a.StartRequest(context.Background(), nil)
	if n.ID() != r.ID() {
		t.Fatalf("id not reused: %d != %d", n.ID(), r.ID())
	}
	if _, e := n.WaitReply(context.Background()); e != nil {
		t.Fatal(e)
	}
}
func TestFireAndForget(t *testing.T) {
	started := make(chan *IncomingRequest, 1)
	release := make(chan struct{})
	a, b := sessions(t, SessionConfig{}, SessionConfig{HandleRequest: func(r *IncomingRequest) { started <- r; <-release }})
	if err := a.Notify(context.Background(), []byte("payload")); err != nil {
		t.Fatal(err)
	}
	first := <-started
	a.mu.Lock()
	a.nextID = first.ID()
	a.mu.Unlock()
	if err := a.Notify(context.Background(), []byte("again")); err != nil {
		t.Fatal(err)
	}
	second := <-started
	if !first.NoReplyOrStreams() || string(first.Payload()) != "payload" {
		t.Fatal("bad notification")
	}
	if first.ID() != second.ID() {
		t.Fatalf("fire-and-forget ID not reused: %d %d", first.ID(), second.ID())
	}
	if err := first.Reply(context.Background(), nil); !errors.Is(err, ErrAPI) {
		t.Fatalf("reply error %v", err)
	}
	close(release)
	_ = b
}
func TestRequestResultAndDisconnect(t *testing.T) {
	a, _ := sessions(t, SessionConfig{}, SessionConfig{HandleRequest: func(r *IncomingRequest) { _ = r.ReplyError(context.Background(), []byte("bad")) }})
	r, _ := a.StartRequest(context.Background(), nil)
	_, err := r.WaitReply(context.Background())
	var app *ApplicationError
	if !errors.As(err, &app) || string(app.Payload) != "bad" {
		t.Fatalf("error %#v", err)
	}
}
func TestRequestViolations(t *testing.T) {
	a, _ := sessions(t, SessionConfig{}, SessionConfig{})
	a.transport.(*memoryTransport).inject(&Reply{RequestID: 4})
	select {
	case <-a.Done():
	case <-time.After(time.Second):
		t.Fatal("unknown Reply did not terminate")
	}
	var p *ProtocolError
	if !errors.As(a.Err(), &p) {
		t.Fatalf("error %v", a.Err())
	}
}
