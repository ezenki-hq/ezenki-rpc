package ezenki

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestStreamsDeliverIncrementally(t *testing.T) {
	received := make(chan *IncomingRequest, 1)
	a, _ := sessions(t, SessionConfig{}, SessionConfig{HandleRequest: func(r *IncomingRequest) { received <- r }})
	out, _ := a.StartRequest(context.Background(), nil)
	in := <-received
	if err := out.SendStream(context.Background(), 7, true, false, []byte("a")); err != nil {
		t.Fatal(err)
	}
	chunk, err := in.ReceiveStream(context.Background())
	if err != nil || string(chunk.Payload) != "a" || !chunk.Start {
		t.Fatalf("%+v %v", chunk, err)
	}
	if err := out.SendStream(context.Background(), 7, false, true, []byte("b")); err != nil {
		t.Fatal(err)
	}
	chunk, err = in.ReceiveStream(context.Background())
	if err != nil || string(chunk.Payload) != "b" || !chunk.End {
		t.Fatalf("%+v %v", chunk, err)
	}
	if err := in.Reply(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	if _, err := out.WaitReply(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestStreamViolations(t *testing.T) {
	cases := []struct {
		name   string
		frames []Frame
	}{
		{"missing start", []Frame{&Stream{RequestID: 4, StreamID: 1}}},
		{"duplicate start", []Frame{&Stream{RequestID: 4, StreamID: 1, Start: true}, &Stream{RequestID: 4, StreamID: 1, Start: true}}},
		{"post end", []Frame{&Stream{RequestID: 4, StreamID: 1, Start: true, End: true}, &Stream{RequestID: 4, StreamID: 1}}},
		{"request direction", []Frame{&Request{RequestID: 4}, &Stream{RequestID: 5, StreamID: 1, Start: true}}},
		{"fire and forget", []Frame{&Request{RequestID: 4, NoReplyOrStreams: true}, &Stream{RequestID: 4, StreamID: 1, Start: true}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			at, _ := memoryPair()
			a, _ := NewSession(at, SessionConfig{HandleRequest: func(*IncomingRequest) {}})
			_ = a.Initiate(context.Background())
			if tc.name != "fire and forget" {
				at.inject(&Request{RequestID: 4})
				time.Sleep(time.Millisecond)
			}
			if tc.name == "request direction" {
				out, _ := a.StartRequest(context.Background(), nil)
				_ = <-at.out
				tc.frames[1] = &Stream{RequestID: out.ID(), StreamID: 1, Start: true}
			}
			for _, frame := range tc.frames {
				at.inject(frame)
				time.Sleep(time.Millisecond)
			}
			select {
			case <-a.Done():
			case <-time.After(time.Second):
				t.Fatal("invalid Stream did not terminate")
			}
			if _, ok := a.Err().(*ProtocolError); !ok {
				t.Fatalf("error %T", a.Err())
			}
		})
	}
}

func TestRejectedLocalStreamKeepsSessionUsable(t *testing.T) {
	incoming := make(chan *IncomingRequest, 1)
	a, _ := sessions(t, SessionConfig{}, SessionConfig{HandleRequest: func(r *IncomingRequest) { incoming <- r }})
	r, _ := a.StartRequest(context.Background(), nil)
	in := <-incoming
	if err := r.SendStream(context.Background(), 3, false, false, nil); !errors.Is(err, ErrAPI) {
		t.Fatalf("invalid first chunk: %v", err)
	}
	if err := r.SendStream(context.Background(), 3, true, true, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := in.ReceiveStream(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := in.Reply(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	if _, err := r.WaitReply(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := a.Err(); err != nil {
		t.Fatal(err)
	}
}

func TestStreamWaitAndDispatch(t *testing.T) {
	at, _ := memoryPair()
	delivered := make(chan *IncomingRequest, 1)
	a, _ := NewSession(at, SessionConfig{HandleRequest: func(r *IncomingRequest) { delivered <- r }})
	_ = a.Initiate(context.Background())
	at.inject(&Request{RequestID: 12})
	r := <-delivered
	waiting := make(chan error, 1)
	go func() { _, err := r.ReceiveStream(context.Background()); waiting <- err }()
	if err := r.Cancel(context.Background()); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-waiting:
		if err != ErrCancelled {
			t.Fatalf("wait error %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("stream waiter not released")
	}
}

func TestStreamQueueDoesNotLimitValidDelivery(t *testing.T) {
	at, _ := memoryPair()
	delivered := make(chan *IncomingRequest, 1)
	a, _ := NewSession(at, SessionConfig{HandleRequest: func(r *IncomingRequest) { delivered <- r }})
	_ = a.Initiate(context.Background())
	at.inject(&Request{RequestID: 13})
	r := <-delivered
	sent := make(chan struct{})
	go func() {
		for i := 0; i < 100; i++ {
			start := i == 0
			at.inject(&Stream{RequestID: 13, StreamID: 1, Start: start, Payload: []byte{byte(i)}})
		}
		close(sent)
	}()
	select {
	case <-sent:
	case <-time.After(time.Second):
		t.Fatal("sender blocked before library received all chunks")
	}
	deadline := time.Now().Add(time.Second)
	queued := 0
	for time.Now().Before(deadline) {
		a.mu.Lock()
		queued = len(r.streamQueue)
		a.mu.Unlock()
		if queued == 100 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if queued != 100 {
		t.Fatalf("queued %d chunks before application read", queued)
	}
	for i := 0; i < 100; i++ {
		chunk, err := r.ReceiveStream(context.Background())
		if err != nil || len(chunk.Payload) != 1 {
			t.Fatalf("chunk %d: %v", i, err)
		}
	}
	if err := a.Err(); err != nil {
		t.Fatalf("valid stream burst terminated session: %v", err)
	}
}

func TestStreamCancelAcknowledgmentBoundary(t *testing.T) {
	at, _ := memoryPair()
	delivered := make(chan *IncomingRequest, 1)
	a, _ := NewSession(at, SessionConfig{HandleRequest: func(r *IncomingRequest) { delivered <- r }})
	_ = a.Initiate(context.Background())
	at.inject(&Request{RequestID: 15})
	r := <-delivered
	at.inject(&Stream{RequestID: 15, StreamID: 2, Start: true, Payload: []byte("first")})
	if _, err := r.ReceiveStream(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := r.CancelStream(context.Background(), 2); err != nil {
		t.Fatal(err)
	}
	command := <-at.out
	cancelFrame := command.(*Cancel)
	at.inject(&Stream{RequestID: 15, StreamID: 2, Payload: []byte("crossed")})
	at.inject(&CancelAcknowledged{Target: cancelFrame.Target})
	time.Sleep(10 * time.Millisecond)
	if err := a.Err(); err != nil {
		t.Fatalf("in-flight data terminated session: %v", err)
	}
	at.inject(&Stream{RequestID: 15, StreamID: 2, Payload: []byte("late")})
	select {
	case <-a.Done():
	case <-time.After(time.Second):
		t.Fatal("post-ack Stream accepted")
	}
	if _, err := r.ReceiveStream(context.Background()); err == nil {
		t.Fatal("cancelled buffered data delivered")
	}
}

func TestReplyWithOpenStreamIsProtocolViolation(t *testing.T) {
	at, _ := memoryPair()
	a, _ := NewSession(at, SessionConfig{})
	_ = a.Initiate(context.Background())
	r, _ := a.StartRequest(context.Background(), nil)
	_ = <-at.out
	if err := r.SendStream(context.Background(), 1, true, false, nil); err != nil {
		t.Fatal(err)
	}
	_ = <-at.out
	at.inject(&Reply{RequestID: r.ID()})
	select {
	case <-a.Done():
	case <-time.After(time.Second):
		t.Fatal("early Reply accepted")
	}
	if _, ok := a.Err().(*ProtocolError); !ok {
		t.Fatalf("error %T", a.Err())
	}
}
