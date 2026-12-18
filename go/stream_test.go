package ezenki

import (
	"context"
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
	a, _ := sessions(t, SessionConfig{}, SessionConfig{})
	a.transport.(*memoryTransport).inject(&Stream{RequestID: 4, StreamID: 1, Payload: []byte("x")})
	select {
	case <-a.Done():
	case <-time.After(time.Second):
		t.Fatal("invalid Stream did not terminate")
	}
	if _, ok := a.Err().(*ProtocolError); !ok {
		t.Fatalf("error %T", a.Err())
	}
}
