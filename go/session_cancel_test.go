package ezenki

import (
	"context"
	"testing"
	"time"
)

func TestConcurrentSessionCancels(t *testing.T) {
	a, b := sessions(t, SessionConfig{CancelRetryInterval: time.Millisecond * 10}, SessionConfig{CancelRetryInterval: time.Millisecond * 10})
	errs := make(chan error, 2)
	go func() { errs <- a.Cancel(context.Background()) }()
	go func() { errs <- b.Cancel(context.Background()) }()
	for i := 0; i < 2; i++ {
		select {
		case err := <-errs:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(time.Second):
			t.Fatal("session cancellation did not synchronize")
		}
	}
	if _, err := a.StartRequest(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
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
