package tcp

import (
	"context"
	"errors"
	"fmt"
	"net"
	"reflect"
	"sync"
	"sync/atomic"

	ezenki "github.com/ezenki-hq/ezenki-rpc/go"
)

type Transport struct {
	conn                net.Conn
	readGate, writeGate chan struct{}
	closedCh            chan struct{}
	mu                  sync.Mutex
	closed              bool
	closeSent           bool
	terminal            error
}

var _ ezenki.Transport = (*Transport)(nil)

func New(conn net.Conn) (*Transport, error) {
	if conn == nil {
		return nil, fmt.Errorf("%w: nil connection", ezenki.ErrAPI)
	}
	v := reflect.ValueOf(conn)
	switch v.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Ptr, reflect.Slice:
		if v.IsNil() {
			return nil, fmt.Errorf("%w: nil connection", ezenki.ErrAPI)
		}
	}
	return &Transport{conn: conn, readGate: make(chan struct{}, 1), writeGate: make(chan struct{}, 1), closedCh: make(chan struct{})}, nil
}
func (t *Transport) Initiate(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return t.check()
}
func (t *Transport) check() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		if t.terminal != nil {
			return t.terminal
		}
		return net.ErrClosed
	}
	return nil
}
func (t *Transport) checkSend() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed || t.closeSent {
		if t.terminal != nil {
			return t.terminal
		}
		return net.ErrClosed
	}
	return nil
}
func (t *Transport) terminate(err error) {
	t.mu.Lock()
	if !t.closed {
		t.closed = true
		t.terminal = err
		close(t.closedCh)
		_ = t.conn.Close()
	}
	t.mu.Unlock()
}
func (t *Transport) Close() error { t.terminate(nil); return nil }
func (t *Transport) Send(ctx context.Context, f ezenki.Frame) error {
	b, err := encodeFrame(f)
	if err != nil {
		return err
	}
	select {
	case t.writeGate <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-t.writeGate }()
	if err = t.checkSend(); err != nil {
		return err
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	var active atomic.Bool
	active.Store(true)
	stop := context.AfterFunc(ctx, func() {
		if active.CompareAndSwap(true, false) {
			t.terminate(ctx.Err())
		}
	})
	defer stop()
	for len(b) > 0 {
		n, e := t.conn.Write(b)
		if n > 0 {
			b = b[n:]
		}
		if e != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				if active.CompareAndSwap(true, false) {
					t.terminate(ctxErr)
				}
				return ctxErr
			}
			if active.CompareAndSwap(true, false) {
				t.terminate(e)
			}
			return e
		}
		if n == 0 {
			e = errors.New("ezenki tcp: zero-progress write")
			if active.CompareAndSwap(true, false) {
				t.terminate(e)
			}
			return e
		}
	}
	if active.CompareAndSwap(true, false) {
		if _, ok := f.(*ezenki.Close); ok {
			t.mu.Lock()
			t.closeSent = true
			t.mu.Unlock()
			// Close is the final wire frame. Release the adopted connection
			// before reporting success.
			t.terminate(net.ErrClosed)
		}
		return nil
	}
	return ctx.Err()
}
func (t *Transport) Receive(ctx context.Context) (ezenki.Frame, error) {
	select {
	case t.readGate <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	defer func() { <-t.readGate }()
	if err := t.check(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var active atomic.Bool
	active.Store(true)
	stop := context.AfterFunc(ctx, func() {
		if active.CompareAndSwap(true, false) {
			t.terminate(ctx.Err())
		}
	})
	defer stop()
	f, err := decodeFrame(t.conn)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			if active.CompareAndSwap(true, false) {
				t.terminate(ctxErr)
			}
			return nil, ctxErr
		}
		if active.CompareAndSwap(true, false) {
			t.terminate(err)
		}
		return nil, err
	}
	if _, ok := f.(*ezenki.Close); ok {
		if active.CompareAndSwap(true, false) {
			t.terminate(net.ErrClosed)
		}
		return f, nil
	}
	if active.CompareAndSwap(true, false) {
		return f, nil
	}
	return nil, ctx.Err()
}
