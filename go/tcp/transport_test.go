package tcp

import (
	"context"
	"errors"
	ezenki "github.com/ezenki-hq/ezenki-rpc/go"
	"net"
	"sync"
	"testing"
	"time"
)

func TestAdoptionAndInitiation(t *testing.T) {
	if _, err := New(nil); !errors.Is(err, ezenki.ErrAPI) {
		t.Fatalf("nil connection: %v", err)
	}
	var typedNil *net.TCPConn
	if _, err := New(typedNil); !errors.Is(err, ezenki.ErrAPI) {
		t.Fatalf("typed nil connection: %v", err)
	}
	var typedNilMap nilConnMap
	if _, err := New(typedNilMap); !errors.Is(err, ezenki.ErrAPI) {
		t.Fatalf("typed nil map connection: %v", err)
	}
	a, b := net.Pipe()
	defer b.Close()
	owned := &countingCloseConn{Conn: a}
	tr, err := New(owned)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err = tr.Initiate(ctx); err == nil {
		t.Fatal("expected canceled initiation")
	}
	if err = tr.Initiate(context.Background()); err != nil {
		t.Fatal(err)
	}
	_ = b.SetReadDeadline(time.Now().Add(10 * time.Millisecond))
	if _, err = b.Read(make([]byte, 1)); err == nil {
		t.Fatal("Initiate wrote protocol bytes")
	}
	if err = tr.Close(); err != nil {
		t.Fatal(err)
	}
	_ = tr.Close()
	owned.mu.Lock()
	closes := owned.closes
	owned.mu.Unlock()
	if closes != 1 {
		t.Fatalf("underlying Close calls: %d", closes)
	}
	_ = b.SetReadDeadline(time.Now().Add(time.Second))
	if _, err = b.Read(make([]byte, 1)); err == nil {
		t.Fatal("connection remains open")
	}
}
func TestRoundTripFrames(t *testing.T) {
	a, b := net.Pipe()
	ta, _ := New(a)
	tb, _ := New(b)
	defer ta.Close()
	defer tb.Close()
	done := make(chan error, 1)
	go func() { done <- ta.Send(context.Background(), &ezenki.Ping{HasID: true, ID: 65535}) }()
	f, err := tb.Receive(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if f.(*ezenki.Ping).ID != 65535 {
		t.Fatalf("frame %#v", f)
	}
	if err = <-done; err != nil {
		t.Fatal(err)
	}
}

func TestShortReadsWritesAndConcurrentFrameOrdering(t *testing.T) {
	a, b := net.Pipe()
	left, _ := New(&limitedConn{Conn: a, readLimit: 2, writeLimit: 1})
	right, _ := New(&limitedConn{Conn: b, readLimit: 1, writeLimit: 2})
	defer left.Close()
	defer right.Close()
	const count = 24
	sendDone := make(chan error, count)
	for i := 0; i < count; i++ {
		i := i
		go func() {
			sendDone <- left.Send(context.Background(), &ezenki.Request{RequestID: uint16(i), Payload: make([]byte, 20+i)})
		}()
	}
	seen := map[uint16]bool{}
	for i := 0; i < count; i++ {
		f, e := right.Receive(context.Background())
		if e != nil {
			t.Fatal(e)
		}
		r := f.(*ezenki.Request)
		if seen[r.RequestID] || len(r.Payload) != 20+int(r.RequestID) {
			t.Fatalf("interleaved/corrupt frame %#v", r)
		}
		seen[r.RequestID] = true
	}
	for range count {
		if e := <-sendDone; e != nil {
			t.Fatal(e)
		}
	}
}

func TestIndependentReadProgressAndCanceledQueuedSend(t *testing.T) {
	a, b := net.Pipe()
	gate := newGatedConn(a)
	tr, _ := New(gate)
	peer, _ := New(b)
	defer peer.Close()
	first := make(chan error, 1)
	go func() {
		first <- tr.Send(context.Background(), &ezenki.Request{RequestID: 1, Payload: make([]byte, 64)})
	}()
	select {
	case <-gate.entered:
	case <-time.After(time.Second):
		t.Fatal("write did not start")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if e := tr.Send(ctx, &ezenki.Ping{}); !errors.Is(e, context.Canceled) {
		t.Fatalf("queued Send: %v", e)
	}
	received := make(chan error, 1)
	go func() {
		received <- peer.Send(context.Background(), &ezenki.Ping{HasID: true, ID: 9})
	}()
	got := make(chan ezenki.Frame, 1)
	gotErr := make(chan error, 1)
	go func() { f, e := tr.Receive(context.Background()); got <- f; gotErr <- e }()
	select {
	case e := <-received:
		if e != nil {
			t.Fatal(e)
		}
	case <-time.After(time.Second):
		t.Fatal("receive blocked behind write")
	}
	select {
	case f := <-got:
		if e := <-gotErr; e != nil {
			t.Fatal(e)
		} else if f.(*ezenki.Ping).ID != 9 {
			t.Fatalf("frame %#v", f)
		}
	case <-time.After(time.Second):
		t.Fatal("inbound frame blocked")
	}
	close(gate.release)
	go func() {
		_, e := peer.Receive(context.Background())
		if e != nil {
			t.Error(e)
		}
	}()
	select {
	case e := <-first:
		if e != nil {
			t.Fatal(e)
		}
	case <-time.After(time.Second):
		t.Fatal("first Send did not resume")
	}
	_ = tr.Close()
}

func TestZeroProgressWriteIsTerminal(t *testing.T) {
	a, b := net.Pipe()
	tr, _ := New(zeroWriteConn{a})
	defer b.Close()
	if e := tr.Send(context.Background(), &ezenki.Ping{}); e == nil {
		t.Fatal("zero write succeeded")
	}
	if _, e := tr.Receive(context.Background()); e == nil {
		t.Fatal("zero write did not terminate transport")
	}
}

func TestSocketFailuresAreTerminalAndPreserveCauses(t *testing.T) {
	readErr := errors.New("injected read failure")
	a, b := net.Pipe()
	tr, _ := New(errorConn{Conn: a, readErr: readErr})
	defer b.Close()
	if _, e := tr.Receive(context.Background()); !errors.Is(e, readErr) {
		t.Fatalf("read cause: %v", e)
	}
	if _, e := tr.Receive(context.Background()); e == nil {
		t.Fatal("read failure left transport open")
	}
	writeErr := errors.New("injected write failure")
	c, d := net.Pipe()
	tw, _ := New(errorConn{Conn: c, writeErr: writeErr})
	defer d.Close()
	if e := tw.Send(context.Background(), &ezenki.Ping{}); !errors.Is(e, writeErr) {
		t.Fatalf("write cause: %v", e)
	}
	if e := tw.Send(context.Background(), &ezenki.Ping{}); e == nil {
		t.Fatal("write failure left transport open")
	}
}

func TestOversizedSendIsRejectedWithoutWriting(t *testing.T) {
	a, b := net.Pipe()
	tr, _ := New(a)
	peer, _ := New(b)
	defer tr.Close()
	defer peer.Close()
	if e := tr.Send(context.Background(), &ezenki.Request{Payload: make([]byte, 65536)}); !errors.Is(e, ezenki.ErrAPI) {
		t.Fatalf("oversize: %v", e)
	}
	done := make(chan error, 1)
	go func() { done <- tr.Send(context.Background(), &ezenki.Ping{HasID: true, ID: 8}) }()
	f, e := peer.Receive(context.Background())
	if e != nil || f.(*ezenki.Ping).ID != 8 {
		t.Fatalf("valid frame after oversize: %#v %v", f, e)
	}
	if e = <-done; e != nil {
		t.Fatal(e)
	}
}

func TestRemoteCloseIsFinalAndConcurrentReceivesStayWhole(t *testing.T) {
	a, b := net.Pipe()
	tr, _ := New(a)
	peer, _ := New(b)
	defer peer.Close()
	var wg sync.WaitGroup
	results := make(chan ezenki.Frame, 2)
	errs := make(chan error, 2)
	for range 2 {
		wg.Add(1)
		go func() { defer wg.Done(); f, e := tr.Receive(context.Background()); results <- f; errs <- e }()
	}
	for _, id := range []uint16{3, 9} {
		if e := peer.Send(context.Background(), &ezenki.Ping{HasID: true, ID: id}); e != nil {
			t.Fatal(e)
		}
	}
	wg.Wait()
	close(results)
	close(errs)
	got := map[uint16]bool{}
	for f := range results {
		if f == nil {
			t.Fatal("nil frame")
		}
		got[f.(*ezenki.Ping).ID] = true
	}
	for e := range errs {
		if e != nil {
			t.Fatal(e)
		}
	}
	if len(got) != 2 {
		t.Fatalf("frames %#v", got)
	}
	closePeer := make(chan error, 1)
	go func() { closePeer <- peer.Send(context.Background(), &ezenki.Close{Code: 0}) }()
	f, e := tr.Receive(context.Background())
	if e != nil {
		t.Fatal(e)
	}
	if _, ok := f.(*ezenki.Close); !ok {
		t.Fatalf("remote close %T", f)
	}
	if e = <-closePeer; e != nil {
		t.Fatal(e)
	}
	if _, e = tr.Receive(context.Background()); e == nil {
		t.Fatal("frame after remote Close accepted")
	}
	if e = tr.Send(context.Background(), &ezenki.Ping{}); e == nil {
		t.Fatal("Send after remote Close succeeded")
	}
}

func TestMalformedThenValidLookingBytesRemainTerminal(t *testing.T) {
	a, b := net.Pipe()
	tr, _ := New(a)
	defer b.Close()
	done := make(chan error, 1)
	go func() { _, e := tr.Receive(context.Background()); done <- e }()
	_, _ = b.Write([]byte{0x49, 0x70})
	select {
	case e := <-done:
		var pe *ezenki.ProtocolError
		if !errors.As(e, &pe) {
			t.Fatalf("%v", e)
		}
	case <-time.After(time.Second):
		t.Fatal("decoder scanned after malformed header")
	}
	if _, e := tr.Receive(context.Background()); e == nil {
		t.Fatal("transport continued after malformed header")
	}
}

func TestRemoteCloseInterruptsBlockedWriter(t *testing.T) {
	a, b := net.Pipe()
	tr, _ := New(a)
	defer b.Close()
	send := make(chan error, 1)
	go func() {
		send <- tr.Send(context.Background(), &ezenki.Request{RequestID: 1, Payload: make([]byte, 1024)})
	}()
	read := make(chan ezenki.Frame, 1)
	readErr := make(chan error, 1)
	go func() { f, e := tr.Receive(context.Background()); read <- f; readErr <- e }()
	if _, e := b.Write([]byte{0x60, 0, 0, 0}); e != nil {
		t.Fatal(e)
	}
	select {
	case f := <-read:
		if e := <-readErr; e != nil {
			t.Fatal(e)
		}
		if _, ok := f.(*ezenki.Close); !ok {
			t.Fatalf("%T", f)
		}
	case <-time.After(time.Second):
		t.Fatal("remote Close waited for blocked writer")
	}
	select {
	case <-send:
	case <-time.After(time.Second):
		t.Fatal("blocked writer did not stop")
	}
}

func TestMalformedFrameTerminates(t *testing.T) {
	a, b := net.Pipe()
	tr, _ := New(a)
	defer b.Close()
	done := make(chan error, 1)
	go func() { _, e := tr.Receive(context.Background()); done <- e }()
	_, _ = b.Write([]byte{0x90, 0x70})
	select {
	case err := <-done:
		var pe *ezenki.ProtocolError
		if !errors.As(err, &pe) {
			t.Fatalf("%v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("receive hung")
	}
	if _, err := tr.Receive(context.Background()); err == nil {
		t.Fatal("transport remained open")
	}
}
func TestCancellationDuringReadClosesConnection(t *testing.T) {
	a, b := net.Pipe()
	tr, _ := New(a)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { _, e := tr.Receive(ctx); done <- e }()
	cancel()
	select {
	case e := <-done:
		if !errors.Is(e, context.Canceled) {
			t.Fatalf("%v", e)
		}
	case <-time.After(time.Second):
		t.Fatal("Receive stayed blocked")
	}
	_ = b.SetReadDeadline(time.Now().Add(time.Second))
	if _, e := b.Read(make([]byte, 1)); e == nil {
		t.Fatal("connection not closed")
	}
}

func TestCompletedIOContextsCannotCloseTransportLater(t *testing.T) {
	a, b := net.Pipe()
	left, _ := New(a)
	right, _ := New(b)
	defer left.Close()
	defer right.Close()
	for i := 0; i < 64; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		sent := make(chan error, 1)
		go func(i int) { sent <- left.Send(ctx, &ezenki.Ping{HasID: true, ID: uint16(i)}) }(i)
		f, e := right.Receive(context.Background())
		if e != nil || f.(*ezenki.Ping).ID != uint16(i) {
			t.Fatalf("receive %d: %#v %v", i, f, e)
		}
		if e = <-sent; e != nil {
			t.Fatal(e)
		}
		cancel()
	}
	for i := 0; i < 64; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		sent := make(chan error, 1)
		go func(i int) { sent <- right.Send(context.Background(), &ezenki.Pong{HasID: true, ID: uint16(i)}) }(i)
		f, e := left.Receive(ctx)
		if e != nil || f.(*ezenki.Pong).ID != uint16(i) {
			t.Fatalf("receive %d: %#v %v", i, f, e)
		}
		cancel()
		if e = <-sent; e != nil {
			t.Fatal(e)
		}
	}
}

func TestReadDeadlineDuringActiveFrameClosesTransport(t *testing.T) {
	a, b := net.Pipe()
	tr, _ := New(a)
	defer b.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, e := tr.Receive(ctx); !errors.Is(e, context.DeadlineExceeded) {
		t.Fatalf("Receive error %v", e)
	}
	if e := tr.Send(context.Background(), &ezenki.Ping{}); e == nil {
		t.Fatal("deadline left transport open")
	}
}

func TestCancellationDuringPartialWriteReturnsContextError(t *testing.T) {
	a, b := net.Pipe()
	gate := newGatedConn(a)
	tr, _ := New(gate)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- tr.Send(ctx, &ezenki.Request{RequestID: 1, Payload: make([]byte, 32)}) }()
	select {
	case <-gate.entered:
	case <-time.After(time.Second):
		t.Fatal("write did not begin")
	}
	cancel()
	select {
	case e := <-done:
		if !errors.Is(e, context.Canceled) {
			t.Fatalf("Send error %v", e)
		}
	case <-time.After(time.Second):
		t.Fatal("canceled Send stayed blocked")
	}
	if e := tr.Send(context.Background(), &ezenki.Ping{}); e == nil {
		t.Fatal("transport usable after partial cancellation")
	}
	_ = b.Close()
}

func TestCancellationAfterPartialHeaderClosesConnection(t *testing.T) {
	a, b := net.Pipe()
	tr, _ := New(a)
	done := make(chan error, 1)
	ctx, cancel := context.WithCancel(context.Background())
	go func() { _, e := tr.Receive(ctx); done <- e }()
	if _, e := b.Write([]byte{0x10}); e != nil {
		t.Fatal(e)
	}
	cancel()
	select {
	case e := <-done:
		if !errors.Is(e, context.Canceled) {
			t.Fatalf("Receive error %v", e)
		}
	case <-time.After(time.Second):
		t.Fatal("partial Receive stayed blocked")
	}
	_ = b.SetReadDeadline(time.Now().Add(time.Second))
	if _, e := b.Read(make([]byte, 1)); e == nil {
		t.Fatal("partial transport still open")
	}
}

func TestCloseUnblocksActiveAndQueuedReceives(t *testing.T) {
	a, b := net.Pipe()
	tr, _ := New(a)
	defer b.Close()
	active := make(chan error, 1)
	queued := make(chan error, 1)
	go func() { _, e := tr.Receive(context.Background()); active <- e }()
	time.Sleep(5 * time.Millisecond)
	go func() { _, e := tr.Receive(context.Background()); queued <- e }()
	time.Sleep(5 * time.Millisecond)
	_ = tr.Close()
	for name, ch := range map[string]<-chan error{"active": active, "queued": queued} {
		select {
		case e := <-ch:
			if e == nil {
				t.Fatalf("%s Receive returned no error", name)
			}
		case <-time.After(time.Second):
			t.Fatalf("%s Receive remained blocked", name)
		}
	}
}

func TestLocalCloseUnblocksActiveAndQueuedSends(t *testing.T) {
	a, b := net.Pipe()
	gate := newGatedConn(a)
	tr, _ := New(gate)
	defer b.Close()
	active := make(chan error, 1)
	queued := make(chan error, 1)
	go func() { active <- tr.Send(context.Background(), &ezenki.Request{Payload: make([]byte, 100)}) }()
	<-gate.entered
	go func() { queued <- tr.Send(context.Background(), &ezenki.Ping{}) }()
	time.Sleep(5 * time.Millisecond)
	_ = tr.Close()
	for name, ch := range map[string]<-chan error{"active": active, "queued": queued} {
		select {
		case <-ch:
		case <-time.After(time.Second):
			t.Fatalf("%s Send remained blocked", name)
		}
	}
}

func TestRemoteTCPHalfCloseIsTerminal(t *testing.T) {
	ln, e := net.Listen("tcp", "127.0.0.1:0")
	if e != nil {
		t.Fatal(e)
	}
	defer ln.Close()
	accepted := make(chan *net.TCPConn, 1)
	go func() { c, _ := ln.Accept(); accepted <- c.(*net.TCPConn) }()
	client, e := net.Dial("tcp", ln.Addr().String())
	if e != nil {
		t.Fatal(e)
	}
	tr, _ := New(client)
	server := <-accepted
	if e = server.CloseWrite(); e != nil {
		t.Fatal(e)
	}
	_ = server.Close()
	if _, e = tr.Receive(context.Background()); e == nil {
		t.Fatal("half-close was not terminal")
	}
	if e = tr.Send(context.Background(), &ezenki.Ping{}); e == nil {
		t.Fatal("transport remained usable after half-close")
	}
}

func TestCloseFrameIsFinal(t *testing.T) {
	a, b := net.Pipe()
	tr, _ := New(a)
	peer, _ := New(b)
	readDone := make(chan error, 1)
	go func() {
		_, err := tr.Receive(context.Background())
		readDone <- err
	}()
	done := make(chan error, 1)
	go func() { done <- tr.Send(context.Background(), &ezenki.Close{Code: 0}) }()
	f, e := peer.Receive(context.Background())
	if e != nil {
		t.Fatal(e)
	}
	if _, ok := f.(*ezenki.Close); !ok {
		t.Fatalf("%T", f)
	}
	if e = <-done; e != nil {
		t.Fatal(e)
	}
	select {
	case err := <-readDone:
		if err == nil {
			t.Fatal("pending receive succeeded after local Close")
		}
	case <-time.After(time.Second):
		t.Fatal("local Close did not unblock Receive")
	}
	if e = tr.Send(context.Background(), &ezenki.Ping{}); e == nil {
		t.Fatal("send succeeded after Close")
	}
	_ = tr.Close()
}
func TestTCPAndUnixSockets(t *testing.T) {
	for _, network := range []string{"tcp", "unix"} {
		t.Run(network, func(t *testing.T) {
			address := "127.0.0.1:0"
			if network == "unix" {
				address = t.TempDir() + "/ezenki.sock"
			}
			ln, e := net.Listen(network, address)
			if e != nil {
				t.Skipf("listen: %v", e)
			}
			defer ln.Close()
			server := make(chan error, 1)
			go func() {
				c, e := ln.Accept()
				if e != nil {
					server <- e
					return
				}
				tr, _ := New(c)
				f, e := tr.Receive(context.Background())
				if e == nil {
					e = tr.Send(context.Background(), f)
				}
				server <- e
				tr.Close()
			}()
			c, e := net.Dial(network, ln.Addr().String())
			if e != nil {
				t.Fatal(e)
			}
			tr, _ := New(c)
			go tr.Send(context.Background(), &ezenki.Ping{HasID: true, ID: 11})
			f, e := tr.Receive(context.Background())
			if e != nil || f.(*ezenki.Ping).ID != 11 {
				t.Fatalf("frame=%#v err=%v", f, e)
			}
			tr.Close()
			if e = <-server; e != nil {
				t.Fatal(e)
			}
		})
	}
}
