package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"strings"
	"sync/atomic"
	"time"

	ezenki "github.com/ezenki-hq/ezenki-rpc/go"
	"github.com/ezenki-hq/ezenki-rpc/go/tcp"
)

var role = flag.String("role", "", "listen or connect")
var network = flag.String("network", "tcp", "tcp or unix")
var address = flag.String("address", "", "socket address")
var scenario = flag.String("scenario", "operations", "operations, session-cancel, close, or disconnect")
var terminator = flag.String("terminator", "listen", "listen or connect")
var injectMismatch = flag.Bool("inject-mismatch", false, "deliberately fail the first expected payload assertion")
var stdin = bufio.NewReader(os.Stdin)

func control(label string) error {
	fmt.Printf("EVENT %s\n", label)
	line, err := stdin.ReadString('\n')
	if err != nil {
		return err
	}
	if strings.TrimSpace(line) != "GO "+label {
		return fmt.Errorf("unexpected control %q", line)
	}
	return nil
}

func main() {
	flag.Parse()
	if *role != "listen" && *role != "connect" {
		fail("invalid role")
	}
	var conn net.Conn
	var err error
	if *role == "listen" {
		ln, e := net.Listen(*network, *address)
		if e != nil {
			fail(e.Error())
		}
		defer ln.Close()
		if *network == "tcp" {
			*address = ln.Addr().String()
		}
		fmt.Printf("READY %s\n", *address)
		conn, err = ln.Accept()
	} else {
		conn, err = net.DialTimeout(*network, *address, 3*time.Second)
	}
	if err != nil {
		fail(err.Error())
	}
	transport, err := tcp.New(conn)
	if err != nil {
		fail(err.Error())
	}
	var session *ezenki.Session
	var notified atomic.Bool
	var notifyWake = make(chan struct{}, 1)
	var sessionCancelGate atomic.Bool
	if *scenario == "session-cancel" || *scenario == "concurrent-cancel" {
		sessionCancelGate.Store(true)
	}
	owned := &gatedTransport{Transport: transport, sessionCancelGate: &sessionCancelGate}
	session, err = ezenki.NewSession(owned, ezenki.SessionConfig{CancelRetryInterval: 20 * time.Millisecond, HandleRequest: func(r *ezenki.IncomingRequest) {
		p := r.Payload()
		switch {
		case r.NoReplyOrStreams():
			if string(p) == "notify:seen" {
				notified.Store(true)
				select {
				case notifyWake <- struct{}{}:
				default:
				}
			}
		case strings.HasPrefix(string(p), "cancel-request:"):
			_ = r.Cancel(r.Context())
		case strings.HasPrefix(string(p), "error:"):
			_ = r.ReplyError(r.Context(), p[len("error:"):])
		case strings.HasPrefix(string(p), "upload:"):
			var data []byte
			ended := map[uint16]bool{}
			for !ended[0] || !ended[1] {
				c, e := r.ReceiveStream(r.Context())
				if e != nil {
					return
				}
				data = append(data, c.Payload...)
				if c.End {
					ended[c.StreamID] = true
				}
			}
			_ = r.Reply(r.Context(), data)
		case string(p) == "max-stream":
			chunk, e := r.ReceiveStream(r.Context())
			if e == nil {
				_ = r.Reply(r.Context(), chunk.Payload)
			}
		case strings.HasPrefix(string(p), "stream-cancel:"):
			for {
				c, e := r.ReceiveStream(r.Context())
				if e != nil {
					return
				}
				if c.StreamID == 0 {
					break
				}
			}
			if e := r.CancelStream(r.Context(), 0); e != nil {
				fmt.Fprintln(os.Stderr, "CancelStream:", e)
				return
			}
			id := uint16(0xcafe)
			if e := session.Ping(r.Context(), &id); e != nil {
				fmt.Fprintln(os.Stderr, "cancellation barrier Ping:", e, "session:", session.Err())
				return
			}
			if e := r.Reply(r.Context(), []byte("kept")); e != nil {
				fmt.Fprintln(os.Stderr, "post-cancel Reply:", e, "session:", session.Err())
			}
		case strings.HasPrefix(string(p), "nested:"):
			ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
			defer cancel()
			got, e := session.Call(ctx, append([]byte("echo:"), p[len("nested:"):]...))
			if e == nil {
				_ = r.Reply(r.Context(), got)
			}
		case string(p) == "hold":
			<-r.Context().Done()
		default:
			if strings.HasPrefix(string(p), "echo:") {
				p = p[len("echo:"):]
			}
			if e := r.Reply(r.Context(), p); e != nil {
				fmt.Fprintln(os.Stderr, "echo Reply failed:", e, "request:", r.ID())
			}
		}
	}})
	if err != nil {
		fail(err.Error())
	}
	if err = session.Initiate(context.Background()); err != nil {
		fail(err.Error())
	}
	if err = control("session-ready"); err != nil {
		fail(err.Error())
	}
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	switch *scenario {
	case "operations":
		runOperations(ctx, session, &notified, notifyWake, *injectMismatch && *role == "connect")
	case "session-cancel", "concurrent-cancel":
		hold, e := session.StartRequest(ctx, []byte("hold"))
		if e != nil {
			fail(e.Error())
		}
		if err = session.Cancel(ctx); err != nil {
			fail(err.Error())
		}
		if err = control("cancels-acked"); err != nil {
			fail(err.Error())
		}
		barrierID := uint16(0xcafe)
		if err = session.Ping(ctx, &barrierID); err != nil {
			fail(fmt.Sprintf("session cancellation ordering barrier: %v", err))
		}
		if _, e = hold.WaitReply(ctx); !errors.Is(e, ezenki.ErrCancelled) {
			fail(fmt.Sprintf("held request after cancellation: %v", e))
		}
		post, e := session.StartRequest(ctx, []byte("echo:after-cancel"))
		if e != nil {
			fail(e.Error())
		}
		got, e := post.WaitReply(ctx)
		if e != nil || string(got) != "after-cancel" {
			fail(fmt.Sprintf("post cancel reply=%q err=%v", got, e))
		}
		if err = control("post-cancel-verified"); err != nil {
			fail(err.Error())
		}
		if err = session.Cancel(ctx); err != nil {
			fail(fmt.Sprintf("second session cancellation: %v", err))
		}
	case "close":
		hold, e := session.StartRequest(ctx, []byte("hold"))
		if e != nil {
			fail(e.Error())
		}
		if err = control("termination-armed"); err != nil {
			fail(err.Error())
		}
		if *role == *terminator {
			closePayload := make([]byte, 65535)
			for i := range closePayload {
				closePayload[i] = byte(i)
			}
			err = session.Close(ctx, ezenki.Close{Code: 2, Error: true, Payload: closePayload})
			if err != nil {
				fail(err.Error())
			}
		} else {
			select {
			case <-session.Done():
			case <-ctx.Done():
				fail("close was not observed")
			}
			var ce *ezenki.SessionClosedError
			if !errors.As(session.Err(), &ce) || len(ce.Close.Payload) != 65535 || ce.Close.Payload[0] != 0 || ce.Close.Payload[65534] != byte(65534%256) {
				fail(fmt.Sprintf("unexpected close: %#v", session.Err()))
			}
			if _, e := hold.WaitReply(ctx); e == nil {
				fail("pending Request survived Close")
			}
		}
	case "disconnect":
		hold, e := session.StartRequest(ctx, []byte("hold"))
		if e != nil {
			fail(e.Error())
		}
		if err = control("termination-armed"); err != nil {
			fail(err.Error())
		}
		if *role == *terminator {
			_ = transport.Close()
		} else {
			select {
			case <-session.Done():
			case <-ctx.Done():
				fail("disconnect was not observed")
			}
			if session.Err() == nil {
				fail("disconnect had no error")
			}
			if _, e := hold.WaitReply(ctx); e == nil {
				fail("pending Request survived disconnect")
			}
		}
	case "oversize":
		if _, e := session.Call(ctx, make([]byte, 65536)); e == nil {
			fail("oversized admitted Request succeeded")
		}
		if session.Err() == nil {
			select {
			case <-session.Done():
			case <-ctx.Done():
				fail("oversized send did not terminate Session")
			}
		}
	default:
		fail("unknown scenario")
	}
	if *scenario != "close" && *scenario != "disconnect" {
		if err := control("scenario-done"); err != nil {
			fail(err.Error())
		}
	}
	fmt.Printf("PASS %s\n", *scenario)
	if *scenario != "close" && *scenario != "disconnect" {
		_ = transport.Close()
	}
}

type gatedTransport struct {
	ezenki.Transport
	sessionCancelGate *atomic.Bool
}

func (t *gatedTransport) Send(ctx context.Context, frame ezenki.Frame) error {
	if cancel, ok := frame.(*ezenki.Cancel); ok {
		if _, session := cancel.Target.(*ezenki.SessionTarget); session && t.sessionCancelGate.CompareAndSwap(true, false) {
			if err := control("cancels-armed"); err != nil {
				return err
			}
		}
	}
	return t.Transport.Send(ctx, frame)
}

func runOperations(ctx context.Context, s *ezenki.Session, notified *atomic.Bool, notifyWake <-chan struct{}, mismatch bool) {
	first, err := s.StartRequest(ctx, []byte("echo:zero"))
	if err != nil {
		fail(err.Error())
	}
	if first.ID() != 0 {
		fail(fmt.Sprintf("first request ID was %d, want 0", first.ID()))
	}
	if err = control("requests-armed"); err != nil {
		fail(err.Error())
	}
	want := "zero"
	if mismatch {
		want = "deliberate mismatch"
	}
	if got, e := first.WaitReply(ctx); e != nil || string(got) != want {
		fail(fmt.Sprintf("ID-0 echo reply=%q err=%v", got, e))
	}
	if got, e := s.Call(ctx, []byte("nested:roundtrip")); e != nil || string(got) != "roundtrip" {
		fail(fmt.Sprintf("nested reply=%q err=%v", got, e))
	}
	if _, e := s.Call(ctx, []byte("error:failure")); e == nil {
		fail("error Reply was successful")
	} else {
		var app *ezenki.ApplicationError
		if !errors.As(e, &app) || string(app.Payload) != "failure" {
			fail(fmt.Sprintf("error Reply payload: %v", e))
		}
	}
	if err = s.Notify(ctx, []byte("notify:seen")); err != nil {
		fail(err.Error())
	}
	select {
	case <-notifyWake:
	case <-ctx.Done():
		fail("notification timeout")
	}
	if !notified.Load() {
		fail("notification not observed")
	}
	up, err := s.StartRequest(ctx, []byte("upload:bytes"))
	if err != nil {
		fail(err.Error())
	}
	for i, p := range [][]byte{[]byte("AA"), []byte{}, []byte("BB"), []byte("CC")} {
		if err = up.SendStream(ctx, 0, i == 0, i == 3, p); err != nil {
			fail(err.Error())
		}
	}
	if err = up.SendStream(ctx, 1, true, true, []byte("DD")); err != nil {
		fail(err.Error())
	}
	if got, e := up.WaitReply(ctx); e != nil || string(got) != "AABBCCDD" {
		fail(fmt.Sprintf("stream reply=%q err=%v", got, e))
	}
	max := make([]byte, 65535)
	for i := range max {
		max[i] = byte(i)
	}
	if got, e := s.Call(ctx, max); e != nil || len(got) != len(max) {
		fail(fmt.Sprintf("maximum payload length=%d err=%v", len(got), e))
	}
	if got, e := s.Call(ctx, nil); e != nil || len(got) != 0 {
		fail(fmt.Sprintf("empty payload reply length=%d err=%v", len(got), e))
	}
	maxStream := make([]byte, 65535)
	for i := range maxStream {
		maxStream[i] = byte(i)
	}
	stream, err := s.StartRequest(ctx, []byte("max-stream"))
	if err != nil {
		fail(err.Error())
	}
	if err = stream.SendStream(ctx, 9, true, true, maxStream); err != nil {
		fail(err.Error())
	}
	if got, e := stream.WaitReply(ctx); e != nil || len(got) != len(maxStream) || got[65534] != maxStream[65534] {
		fail(fmt.Sprintf("maximum Stream/Reply length=%d err=%v", len(got), e))
	}
	for _, id := range []*uint16{nil, ptr(0), ptr(65535)} {
		if err = s.Ping(ctx, id); err != nil {
			fail(err.Error())
		}
	}
	if _, e := s.Call(ctx, []byte("cancel-request:now")); !errors.Is(e, ezenki.ErrCancelled) {
		fail(fmt.Sprintf("request cancel: %v; session: %v", e, s.Err()))
	}
	cs, err := s.StartRequest(ctx, []byte("stream-cancel:now"))
	if err != nil {
		fail(err.Error())
	}
	if err = cs.SendStream(ctx, 0, true, false, []byte("discard")); err != nil {
		fail(err.Error())
	}
	if err = cs.SendStream(ctx, 1, true, true, []byte("keep")); err != nil {
		fail(err.Error())
	}
	if got, e := cs.WaitReply(ctx); e != nil || string(got) != "kept" {
		fail(fmt.Sprintf("stream cancellation reply=%q err=%v", got, e))
	}
}
func ptr(v uint16) *uint16 { return &v }
func fail(s string)        { fmt.Fprintln(os.Stderr, s); os.Exit(1) }
