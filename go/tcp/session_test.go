package tcp

import (
	"context"
	"errors"
	ezenki "github.com/ezenki-hq/ezenki-rpc/go"
	"net"
	"testing"
	"time"
)

func TestSessionOverSocketBindings(t *testing.T) {
	for _, network := range []string{"tcp", "unix"} {
		t.Run(network, func(t *testing.T) {
			address := "127.0.0.1:0"
			if network == "unix" {
				address = t.TempDir() + "/session.sock"
			}
			ln, err := net.Listen(network, address)
			if err != nil {
				t.Skipf("listen: %v", err)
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
				s, e := ezenki.NewSession(tr, ezenki.SessionConfig{HandleRequest: func(r *ezenki.IncomingRequest) {
					if string(r.Payload()) == "cancel" {
						_ = r.Cancel(context.Background())
						return
					}
					if string(r.Payload()) == "upload" {
						var data []byte
						for {
							c, err := r.ReceiveStream(r.Context())
							if err != nil {
								return
							}
							data = append(data, c.Payload...)
							if c.End {
								break
							}
						}
						_ = r.Reply(r.Context(), data)
					} else {
						_ = r.Reply(r.Context(), r.Payload())
					}
				}})
				if e == nil {
					e = s.Initiate(context.Background())
				}
				if e == nil {
					select {
					case <-s.Done():
					case <-time.After(3 * time.Second):
						e = context.DeadlineExceeded
					}
				}
				server <- e
			}()
			c, err := net.Dial(network, ln.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			tr, _ := New(c)
			s, _ := ezenki.NewSession(tr, ezenki.SessionConfig{})
			if err = s.Initiate(context.Background()); err != nil {
				t.Fatal(err)
			}
			got, err := s.Call(context.Background(), []byte("hello"))
			if err != nil || string(got) != "hello" {
				t.Fatalf("reply %q, %v", got, err)
			}
			upload, err := s.StartRequest(context.Background(), []byte("upload"))
			if err != nil {
				t.Fatal(err)
			}
			if err = upload.SendStream(context.Background(), 3, true, false, []byte("one")); err != nil {
				t.Fatal(err)
			}
			if err = upload.SendStream(context.Background(), 3, false, true, []byte("two")); err != nil {
				t.Fatal(err)
			}
			if got, err = upload.WaitReply(context.Background()); err != nil || string(got) != "onetwo" {
				t.Fatalf("stream reply %q, %v", got, err)
			}
			if _, err = s.Call(context.Background(), []byte("cancel")); !errors.Is(err, ezenki.ErrCancelled) {
				t.Fatalf("cancel result: %v", err)
			}
			if err = s.Close(context.Background(), ezenki.Close{Code: 0}); err != nil {
				t.Fatal(err)
			}
			if err = <-server; err != nil {
				t.Fatal(err)
			}
		})
	}
}
