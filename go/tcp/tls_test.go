package tcp

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"math/big"
	"net"
	"testing"
	"time"

	ezenki "github.com/ezenki-hq/ezenki-rpc/go"
)

func TestTLSSessionOverAdoptedConnections(t *testing.T) {
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{SerialNumber: big.NewInt(1), NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, DNSNames: []string{"localhost"}}
	der, err := x509.CreateCertificate(rand.Reader, template, template, pub, key)
	if err != nil {
		t.Fatal(err)
	}
	cert := tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	serverDone := make(chan error, 1)
	go func() {
		raw, e := listener.Accept()
		if e != nil {
			serverDone <- e
			return
		}
		conn := tls.Server(raw, &tls.Config{Certificates: []tls.Certificate{cert}})
		if e = conn.Handshake(); e != nil {
			serverDone <- e
			return
		}
		tr, e := New(conn)
		if e != nil {
			serverDone <- e
			return
		}
		s, e := ezenki.NewSession(tr, ezenki.SessionConfig{HandleRequest: func(r *ezenki.IncomingRequest) { _ = r.Reply(r.Context(), r.Payload()) }})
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
		serverDone <- e
	}()
	raw, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	clientConn := tls.Client(raw, &tls.Config{InsecureSkipVerify: true}) // test certificate is intentionally self-signed.
	if err = clientConn.Handshake(); err != nil {
		t.Fatal(err)
	}
	tr, err := New(clientConn)
	if err != nil {
		t.Fatal(err)
	}
	s, err := ezenki.NewSession(tr, ezenki.SessionConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Initiate(context.Background()); err != nil {
		t.Fatal(err)
	}
	got, err := s.Call(context.Background(), []byte("tls"))
	if err != nil || string(got) != "tls" {
		t.Fatalf("reply %q, %v", got, err)
	}
	if err = s.Close(context.Background(), ezenki.Close{Code: 0}); err != nil {
		t.Fatal(err)
	}
	if err = <-serverDone; err != nil {
		t.Fatal(err)
	}
}
