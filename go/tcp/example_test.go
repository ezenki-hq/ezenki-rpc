package tcp

import (
	"context"
	"fmt"
	"net"

	ezenki "github.com/ezenki-hq/ezenki-rpc/go"
)

func ExampleNew() {
	clientConn, serverConn := net.Pipe()
	clientTransport, _ := New(clientConn)
	serverTransport, _ := New(serverConn)
	server, _ := ezenki.NewSession(serverTransport, ezenki.SessionConfig{HandleRequest: func(r *ezenki.IncomingRequest) {
		_ = r.Reply(r.Context(), append([]byte("reply:"), r.Payload()...))
	}})
	client, _ := ezenki.NewSession(clientTransport, ezenki.SessionConfig{})
	_ = server.Initiate(context.Background())
	_ = client.Initiate(context.Background())
	reply, err := client.Call(context.Background(), []byte("hello"))
	if err != nil {
		panic(err)
	}
	fmt.Println(string(reply))
	_ = client.Close(context.Background(), ezenki.Close{Code: 0})
	<-server.Done()
	// Output: reply:hello
}
