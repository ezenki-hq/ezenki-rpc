package tcp

import (
	"errors"
	"net"
	"sync"
	"time"
)

type nilConnMap map[string]struct{}

func (nilConnMap) Read([]byte) (int, error)         { return 0, errors.New("nil connection") }
func (nilConnMap) Write([]byte) (int, error)        { return 0, errors.New("nil connection") }
func (nilConnMap) Close() error                     { return nil }
func (nilConnMap) LocalAddr() net.Addr              { return nil }
func (nilConnMap) RemoteAddr() net.Addr             { return nil }
func (nilConnMap) SetDeadline(time.Time) error      { return nil }
func (nilConnMap) SetReadDeadline(time.Time) error  { return nil }
func (nilConnMap) SetWriteDeadline(time.Time) error { return nil }

type limitedConn struct {
	net.Conn
	readLimit, writeLimit int
}

func (c *limitedConn) Read(p []byte) (int, error) {
	if c.readLimit > 0 && len(p) > c.readLimit {
		p = p[:c.readLimit]
	}
	return c.Conn.Read(p)
}
func (c *limitedConn) Write(p []byte) (int, error) {
	if c.writeLimit > 0 && len(p) > c.writeLimit {
		p = p[:c.writeLimit]
	}
	return c.Conn.Write(p)
}

type zeroWriteConn struct{ net.Conn }

func (c zeroWriteConn) Write([]byte) (int, error) { return 0, nil }

type errorConn struct {
	net.Conn
	readErr, writeErr error
}

type countingCloseConn struct {
	net.Conn
	mu     sync.Mutex
	closes int
}

func (c *countingCloseConn) Close() error {
	c.mu.Lock()
	c.closes++
	c.mu.Unlock()
	return c.Conn.Close()
}

func (c errorConn) Read(p []byte) (int, error) {
	if c.readErr != nil {
		return 0, c.readErr
	}
	return c.Conn.Read(p)
}
func (c errorConn) Write(p []byte) (int, error) {
	if c.writeErr != nil {
		return 0, c.writeErr
	}
	return c.Conn.Write(p)
}

type gatedConn struct {
	net.Conn
	entered chan struct{}
	release chan struct{}
	done    chan struct{}
	once    sync.Once
}

func newGatedConn(c net.Conn) *gatedConn {
	return &gatedConn{Conn: c, entered: make(chan struct{}), release: make(chan struct{}), done: make(chan struct{})}
}
func (c *gatedConn) Write(p []byte) (int, error) {
	c.once.Do(func() { close(c.entered) })
	select {
	case <-c.release:
		return c.Conn.Write(p)
	case <-c.done:
		return 0, net.ErrClosed
	}
}
func (c *gatedConn) Close() error {
	select {
	case <-c.done:
	default:
		close(c.done)
	}
	return c.Conn.Close()
}
