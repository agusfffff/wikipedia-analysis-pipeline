package mesh

import (
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// blockingConn stubs a peer connection that answers the mesh handshake with
// a scripted HELLO and then parks every Write until the connection is
// closed, so the mesh writer goroutine stays blocked mid-write and the
// outgoing queue fills deterministically.
type blockingConn struct {
	net.Conn
	mu           sync.Mutex
	script       []byte
	off          int
	writes       atomic.Int64
	closeCh      chan struct{}
	closeOnce    sync.Once
	writeOnce    sync.Once
	writeStarted chan struct{}
}

func newBlockingConn(script []byte) *blockingConn {
	return &blockingConn{
		script:       script,
		closeCh:      make(chan struct{}),
		writeStarted: make(chan struct{}),
	}
}

func (c *blockingConn) Read(p []byte) (int, error) {
	c.mu.Lock()
	if c.off < len(c.script) {
		n := copy(p, c.script[c.off:])
		c.off += n
		c.mu.Unlock()
		return n, nil
	}
	c.mu.Unlock()
	<-c.closeCh
	return 0, io.ErrClosedPipe
}

// The first Write is the mesh handshake HELLO and goes out; every later
// Write belongs to the session writer and blocks until close.
func (c *blockingConn) Write(p []byte) (int, error) {
	if c.writes.Add(1) == 1 {
		return len(p), nil
	}
	c.writeOnce.Do(func() { close(c.writeStarted) })
	<-c.closeCh
	return 0, io.ErrClosedPipe
}

func (c *blockingConn) Close() error {
	c.closeOnce.Do(func() { close(c.closeCh) })
	return nil
}

func (c *blockingConn) LocalAddr() net.Addr              { return &net.TCPAddr{} }
func (c *blockingConn) RemoteAddr() net.Addr             { return &net.TCPAddr{} }
func (c *blockingConn) SetDeadline(time.Time) error      { return nil }
func (c *blockingConn) SetReadDeadline(time.Time) error  { return nil }
func (c *blockingConn) SetWriteDeadline(time.Time) error { return nil }
