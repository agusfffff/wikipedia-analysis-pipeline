package mesh

import (
	"net"
	"sync/atomic"
)

// countingListener counts successful accepts to assert one connection per pair.
type countingListener struct {
	net.Listener
	accepts atomic.Int64
}

func (l *countingListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err == nil {
		l.accepts.Add(1)
	}
	return conn, err
}
