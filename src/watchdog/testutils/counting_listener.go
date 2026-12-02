package testutils

import (
	"net"
	"sync/atomic"
)

// CountingListener counts successful accepts to assert one connection per pair.
type CountingListener struct {
	net.Listener
	Accepts atomic.Int64
}

func (l *CountingListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err == nil {
		l.Accepts.Add(1)
	}
	return conn, err
}
