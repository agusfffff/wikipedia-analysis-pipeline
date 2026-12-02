package testutils

import "net"

// StubAcceptListener hands a BlockingConn to the first accepted connection.
type StubAcceptListener struct {
	net.Listener
	Conn *BlockingConn
}

func (l *StubAcceptListener) Accept() (net.Conn, error) {
	raw, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	raw.Close()
	return l.Conn, nil
}
