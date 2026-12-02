package mesh

import "net"

// stubAcceptListener hands blockingConn to the first accepted connection.
type stubAcceptListener struct {
	net.Listener
	conn *blockingConn
}

func (l *stubAcceptListener) Accept() (net.Conn, error) {
	raw, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	raw.Close()
	return l.conn, nil
}
