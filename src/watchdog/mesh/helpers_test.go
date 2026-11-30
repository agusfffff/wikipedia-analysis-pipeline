package mesh

import (
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"tp-wikimedia/watchdog/protocol"
)

const (
	meshTestDeadline  = 3 * time.Second
	meshNoEventWindow = 200 * time.Millisecond
)

func listenTCP(t *testing.T) *net.TCPListener {
	t.Helper()
	ln, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.ParseIP("127.0.0.1")})
	if err != nil {
		t.Fatalf("ListenTCP: %v", err)
	}
	t.Cleanup(func() { ln.Close() })
	return ln
}

func meshTestConfig() MeshConfig {
	return MeshConfig{
		ReconnectInterval: 20 * time.Millisecond,
		KeepAlive:         50 * time.Millisecond,
		HandshakeTimeout:  500 * time.Millisecond,
	}
}

// listenMeshTCP binds addr retrying, so a restarted mesh can reuse its
// previous port once the old listener is closed.
func listenMeshTCP(t *testing.T, addr string) net.Listener {
	t.Helper()
	for attempt := 0; attempt < 50; attempt++ {
		ln, err := net.Listen("tcp4", addr)
		if err == nil {
			t.Cleanup(func() { ln.Close() })
			return ln
		}
	}
	t.Fatalf("could not rebind %s", addr)
	return nil
}

func nextMeshEvent(t *testing.T, ch <-chan ConnectivityEvent) ConnectivityEvent {
	t.Helper()
	select {
	case ev, ok := <-ch:
		if !ok {
			t.Fatal("events channel closed")
		}
		return ev
	case <-time.After(meshTestDeadline):
		t.Fatal("timed out waiting for mesh event")
		return ConnectivityEvent{}
	}
}

func expectNoMeshEvent(t *testing.T, ch <-chan ConnectivityEvent) {
	t.Helper()
	select {
	case ev, ok := <-ch:
		if ok {
			t.Fatalf("unexpected event %+v", ev)
		}
		t.Fatal("events channel closed")
	case <-time.After(meshNoEventWindow):
	}
}

func nextMeshControl(t *testing.T, ch <-chan protocol.Control) protocol.Control {
	t.Helper()
	select {
	case msg, ok := <-ch:
		if !ok {
			t.Fatal("controls channel closed")
		}
		return msg
	case <-time.After(meshTestDeadline):
		t.Fatal("timed out waiting for mesh control")
		return protocol.Control{}
	}
}

func rawDial(t *testing.T, addr string) net.Conn {
	t.Helper()
	conn, err := net.Dial("tcp4", addr)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	t.Cleanup(func() { conn.Close() })
	return conn
}

// rawHandshake completes the mesh HELLO exchange over conn pretending to be
// rawID with the given generation, and returns the mesh's own hello.
func rawHandshake(t *testing.T, conn net.Conn, rawID int, generation uint64) protocol.Hello {
	t.Helper()
	if err := conn.SetDeadline(time.Now().Add(meshTestDeadline)); err != nil {
		t.Fatalf("set deadline: %v", err)
	}
	hello := protocol.Hello{FromID: uint32(rawID), Generation: generation}
	if err := protocol.WriteFrame(conn, protocol.EncodeHello(hello)); err != nil {
		t.Fatalf("write hello: %v", err)
	}
	payload, err := protocol.ReadFrame(conn)
	if err != nil {
		t.Fatalf("read mesh hello: %v", err)
	}
	got, err := protocol.DecodeHello(payload)
	if err != nil {
		t.Fatalf("decode mesh hello: %v", err)
	}
	return got
}

// sendRawHello writes a hello and nothing else, for rejection assertions.
func sendRawHello(t *testing.T, conn net.Conn, fromID int, generation uint64) {
	t.Helper()
	if err := conn.SetDeadline(time.Now().Add(meshTestDeadline)); err != nil {
		t.Fatalf("set deadline: %v", err)
	}
	hello := protocol.Hello{FromID: uint32(fromID), Generation: generation}
	if err := protocol.WriteFrame(conn, protocol.EncodeHello(hello)); err != nil {
		t.Fatalf("write hello: %v", err)
	}
}

// expectRejectClose asserts the mesh closes conn after answering the
// bilateral hello: the first frame may be its hello, the next read must be
// an EOF since the mesh writes its hello before validating direction.
func expectRejectClose(t *testing.T, conn net.Conn) {
	t.Helper()
	_, err := protocol.ReadFrame(conn)
	if err == nil {
		if _, err := protocol.ReadFrame(conn); !errors.Is(err, io.EOF) {
			t.Fatalf("second read err = %v, want EOF", err)
		}
		return
	}
	if !errors.Is(err, io.EOF) {
		t.Fatalf("first read err = %v, want hello or EOF", err)
	}
}

func writeRawControl(t *testing.T, conn net.Conn, msg protocol.Control) {
	t.Helper()
	if err := conn.SetDeadline(time.Now().Add(meshTestDeadline)); err != nil {
		t.Fatalf("set deadline: %v", err)
	}
	if err := protocol.WriteFrame(conn, protocol.EncodeControl(msg)); err != nil {
		t.Fatalf("write control: %v", err)
	}
}

func readRawControl(t *testing.T, conn net.Conn) protocol.Control {
	t.Helper()
	if err := conn.SetDeadline(time.Now().Add(meshTestDeadline)); err != nil {
		t.Fatalf("set deadline: %v", err)
	}
	payload, err := protocol.ReadFrame(conn)
	if err != nil {
		t.Fatalf("read control: %v", err)
	}
	msg, err := protocol.DecodeControl(payload)
	if err != nil {
		t.Fatalf("decode control: %v", err)
	}
	return msg
}

func assertMeshControl(t *testing.T, got, want protocol.Control) {
	t.Helper()
	if got != want {
		t.Fatalf("control = %+v, want %+v", got, want)
	}
}

// pipeSession builds a peerSession around a net.Pipe pair for direct install
// calls. The remote end stands in for the peer; both ends are closed on
// cleanup.
func pipeSession(t *testing.T, m *PeerMesh, peerID int, generation uint64) *peerSession {
	t.Helper()
	local, remote := net.Pipe()
	t.Cleanup(func() {
		local.Close()
		remote.Close()
	})
	return &peerSession{
		peerID:     peerID,
		generation: generation,
		conn:       local,
		outgoing:   make(chan protocol.Control, meshChannelCapacity),
		done:       make(chan struct{}),
		logger:     m.logger,
	}
}
