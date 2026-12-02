package testutils

import (
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"tp-wikimedia/watchdog/mesh"
	"tp-wikimedia/watchdog/protocol"
)

const (
	MeshTestDeadline  = 3 * time.Second
	MeshNoEventWindow = 200 * time.Millisecond
)

func MeshTestConfig() mesh.MeshConfig {
	return mesh.MeshConfig{
		ReconnectInterval: 20 * time.Millisecond,
		KeepAlive:         50 * time.Millisecond,
		HandshakeTimeout:  500 * time.Millisecond,
	}
}

// ListenMeshTCP binds addr retrying, so a restarted mesh can reuse its
// previous port once the old listener is closed.
func ListenMeshTCP(t *testing.T, addr string) net.Listener {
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

func NextMeshEvent(t *testing.T, ch <-chan mesh.ConnectivityEvent) mesh.ConnectivityEvent {
	t.Helper()
	select {
	case ev, ok := <-ch:
		if !ok {
			t.Fatal("events channel closed")
		}
		return ev
	case <-time.After(MeshTestDeadline):
		t.Fatal("timed out waiting for mesh event")
		return mesh.ConnectivityEvent{}
	}
}

func ExpectNoMeshEvent(t *testing.T, ch <-chan mesh.ConnectivityEvent) {
	t.Helper()
	select {
	case ev, ok := <-ch:
		if ok {
			t.Fatalf("unexpected event %+v", ev)
		}
		t.Fatal("events channel closed")
	case <-time.After(MeshNoEventWindow):
	}
}

func NextMeshControl(t *testing.T, ch <-chan protocol.Control) protocol.Control {
	t.Helper()
	select {
	case msg, ok := <-ch:
		if !ok {
			t.Fatal("controls channel closed")
		}
		return msg
	case <-time.After(MeshTestDeadline):
		t.Fatal("timed out waiting for mesh control")
		return protocol.Control{}
	}
}

func RawDial(t *testing.T, addr string) net.Conn {
	t.Helper()
	conn, err := net.Dial("tcp4", addr)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	t.Cleanup(func() { conn.Close() })
	return conn
}

// RawHandshake completes the mesh HELLO exchange over conn pretending to be
// rawID with the given generation, and returns the mesh's own hello.
func RawHandshake(t *testing.T, conn net.Conn, rawID int, generation uint64) protocol.Hello {
	t.Helper()
	if err := conn.SetDeadline(time.Now().Add(MeshTestDeadline)); err != nil {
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

// SendRawHello writes a hello and nothing else, for rejection assertions.
func SendRawHello(t *testing.T, conn net.Conn, fromID int, generation uint64) {
	t.Helper()
	if err := conn.SetDeadline(time.Now().Add(MeshTestDeadline)); err != nil {
		t.Fatalf("set deadline: %v", err)
	}
	hello := protocol.Hello{FromID: uint32(fromID), Generation: generation}
	if err := protocol.WriteFrame(conn, protocol.EncodeHello(hello)); err != nil {
		t.Fatalf("write hello: %v", err)
	}
}

// ExpectRejectClose asserts the mesh closes conn after answering the
// bilateral hello: the first frame may be its hello, the next read must be
// an EOF since the mesh writes its hello before validating direction.
func ExpectRejectClose(t *testing.T, conn net.Conn) {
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

func WriteRawControl(t *testing.T, conn net.Conn, msg protocol.Control) {
	t.Helper()
	if err := conn.SetDeadline(time.Now().Add(MeshTestDeadline)); err != nil {
		t.Fatalf("set deadline: %v", err)
	}
	if err := protocol.WriteFrame(conn, protocol.EncodeControl(msg)); err != nil {
		t.Fatalf("write control: %v", err)
	}
}

func ReadRawControl(t *testing.T, conn net.Conn) protocol.Control {
	t.Helper()
	if err := conn.SetDeadline(time.Now().Add(MeshTestDeadline)); err != nil {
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

func AssertMeshControl(t *testing.T, got, want protocol.Control) {
	t.Helper()
	if got != want {
		t.Fatalf("control = %+v, want %+v", got, want)
	}
}
