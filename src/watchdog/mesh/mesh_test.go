package mesh

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"tp-wikimedia/watchdog/internal/testutil"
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

type meshNode struct {
	m      *PeerMesh
	cancel context.CancelFunc
	runErr chan error
}

func startMesh(t *testing.T, id int, generation uint64, peers map[int]string,
	ln net.Listener, logger *slog.Logger) *meshNode {
	t.Helper()
	m := NewPeerMesh(id, generation, peers, ln, meshTestConfig(), logger)
	ctx, cancel := context.WithCancel(context.Background())
	runErr := make(chan error, 1)
	go func() { runErr <- m.Run(ctx) }()
	t.Cleanup(func() { cancel() })
	return &meshNode{m: m, cancel: cancel, runErr: runErr}
}

func meshListeners(t *testing.T, ids []int) map[int]net.Listener {
	t.Helper()
	lns := make(map[int]net.Listener, len(ids))
	for _, id := range ids {
		lns[id] = listenTCP(t)
	}
	return lns
}

func meshAddrs(lns map[int]net.Listener) map[int]string {
	peers := make(map[int]string, len(lns))
	for id, ln := range lns {
		peers[id] = ln.Addr().String()
	}
	return peers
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

func TestMeshUsesOneConnectionForBothDirections(t *testing.T) {
	logger := testutil.DiscardLogger()
	lns := meshListeners(t, []int{1, 2})
	peers := meshAddrs(lns)
	counted := &countingListener{Listener: lns[2]}

	n1 := startMesh(t, 1, 1, peers, lns[1], logger)
	n2 := startMesh(t, 2, 1, peers, counted, logger)

	up2 := nextMeshEvent(t, n2.m.Events())
	if up2.Kind != ConnectivityUp || up2.PeerID != 1 || up2.Generation != 1 {
		t.Fatalf("event = %+v, want up peer 1 gen 1", up2)
	}
	up1 := nextMeshEvent(t, n1.m.Events())
	if up1.Kind != ConnectivityUp || up1.PeerID != 2 || up1.Generation != 1 {
		t.Fatalf("event = %+v, want up peer 2 gen 1", up1)
	}
	if n := counted.accepts.Load(); n != 1 {
		t.Fatalf("accepted %d connections, want exactly 1", n)
	}

	election := protocol.Control{Type: protocol.ElectionType, FromID: 1}
	if !n1.m.Send(context.Background(), 2, election) {
		t.Fatal("send 1->2 failed while connected")
	}
	assertMeshControl(t, nextMeshControl(t, n2.m.Controls()), election)

	ok := protocol.Control{Type: protocol.OKType, FromID: 2}
	if !n2.m.Send(context.Background(), 1, ok) {
		t.Fatal("send 2->1 failed while connected")
	}
	assertMeshControl(t, nextMeshControl(t, n1.m.Controls()), ok)

	if n := counted.accepts.Load(); n != 1 {
		t.Fatalf("accepted %d connections after traffic, want still 1", n)
	}
}

func TestMeshDisconnectAndReconnect(t *testing.T) {
	logger := testutil.DiscardLogger()
	lns := meshListeners(t, []int{1, 2})
	peers := meshAddrs(lns)

	n1 := startMesh(t, 1, 1, peers, lns[1], logger)
	n2 := startMesh(t, 2, 1, peers, lns[2], logger)

	nextMeshEvent(t, n2.m.Events())
	nextMeshEvent(t, n1.m.Events())

	n2.cancel()
	if err := <-n2.runErr; !errors.Is(err, context.Canceled) {
		t.Fatalf("run err = %v, want context.Canceled", err)
	}

	down := nextMeshEvent(t, n1.m.Events())
	if down.Kind != ConnectivityDown || down.PeerID != 2 || down.Generation != 1 {
		t.Fatalf("event = %+v, want down peer 2 gen 1", down)
	}
	if n1.m.Send(context.Background(), 2, protocol.Control{Type: protocol.ElectionType, FromID: 1}) {
		t.Fatal("send succeeded while peer 2 was down")
	}

	restarted := startMesh(t, 2, 2, peers, listenMeshTCP(t, peers[2]), logger)
	up := nextMeshEvent(t, n1.m.Events())
	if up.Kind != ConnectivityUp || up.PeerID != 2 || up.Generation != 2 || up.PrevGeneration != 1 {
		t.Fatalf("event = %+v, want up peer 2 gen 2 prev 1", up)
	}
	if !n1.m.Send(context.Background(), 2, protocol.Control{Type: protocol.ElectionType, FromID: 1}) {
		t.Fatal("send failed after reconnect")
	}

	n1.cancel()
	if err := <-n1.runErr; !errors.Is(err, context.Canceled) {
		t.Fatalf("run err = %v, want context.Canceled", err)
	}
	if _, ok := <-n1.m.Controls(); ok {
		t.Fatal("controls channel not closed after Run returned")
	}
	if _, ok := <-n1.m.Events(); ok {
		t.Fatal("events channel not closed after Run returned")
	}
	if n1.m.Send(context.Background(), 2, protocol.Control{Type: protocol.ElectionType, FromID: 1}) {
		t.Fatal("send succeeded after Run returned")
	}
	restarted.cancel()
}

func TestMeshStaleCloseDoesNotDownCurrentSession(t *testing.T) {
	logger := testutil.DiscardLogger()
	ln := listenTCP(t)
	addr := ln.Addr().String()
	peers := map[int]string{2: "127.0.0.1:1", 3: addr}

	n := startMesh(t, 3, 1, peers, ln, logger)

	c1 := rawDial(t, addr)
	if got := rawHandshake(t, c1, 2, 1); got.FromID != 3 {
		t.Fatalf("mesh hello from %d, want 3", got.FromID)
	}
	up := nextMeshEvent(t, n.m.Events())
	if up.Kind != ConnectivityUp || up.PeerID != 2 || up.Generation != 1 {
		t.Fatalf("event = %+v, want up peer 2 gen 1", up)
	}

	// The same peer comes back with a newer generation: replace the session.
	c2 := rawDial(t, addr)
	rawHandshake(t, c2, 2, 2)
	up2 := nextMeshEvent(t, n.m.Events())
	if up2.Kind != ConnectivityUp || up2.PeerID != 2 || up2.Generation != 2 || up2.PrevGeneration != 1 {
		t.Fatalf("event = %+v, want up peer 2 gen 2 prev 1", up2)
	}

	// The replacement session works in both directions.
	election := protocol.Control{Type: protocol.ElectionType, FromID: 2}
	writeRawControl(t, c2, election)
	assertMeshControl(t, nextMeshControl(t, n.m.Controls()), election)
	reply := protocol.Control{Type: protocol.OKType, FromID: 3}
	if !n.m.Send(context.Background(), 2, reply) {
		t.Fatal("send on replacement session failed")
	}
	assertMeshControl(t, readRawControl(t, c2), reply)

	// Closing the stale generation-1 connection must not bring the
	// generation-2 session down.
	if err := c1.Close(); err != nil {
		t.Fatalf("close stale conn: %v", err)
	}
	expectNoMeshEvent(t, n.m.Events())

	coordinator := protocol.Control{Type: protocol.CoordinatorType, FromID: 2}
	writeRawControl(t, c2, coordinator)
	assertMeshControl(t, nextMeshControl(t, n.m.Controls()), coordinator)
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

// TestMeshSameGenerationReconnectReplacesSession verifies that install
// accepts a session from the same generation — the same process
// reconnecting after a TCP flap — displacing the possibly half-open
// current session, while a strictly-lower generation stays rejected.
func TestMeshSameGenerationReconnectReplacesSession(t *testing.T) {
	m := NewPeerMesh(1, 1, nil, listenTCP(t), meshTestConfig(), testutil.DiscardLogger())

	first := pipeSession(t, m, 2, 1)
	if !m.install(first) {
		t.Fatal("first install of generation 1 returned false")
	}

	replacement := pipeSession(t, m, 2, 1)
	if !m.install(replacement) {
		t.Fatal("same-generation reconnect install returned false")
	}
	select {
	case <-first.done:
	case <-time.After(meshTestDeadline):
		t.Fatal("replaced session was not shut down")
	}

	stale := pipeSession(t, m, 2, 0)
	if m.install(stale) {
		t.Fatal("strictly-lower generation install returned true")
	}
}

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

func TestMeshFullSendQueueClosesSession(t *testing.T) {
	logger := testutil.DiscardLogger()
	ln := listenTCP(t)
	peers := map[int]string{2: "127.0.0.1:1", 3: ln.Addr().String()}
	var framed bytes.Buffer
	if err := protocol.WriteFrame(&framed, protocol.EncodeHello(protocol.Hello{FromID: 2, Generation: 1})); err != nil {
		t.Fatalf("frame hello: %v", err)
	}
	conn := newBlockingConn(framed.Bytes())
	n := startMesh(t, 3, 1, peers, &stubAcceptListener{Listener: ln, conn: conn}, logger)

	// The dial only triggers the accept; the mesh talks to blockingConn.
	c := rawDial(t, ln.Addr().String())
	defer c.Close()
	up := nextMeshEvent(t, n.m.Events())
	if up.Kind != ConnectivityUp || up.PeerID != 2 || up.Generation != 1 {
		t.Fatalf("event = %+v, want up peer 2 gen 1", up)
	}

	msg := protocol.Control{Type: protocol.ElectionType, FromID: 3}
	if !n.m.Send(context.Background(), 2, msg) {
		t.Fatal("first send on live session failed")
	}
	<-conn.writeStarted // writer is parked in Write, the queue is empty

	s := n.m.sessionFor(2)
	if s == nil {
		t.Fatal("session missing after connect")
	}
	for i := 0; i < meshChannelCapacity; i++ {
		s.outgoing <- msg
	}

	sent := make(chan bool, 1)
	go func() { sent <- n.m.Send(context.Background(), 2, msg) }()
	select {
	case ok := <-sent:
		if ok {
			t.Fatal("send on full queue returned true")
		}
	case <-time.After(meshTestDeadline):
		t.Fatal("send on full queue blocked instead of closing the session")
	}

	if n.m.sessionFor(2) != nil {
		t.Fatal("full queue did not close the session")
	}
	down := nextMeshEvent(t, n.m.Events())
	if down.Kind != ConnectivityDown || down.PeerID != 2 || down.Generation != 1 {
		t.Fatalf("event = %+v, want down peer 2 gen 1", down)
	}
	expectNoMeshEvent(t, n.m.Events()) // exactly one Down: stale teardowns stay quiet
}

// TestMeshRejectsInvalidHello covers inbound handshakes that violate the mesh
// rules: a higher ID must wait to be dialed, and only known peers are
// accepted. Both get the same reject-close treatment.
func TestMeshRejectsInvalidHello(t *testing.T) {
	cases := []struct {
		name      string
		meshID    int
		rawID     int
		extraPeer int
	}{
		{"higher id must wait to be dialed", 1, 2, 2},
		{"unknown peer", 3, 9, 4},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			logger := testutil.DiscardLogger()
			ln := listenTCP(t)
			addr := ln.Addr().String()
			peers := map[int]string{tc.meshID: addr, tc.extraPeer: "127.0.0.1:1"}

			n := startMesh(t, tc.meshID, 1, peers, ln, logger)

			c := rawDial(t, addr)
			sendRawHello(t, c, tc.rawID, 1)
			expectRejectClose(t, c)
			expectNoMeshEvent(t, n.m.Events())
		})
	}
}

func TestMeshRunClosesEventsOnInvalidConfig(t *testing.T) {
	// NewPeerMesh defaults zero-value fields, so a negative value is needed
	// to make the config fail validate.
	cfg := MeshConfig{
		ReconnectInterval: -time.Second,
		KeepAlive:         50 * time.Millisecond,
		HandshakeTimeout:  500 * time.Millisecond,
	}
	m := NewPeerMesh(1, 1, nil, listenTCP(t), cfg, testutil.DiscardLogger())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := m.Run(ctx); err == nil {
		t.Fatal("Run() = nil, want config validation error")
	}

	select {
	case _, ok := <-m.Events():
		if ok {
			t.Fatal("events channel still open after Run returned")
		}
	case <-time.After(meshTestDeadline):
		t.Fatal("events channel never closed after Run returned")
	}
}
