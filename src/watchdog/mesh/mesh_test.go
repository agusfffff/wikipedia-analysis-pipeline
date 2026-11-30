package mesh

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"tp-wikimedia/watchdog/internal/testutil"
	"tp-wikimedia/watchdog/protocol"
)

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

	c2 := rawDial(t, addr)
	rawHandshake(t, c2, 2, 2)
	up2 := nextMeshEvent(t, n.m.Events())
	if up2.Kind != ConnectivityUp || up2.PeerID != 2 || up2.Generation != 2 || up2.PrevGeneration != 1 {
		t.Fatalf("event = %+v, want up peer 2 gen 2 prev 1", up2)
	}

	election := protocol.Control{Type: protocol.ElectionType, FromID: 2}
	writeRawControl(t, c2, election)
	assertMeshControl(t, nextMeshControl(t, n.m.Controls()), election)
	reply := protocol.Control{Type: protocol.OKType, FromID: 3}
	if !n.m.Send(context.Background(), 2, reply) {
		t.Fatal("send on replacement session failed")
	}
	assertMeshControl(t, readRawControl(t, c2), reply)

	if err := c1.Close(); err != nil {
		t.Fatalf("close stale conn: %v", err)
	}
	expectNoMeshEvent(t, n.m.Events())

	coordinator := protocol.Control{Type: protocol.CoordinatorType, FromID: 2}
	writeRawControl(t, c2, coordinator)
	assertMeshControl(t, nextMeshControl(t, n.m.Controls()), coordinator)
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
	<-conn.writeStarted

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
	expectNoMeshEvent(t, n.m.Events())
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
