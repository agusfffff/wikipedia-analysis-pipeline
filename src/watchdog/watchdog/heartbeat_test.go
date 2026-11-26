package watchdog

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"os"
	"testing"
	"time"

	"tp-wikimedia/watchdog/protocol"
)

const (
	hbTestInterval = 50 * time.Millisecond
	hbTestTimeout  = 30 * time.Millisecond
	hbTestDeadline = 3 * time.Second
)

func listenUDP(t *testing.T) *net.UDPConn {
	t.Helper()
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.ParseIP("127.0.0.1")})
	if err != nil {
		t.Fatalf("ListenUDP: %v", err)
	}
	t.Cleanup(func() { conn.Close() })
	return conn
}

func udpAddr(t *testing.T, conn *net.UDPConn) string {
	t.Helper()
	return conn.LocalAddr().String()
}

func remoteAddr(t *testing.T, conn *net.UDPConn) *net.UDPAddr {
	t.Helper()
	addr, err := net.ResolveUDPAddr("udp4", udpAddr(t, conn))
	if err != nil {
		t.Fatalf("ResolveUDPAddr: %v", err)
	}
	return addr
}

func startHeartbeat(t *testing.T, conn *net.UDPConn, selfID int, generation uint64,
	peers map[int]string, missedPings int) (*Heartbeat, context.CancelFunc, <-chan error) {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	hb := NewHeartbeat(conn, selfID, generation, peers,
		hbTestInterval, hbTestTimeout, missedPings, logger)
	ctx, cancel := context.WithCancel(context.Background())
	runErr := make(chan error, 1)
	go func() { runErr <- hb.Run(ctx) }()
	return hb, cancel, runErr
}

func readDatagram(t *testing.T, conn *net.UDPConn) []byte {
	t.Helper()
	deadline := time.Now().Add(hbTestDeadline)
	if err := conn.SetReadDeadline(deadline); err != nil {
		t.Fatalf("SetReadDeadline: %v", err)
	}
	buf := make([]byte, 1024)
	n, _, err := conn.ReadFromUDP(buf)
	if err != nil {
		t.Fatalf("ReadFromUDP: %v", err)
	}
	return buf[:n]
}

// readPeerPing waits for the next datagram on conn and decodes it as a Ping,
// skipping any pong replies B may still have queued.
func readPeerPing(t *testing.T, conn *net.UDPConn) protocol.Ping {
	t.Helper()
	deadline := time.Now().Add(hbTestDeadline)
	for {
		data := readDatagram(t, conn)
		tType, err := protocol.TypeOf(data)
		if err != nil || tType != protocol.PingType {
			if time.Now().After(deadline) {
				t.Fatalf("no ping datagram before deadline, last=%v", data)
			}
			continue
		}
		ping, err := protocol.DecodePing(data)
		if err != nil {
			t.Fatalf("DecodePing: %v", err)
		}
		return ping
	}
}

// awaitPongReply waits for a Pong datagram, skipping A's own pings.
func awaitPongReply(t *testing.T, conn *net.UDPConn) protocol.Pong {
	t.Helper()
	deadline := time.Now().Add(hbTestDeadline)
	for {
		data := readDatagram(t, conn)
		tType, err := protocol.TypeOf(data)
		if err != nil || tType != protocol.PongType {
			if time.Now().After(deadline) {
				t.Fatalf("no pong datagram before deadline, last=%v", data)
			}
			continue
		}
		pong, err := protocol.DecodePong(data)
		if err != nil {
			t.Fatalf("DecodePong: %v", err)
		}
		return pong
	}
}

func writePong(t *testing.T, conn *net.UDPConn, addr *net.UDPAddr,
	seq uint64, senderID uint32, generation, heartbeatSeq uint64) {
	t.Helper()
	payload := protocol.EncodePong(protocol.Pong{
		Seq:          seq,
		SenderID:     senderID,
		Generation:   generation,
		HeartbeatSeq: heartbeatSeq,
	})
	if _, err := conn.WriteToUDP(payload, addr); err != nil {
		t.Fatalf("WriteToUDP pong: %v", err)
	}
}

func nextEvent(t *testing.T, events <-chan PeerEvent) PeerEvent {
	t.Helper()
	select {
	case ev, ok := <-events:
		if !ok {
			t.Fatal("events channel closed, want event")
		}
		return ev
	case <-time.After(hbTestDeadline):
		t.Fatal("timed out waiting for peer event")
		return PeerEvent{}
	}
}

func TestHeartbeatPingPong(t *testing.T) {
	connA := listenUDP(t)
	connB := listenUDP(t)
	const (
		idA        = 1
		idB        = 2
		genA       = 42
		missedCaps = 3
	)
	hb, cancel, _ := startHeartbeat(t, connA, idA, genA,
		map[int]string{idB: udpAddr(t, connB)}, missedCaps)
	defer cancel()

	// B receives A's ping and answers two pongs with exact seq and sender.
	ping := readPeerPing(t, connB)
	if ping.SenderID != idA {
		t.Fatalf("ping sender = %d, want %d", ping.SenderID, idA)
	}
	writePong(t, connB, remoteAddr(t, connA), ping.Seq, idB, 7, 1)
	writePong(t, connB, remoteAddr(t, connA), readPeerPing(t, connB).Seq, idB, 7, 2)

	// B probes A: the reply carries A's generation and a growing heartbeat_seq.
	probe := protocol.EncodePing(protocol.Ping{Seq: 9000, SenderID: idB})
	if _, err := connB.WriteToUDP(probe, remoteAddr(t, connA)); err != nil {
		t.Fatalf("WriteToUDP probe: %v", err)
	}
	first := awaitPongReply(t, connB)
	if first.Seq != 9000 || first.SenderID != idA || first.Generation != genA {
		t.Fatalf("pong reply = %+v, want seq=9000 sender=%d generation=%d", first, idA, genA)
	}

	if _, err := connB.WriteToUDP(probe, remoteAddr(t, connA)); err != nil {
		t.Fatalf("WriteToUDP probe: %v", err)
	}
	second := awaitPongReply(t, connB)
	if second.HeartbeatSeq != first.HeartbeatSeq+1 {
		t.Fatalf("heartbeat_seq = %d, want %d (monotonic)", second.HeartbeatSeq, first.HeartbeatSeq+1)
	}

	// B goes silent: both pongs above were accepted, so the first miss is a
	// fresh suspected (Missed=1), not a down.
	ev := nextEvent(t, hb.Events())
	if ev.Kind != PeerSuspected || ev.PeerID != idB || ev.Missed != 1 {
		t.Fatalf("event = %+v, want suspected id=%d missed=1", ev, idB)
	}
}

func TestHeartbeatReportsMissesAndRecovery(t *testing.T) {
	connA := listenUDP(t)
	connB := listenUDP(t)
	const (
		idA       = 1
		idB       = 2
		genA      = 10
		threshold = 2
	)
	hb, cancel, _ := startHeartbeat(t, connA, idA, genA,
		map[int]string{idB: udpAddr(t, connB)}, threshold)
	defer cancel()
	addrA := remoteAddr(t, connA)

	// First ping answered (generation 4, peer up); then B goes silent.
	writePong(t, connB, addrA, readPeerPing(t, connB).Seq, idB, 4, 1)
	readPeerPing(t, connB) // ping 2 times out -> suspected
	readPeerPing(t, connB) // ping 3 times out -> down

	ev := nextEvent(t, hb.Events())
	if ev.Kind != PeerSuspected || ev.PeerID != idB || ev.Missed != 1 {
		t.Fatalf("event = %+v, want suspected id=%d missed=1", ev, idB)
	}
	ev = nextEvent(t, hb.Events())
	if ev.Kind != PeerDown || ev.PeerID != idB || ev.Missed != threshold {
		t.Fatalf("event = %+v, want down id=%d missed=%d", ev, idB, threshold)
	}

	// B answers again with a new generation -> recovery with both generations.
	ping := readPeerPing(t, connB)
	writePong(t, connB, addrA, ping.Seq, idB, 9, 2)
	ev = nextEvent(t, hb.Events())
	if ev.Kind != PeerUp || ev.PeerID != idB || ev.Generation != 9 || ev.PrevGeneration != 4 {
		t.Fatalf("event = %+v, want up id=%d generation=9 prev_generation=4", ev, idB)
	}
}

func TestHeartbeatIgnoresStaleAndWrongSender(t *testing.T) {
	connA := listenUDP(t)
	connB := listenUDP(t)
	const (
		idA       = 1
		idB       = 2
		genA      = 3
		threshold = 2
	)
	hb, cancel, _ := startHeartbeat(t, connA, idA, genA,
		map[int]string{idB: udpAddr(t, connB)}, threshold)
	defer cancel()
	addrA := remoteAddr(t, connA)

	// Stale seq never satisfies the pending ping: first timeout is suspected.
	ping := readPeerPing(t, connB)
	writePong(t, connB, addrA, ping.Seq+1000, idB, 5, 1)
	ev := nextEvent(t, hb.Events())
	if ev.Kind != PeerSuspected || ev.PeerID != idB || ev.Missed != 1 {
		t.Fatalf("after stale pong, event = %+v, want suspected missed=1", ev)
	}

	// Wrong sender (exact seq, other sender_id) is ignored too: with threshold
	// 2 the second timeout must report down; an accepted pong would not.
	ping = readPeerPing(t, connB)
	writePong(t, connB, addrA, ping.Seq, 77, 5, 1)
	ev = nextEvent(t, hb.Events())
	if ev.Kind != PeerDown || ev.PeerID != idB || ev.Missed != threshold {
		t.Fatalf("after wrong-sender pong, event = %+v, want down missed=%d", ev, threshold)
	}

	// A correct pong brings the peer back up (prev generation was 0, never set).
	ping = readPeerPing(t, connB)
	writePong(t, connB, addrA, ping.Seq, idB, 5, 1)
	ev = nextEvent(t, hb.Events())
	if ev.Kind != PeerUp || ev.PeerID != idB || ev.Generation != 5 || ev.PrevGeneration != 0 {
		t.Fatalf("after valid pong, event = %+v, want up generation=5 prev=0", ev)
	}

	// The valid pong reset the counter: the next miss is a fresh suspected.
	readPeerPing(t, connB) // unanswered -> timeout
	ev = nextEvent(t, hb.Events())
	if ev.Kind != PeerSuspected || ev.PeerID != idB || ev.Missed != 1 {
		t.Fatalf("after reset, event = %+v, want fresh suspected missed=1", ev)
	}
}

func TestHeartbeatIgnoresMalformedDatagram(t *testing.T) {
	connA := listenUDP(t)
	connB := listenUDP(t)
	const idA, idB = 1, 2
	_, cancel, _ := startHeartbeat(t, connA, idA, 1,
		map[int]string{idB: udpAddr(t, connB)}, 2)
	defer cancel()
	addrA := remoteAddr(t, connA)

	garbage := [][]byte{
		{0x00, 0x01, 0x02},
		{protocol.Magic, byte(protocol.PingType), 0x01}, // truncated ping
		{protocol.Magic, byte(0xEE), 0x01, 0x02},        // invalid type
	}
	for _, payload := range garbage {
		if _, err := connB.WriteToUDP(payload, addrA); err != nil {
			t.Fatalf("WriteToUDP garbage: %v", err)
		}
	}

	// The receiver is still alive: it answers B's probe ping.
	probe := protocol.EncodePing(protocol.Ping{Seq: 5, SenderID: idB})
	if _, err := connB.WriteToUDP(probe, addrA); err != nil {
		t.Fatalf("WriteToUDP probe: %v", err)
	}
	pong := awaitPongReply(t, connB)
	if pong.Seq != 5 || pong.SenderID != idA {
		t.Fatalf("pong reply = %+v, want seq=5 sender=%d", pong, idA)
	}

	// And the pinger path still works end to end: a valid pong is accepted
	// (peer stays up, so no event arrives before the test's own reads end).
	ping := readPeerPing(t, connB)
	writePong(t, connB, addrA, ping.Seq, idB, 2, 1)
}

func TestHeartbeatUnresolvableAddressCountsAsMisses(t *testing.T) {
	connA := listenUDP(t)
	// Puerto fuera de rango: la resolución falla de forma determinista,
	// sin consultas DNS.
	const badAddr = "127.0.0.1:99999"
	hb, cancel, runErr := startHeartbeat(t, connA, 1, 1,
		map[int]string{2: badAddr}, 2)

	// La falla de resolución se trata como ping perdido: con umbral 2,
	// primero suspected y luego down.
	ev := nextEvent(t, hb.Events())
	if ev.Kind != PeerSuspected || ev.PeerID != 2 || ev.Missed != 1 {
		t.Fatalf("event = %+v, want suspected id=2 missed=1", ev)
	}
	ev = nextEvent(t, hb.Events())
	if ev.Kind != PeerDown || ev.PeerID != 2 || ev.Missed != 2 {
		t.Fatalf("event = %+v, want down id=2 missed=2", ev)
	}

	// Run sigue respondiendo a la cancelación: el pinger reintenta en cada
	// tick en lugar de haber salido permanente del loop.
	cancel()
	select {
	case err := <-runErr:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run() = %v, want context.Canceled", err)
		}
	case <-time.After(hbTestDeadline):
		t.Fatal("Run did not return after cancel")
	}
}

func TestHeartbeatStopsOnCancel(t *testing.T) {
	connA := listenUDP(t)
	connB := listenUDP(t)
	hb, cancel, runErr := startHeartbeat(t, connA, 1, 1,
		map[int]string{2: udpAddr(t, connB)}, 2)

	cancel()
	select {
	case err := <-runErr:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run() = %v, want context.Canceled", err)
		}
	case <-time.After(hbTestDeadline):
		t.Fatal("Run did not return after cancel")
	}

	select {
	case _, ok := <-hb.Events():
		if ok {
			t.Fatal("events channel still open after Run returned")
		}
	case <-time.After(hbTestDeadline):
		t.Fatal("events channel never closed")
	}
}
