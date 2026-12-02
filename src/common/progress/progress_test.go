package progress

import (
	"net"
	"testing"
	"time"

	"tp-wikimedia/watchdog/protocol"
)

func exchangePing(t *testing.T, s *Server) protocol.NodePong {
	t.Helper()
	conn, err := net.DialUDP("udp", nil, s.bound)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.Write(protocol.EncodeNodePing(protocol.NodePing{Seq: 7})); err != nil {
		t.Fatal(err)
	}
	if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, protocol.MaxDatagramSize)
	n, err := conn.Read(buf)
	if err != nil {
		t.Fatal(err)
	}
	pong, err := protocol.DecodeNodePong(buf[:n])
	if err != nil {
		t.Fatal(err)
	}
	return pong
}

func TestServerRepliesWithIdentityAndProgress(t *testing.T) {
	server, err := Start("parser_1", 0)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	Enter()
	Complete()
	pong := exchangePing(t, server)
	if pong.NodeID != "parser_1" || pong.ProcessedCount != 1 || pong.Generation == 0 {
		t.Fatalf("unexpected pong: %+v", pong)
	}
	if pong.Seq != 7 {
		t.Fatalf("unexpected seq: %+v", pong)
	}
	if pong.Timestamp == 0 {
		t.Fatalf("expected informational timestamp: %+v", pong)
	}
}

func TestServerRepliesToPingSourceAddress(t *testing.T) {
	server, err := Start("filter_1", 0)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()

	clients := make([]*net.UDPConn, 2)
	for i := range clients {
		clients[i], err = net.DialUDP("udp", nil, server.bound)
		if err != nil {
			t.Fatal(err)
		}
		defer clients[i].Close()
		if _, err := clients[i].Write(protocol.EncodeNodePing(protocol.NodePing{Seq: uint64(i + 1)})); err != nil {
			t.Fatal(err)
		}
	}
	for i, c := range clients {
		if err := c.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
			t.Fatal(err)
		}
		buf := make([]byte, protocol.MaxDatagramSize)
		n, err := c.Read(buf)
		if err != nil {
			t.Fatal(err)
		}
		pong, err := protocol.DecodeNodePong(buf[:n])
		if err != nil {
			t.Fatal(err)
		}
		if pong.Seq != uint64(i+1) {
			t.Fatalf("client %d got pong for seq %d", i, pong.Seq)
		}
	}
}

func TestProcessedCountMonotonic(t *testing.T) {
	server, err := Start("avg_1", 0)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	base := Processed()
	const n = 5
	for i := 0; i < n; i++ {
		Enter()
		Complete()
	}
	if got := Processed(); got != base+n {
		t.Fatalf("Processed() = %d, want %d", got, base+n)
	}
	pong := exchangePing(t, server)
	if pong.ProcessedCount != base+n {
		t.Fatalf("pong count = %d, want %d", pong.ProcessedCount, base+n)
	}
}

func TestInflightGaugeTracksEnterCompleteLeave(t *testing.T) {
	baseProcessed := Processed()
	baseInFlight := InFlight()

	Enter()
	Enter()
	if got := InFlight(); got != baseInFlight+2 {
		t.Fatalf("InFlight() = %d, want %d", got, baseInFlight+2)
	}
	Complete()
	if got := InFlight(); got != baseInFlight+1 {
		t.Fatalf("after Complete InFlight() = %d, want %d", got, baseInFlight+1)
	}
	if got := Processed(); got != baseProcessed+1 {
		t.Fatalf("after Complete Processed() = %d, want %d", got, baseProcessed+1)
	}
	Leave()
	if got := InFlight(); got != baseInFlight {
		t.Fatalf("after Leave InFlight() = %d, want %d", got, baseInFlight)
	}
	if got := Processed(); got != baseProcessed+1 {
		t.Fatalf("Leave must not count as processed, got %d", got)
	}
}

func TestServerRepliesWithInflightCount(t *testing.T) {
	server, err := Start("parser_3", 0)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	baseInFlight := InFlight()
	Enter()
	Enter()
	Complete()
	pong := exchangePing(t, server)
	if pong.InFlight != baseInFlight+1 {
		t.Fatalf("pong in-flight = %d, want %d", pong.InFlight, baseInFlight+1)
	}
	Leave()
}

func TestMalformedDatagramsDoNotStopReceiver(t *testing.T) {
	server, err := Start("parser_2", 0)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	conn, err := net.DialUDP("udp", nil, server.bound)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	for _, garbage := range [][]byte{
		nil,
		{0x00, 0x01, 0x02},
		protocol.EncodeNodePing(protocol.NodePing{Seq: 1})[:4],
		protocol.EncodeNodePong(protocol.NodePong{Seq: 1, NodeID: "x"}),
	} {
		if _, err := conn.Write(garbage); err != nil {
			t.Fatal(err)
		}
	}
	pong := exchangePing(t, server)
	if pong.NodeID != "parser_2" {
		t.Fatalf("unexpected pong: %+v", pong)
	}
}

func TestStartFromEnvMissingNodeID(t *testing.T) {
	t.Setenv("WD_NODE_ID", "")
	t.Setenv("WD_PONG_PORT", "")
	if _, err := StartFromEnv(); err == nil {
		t.Fatal("expected error for missing WD_NODE_ID")
	}
}

func TestStartFromEnvInvalidPort(t *testing.T) {
	t.Setenv("WD_NODE_ID", "parser_1")
	for _, port := range []string{"abc", "-1", "70000"} {
		t.Setenv("WD_PONG_PORT", port)
		if _, err := StartFromEnv(); err == nil {
			t.Fatalf("expected error for WD_PONG_PORT=%s", port)
		}
	}
}

func TestStartFromEnvDefaults(t *testing.T) {
	t.Setenv("WD_NODE_ID", "router")
	t.Setenv("WD_PONG_PORT", "0")
	server, err := StartFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	pong := exchangePing(t, server)
	if pong.NodeID != "router" {
		t.Fatalf("unexpected pong: %+v", pong)
	}
}

func TestStartRejectsEmptyNodeID(t *testing.T) {
	if _, err := Start("", 0); err == nil {
		t.Fatal("expected error for empty node id")
	}
}

func TestCloseIdempotent(t *testing.T) {
	server, err := Start("parser_1", 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := server.Close(); err != nil {
		t.Fatal(err)
	}
	if err := server.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}
