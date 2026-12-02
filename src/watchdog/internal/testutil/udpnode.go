package testutil

import (
	"net"
	"sync"
	"testing"
	"time"

	"tp-wikimedia/watchdog/protocol"
)

// UDPNode fakes one monitored node over loopback UDP and counts traffic.
type UDPNode struct {
	mu      sync.Mutex
	pings   int
	replies int
}

func (n *UDPNode) PingCount() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.pings
}

func (n *UDPNode) ReplyCount() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.replies
}

// UDPHandler runs for every decoded node ping; reply sends a pong stamped
// with the node identity.
type UDPHandler func(n *UDPNode, seq uint64, remote *net.UDPAddr, reply func(seq uint64, p protocol.NodePong))

// StartUDPNode listens on an ephemeral port and invokes handler for every
// decoded node ping.
func StartUDPNode(t *testing.T, nodeID string, handler UDPHandler) (*UDPNode, string) {
	t.Helper()
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: 0})
	if err != nil {
		t.Fatalf("listen udp: %v", err)
	}
	t.Cleanup(func() { conn.Close() })
	n := &UDPNode{}
	go func() {
		buf := make([]byte, protocol.MaxDatagramSize)
		for {
			bn, remote, err := conn.ReadFromUDP(buf)
			if err != nil {
				return
			}
			ping, err := protocol.DecodeNodePing(buf[:bn])
			if err != nil {
				continue
			}
			n.mu.Lock()
			n.pings++
			n.mu.Unlock()
			reply := func(seq uint64, p protocol.NodePong) {
				p.Seq = seq
				p.NodeID = nodeID
				p.Timestamp = time.Now().UnixNano()
				if _, err := conn.WriteToUDP(protocol.EncodeNodePong(p), remote); err == nil {
					n.mu.Lock()
					n.replies++
					n.mu.Unlock()
				}
			}
			handler(n, ping.Seq, remote, reply)
		}
	}()
	return n, conn.LocalAddr().String()
}

// AnsweringNode replies to every ping with an increasing processed count.
func AnsweringNode(generation uint64) UDPHandler {
	var mu sync.Mutex
	var count uint64
	return func(_ *UDPNode, seq uint64, _ *net.UDPAddr, reply func(uint64, protocol.NodePong)) {
		mu.Lock()
		count++
		c := count
		mu.Unlock()
		reply(seq, protocol.NodePong{ProcessedCount: c, Generation: generation})
	}
}
