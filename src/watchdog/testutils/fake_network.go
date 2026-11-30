// Package testutils holds the shared test helpers of the watchdog module:
// fake networks, log capture, event collectors and cluster builders used by
// the component test suites. It only builds on exported APIs, so the
// component packages' internal tests can import it.
package testutils

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"testing"
	"time"

	"tp-wikimedia/watchdog/election"
	"tp-wikimedia/watchdog/internal/testutil"
	"tp-wikimedia/watchdog/protocol"
)

const (
	ElTestTimeout  = 250 * time.Millisecond
	ElTestObserver = 150 * time.Millisecond
	ElTestDeadline = 3 * time.Second
)

// FakeNetwork wires elections in memory: every Send delivers the message on
// the destination's control channel, mimicking the TCP mesh without sockets.
type FakeNetwork struct {
	Controls map[int]chan protocol.Control
}

func NewFakeNetwork(ids ...int) *FakeNetwork {
	n := &FakeNetwork{Controls: make(map[int]chan protocol.Control, len(ids))}
	for _, id := range ids {
		n.Controls[id] = make(chan protocol.Control, 64)
	}
	return n
}

func (n *FakeNetwork) Sender(fromID int) *NetworkSender {
	return &NetworkSender{net: n, fromID: fromID}
}

// Deliver injects a control as if it came from peer fromID, e.g. a late
// message from a peer whose process is already gone.
func (n *FakeNetwork) Deliver(fromID int, msg protocol.Control) {
	n.Controls[fromID] <- msg
}

type NetworkSender struct {
	net    *FakeNetwork
	fromID int
}

func (s *NetworkSender) Send(ctx context.Context, toID int, msg protocol.Control) bool {
	ch, ok := s.net.Controls[toID]
	if !ok {
		return false
	}
	select {
	case ch <- msg:
		return true
	case <-ctx.Done():
		return false
	}
}

type FakeElectionNode struct {
	E        *election.Election
	controls chan protocol.Control
	Cancel   context.CancelFunc
	runErr   chan error
}

func StartFakeElection(t *testing.T, id int, peers map[int]string, net *FakeNetwork,
	logger *slog.Logger) *FakeElectionNode {
	t.Helper()
	e := election.NewElection(id, peers, net.Sender(id), ElTestConfig(), logger)
	ctx, cancel := context.WithCancel(context.Background())
	runErr := make(chan error, 1)
	go func() { runErr <- e.Run(ctx, net.Controls[id]) }()
	t.Cleanup(func() { cancel() })
	return &FakeElectionNode{E: e, controls: net.Controls[id], Cancel: cancel, runErr: runErr}
}

func WaitFakeStopped(t *testing.T, n *FakeElectionNode) {
	t.Helper()
	select {
	case err := <-n.runErr:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run() = %v, want context.Canceled", err)
		}
	case <-time.After(ElTestDeadline):
		t.Fatal("Run did not return after cancel")
	}
}

// ExpectControl receives the next control addressed to toID within the test
// deadline.
func ExpectControl(t *testing.T, net *FakeNetwork, toID int) protocol.Control {
	t.Helper()
	select {
	case msg := <-net.Controls[toID]:
		return msg
	case <-time.After(ElTestDeadline):
		t.Fatalf("node %d received no control", toID)
		return protocol.Control{}
	}
}

func ListenTCP(t *testing.T) *net.TCPListener {
	t.Helper()
	ln, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.ParseIP("127.0.0.1")})
	if err != nil {
		t.Fatalf("ListenTCP: %v", err)
	}
	t.Cleanup(func() { ln.Close() })
	return ln
}

func ElTestConfig() election.ElectionConfig {
	return election.ElectionConfig{Timeout: ElTestTimeout, ObserverPeriod: ElTestObserver}
}

// ConvergedOn2 starts nodes 1 and 2 with node 3 absent and waits for them to
// converge on leader 2, the highest ID started so far.
func ConvergedOn2(t *testing.T) (*FakeNetwork, *FakeElectionNode, *FakeElectionNode) {
	t.Helper()
	net := NewFakeNetwork(1, 2, 3)
	peers := map[int]string{1: "n1", 2: "n2", 3: "n3"}
	n1 := StartFakeElection(t, 1, peers, net, testutil.DiscardLogger())
	n2 := StartFakeElection(t, 2, peers, net, testutil.DiscardLogger())
	WaitLeader(t, n1.E, 2)
	WaitLeader(t, n2.E, 2)
	return net, n1, n2
}

// StaleSecondHandCoordinator starts node 2, feeds it a second-hand
// COORDINATOR(3) during observer mode and lets the confirmation window
// expire without any fresh confirmation from 3, leaving node 2 with a stale
// coordinator. Re-announcing it forever would livelock the cluster once 3
// dies, so the stale leader must be challenged instead.
func StaleSecondHandCoordinator(t *testing.T) (*FakeNetwork, *FakeElectionNode) {
	t.Helper()
	net := NewFakeNetwork(1, 2, 3)
	peers := map[int]string{1: "n1", 2: "n2", 3: "n3"}
	n2 := StartFakeElection(t, 2, peers, net, testutil.DiscardLogger())

	net.Deliver(2, protocol.Control{Type: protocol.CoordinatorType, FromID: 3})
	WaitLeader(t, n2.E, 3)
	time.Sleep(ElTestTimeout + 100*time.Millisecond)
	return net, n2
}

// LiveLeaderPastWindow starts node 3 alone, waits for it to become leader
// (highest ID: no higher peer to consult), drains its startup COORDINATOR
// broadcast and lets its own confirmation window expire — a live leader that
// nobody has re-confirmed recently.
func LiveLeaderPastWindow(t *testing.T) (*FakeNetwork, *FakeElectionNode) {
	t.Helper()
	network := NewFakeNetwork(1, 2, 3)
	peers := map[int]string{1: "n1", 2: "n2", 3: "n3"}
	n3 := StartFakeElection(t, 3, peers, network, testutil.DiscardLogger())

	WaitLeader(t, n3.E, 3)
	if change := NextLeaderChange(t, n3.E.LeaderChanges()); change != (election.LeaderChange{OldLeader: 0, NewLeader: 3}) {
		t.Fatalf("leader change = %+v, want {0 3}", change)
	}

	for _, id := range []int{1, 2} {
		select {
		case msg := <-network.Controls[id]:
			if msg != (protocol.Control{Type: protocol.CoordinatorType, FromID: 3}) {
				t.Fatalf("node %d got %+v, want COORDINATOR(3)", id, msg)
			}
		case <-time.After(ElTestDeadline):
			t.Fatalf("node %d did not receive startup COORDINATOR(3)", id)
		}
	}

	time.Sleep(ElTestTimeout + 100*time.Millisecond)
	return network, n3
}
