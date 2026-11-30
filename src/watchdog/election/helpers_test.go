package election

import (
	"net"
	"testing"
	"time"

	"tp-wikimedia/watchdog/internal/testutil"
	"tp-wikimedia/watchdog/protocol"
)

const (
	elTestTimeout  = 250 * time.Millisecond
	elTestObserver = 150 * time.Millisecond
	elTestDeadline = 3 * time.Second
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

func elTestConfig() ElectionConfig {
	return ElectionConfig{Timeout: elTestTimeout, ObserverPeriod: elTestObserver}
}

func waitLeader(t *testing.T, e *Election, want int) {
	t.Helper()
	deadline := time.Now().Add(elTestDeadline)
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for e.Leader() != want {
		if time.Now().After(deadline) {
			t.Fatalf("leader = %d, want %d", e.Leader(), want)
		}
		select {
		case <-ticker.C:
		case <-time.After(time.Until(deadline)):
		}
	}
}

func nextLeaderChange(t *testing.T, changes <-chan LeaderChange) LeaderChange {
	t.Helper()
	select {
	case lc, ok := <-changes:
		if !ok {
			t.Fatal("leader changes closed, want change")
		}
		return lc
	case <-time.After(elTestDeadline):
		t.Fatal("timed out waiting for leader change")
		return LeaderChange{}
	}
}

// expectNoLeaderChange fails if any change arrives within the silence window.
func expectNoLeaderChange(t *testing.T, changes <-chan LeaderChange, window time.Duration) {
	t.Helper()
	select {
	case lc, ok := <-changes:
		if ok {
			t.Fatalf("unexpected leader change %+v", lc)
		}
	case <-time.After(window):
	}
}

// expectNoLeaderChangeTo drains the window and fails only if some change
// transitions to newLeader; the rest are discarded.
func expectNoLeaderChangeTo(t *testing.T, changes <-chan LeaderChange, newLeader int, window time.Duration) {
	t.Helper()
	timer := time.NewTimer(window)
	defer timer.Stop()
	for {
		select {
		case lc, ok := <-changes:
			if !ok {
				return
			}
			if lc.NewLeader == newLeader {
				t.Fatalf("unexpected leader change towards %d: %+v", newLeader, lc)
			}
		case <-timer.C:
			return
		}
	}
}

// expectControl receives the next control addressed to toID within the test
// deadline.
func expectControl(t *testing.T, net *fakeNetwork, toID int) protocol.Control {
	t.Helper()
	select {
	case msg := <-net.controls[toID]:
		return msg
	case <-time.After(elTestDeadline):
		t.Fatalf("node %d received no control", toID)
		return protocol.Control{}
	}
}

// convergedOn2 starts nodes 1 and 2 with node 3 absent and waits for them to
// converge on leader 2, the highest ID started so far.
func convergedOn2(t *testing.T) (*fakeNetwork, *fakeElectionNode, *fakeElectionNode) {
	t.Helper()
	net := newFakeNetwork(1, 2, 3)
	peers := map[int]string{1: "n1", 2: "n2", 3: "n3"}
	n1 := startFakeElection(t, 1, peers, net, testutil.DiscardLogger())
	n2 := startFakeElection(t, 2, peers, net, testutil.DiscardLogger())
	waitLeader(t, n1.e, 2)
	waitLeader(t, n2.e, 2)
	return net, n1, n2
}

// staleSecondHandCoordinator starts node 2, feeds it a second-hand
// COORDINATOR(3) during observer mode and lets the confirmation window
// expire without any fresh confirmation from 3, leaving node 2 with a stale
// coordinator. Re-announcing it forever would livelock the cluster once 3
// dies, so the stale leader must be challenged instead.
func staleSecondHandCoordinator(t *testing.T) (*fakeNetwork, *fakeElectionNode) {
	t.Helper()
	net := newFakeNetwork(1, 2, 3)
	peers := map[int]string{1: "n1", 2: "n2", 3: "n3"}
	n2 := startFakeElection(t, 2, peers, net, testutil.DiscardLogger())

	net.deliver(2, protocol.Control{Type: protocol.CoordinatorType, FromID: 3})
	waitLeader(t, n2.e, 3)
	time.Sleep(elTestTimeout + 100*time.Millisecond)
	return net, n2
}

// liveLeaderPastWindow starts node 3 alone, waits for it to become leader
// (highest ID: no higher peer to consult), drains its startup COORDINATOR
// broadcast and lets its own confirmation window expire — a live leader that
// nobody has re-confirmed recently.
func liveLeaderPastWindow(t *testing.T) (*fakeNetwork, *fakeElectionNode) {
	t.Helper()
	network := newFakeNetwork(1, 2, 3)
	peers := map[int]string{1: "n1", 2: "n2", 3: "n3"}
	n3 := startFakeElection(t, 3, peers, network, testutil.DiscardLogger())

	waitLeader(t, n3.e, 3)
	if change := nextLeaderChange(t, n3.e.LeaderChanges()); change != (LeaderChange{OldLeader: 0, NewLeader: 3}) {
		t.Fatalf("leader change = %+v, want {0 3}", change)
	}

	for _, id := range []int{1, 2} {
		select {
		case msg := <-network.controls[id]:
			if msg != (protocol.Control{Type: protocol.CoordinatorType, FromID: 3}) {
				t.Fatalf("node %d got %+v, want COORDINATOR(3)", id, msg)
			}
		case <-time.After(elTestDeadline):
			t.Fatalf("node %d did not receive startup COORDINATOR(3)", id)
		}
	}

	time.Sleep(elTestTimeout + 100*time.Millisecond)
	return network, n3
}
