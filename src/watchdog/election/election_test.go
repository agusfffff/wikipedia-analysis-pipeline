package election

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"tp-wikimedia/watchdog/internal/testutil"
	"tp-wikimedia/watchdog/mesh"
	"tp-wikimedia/watchdog/protocol"
)

// TestCoordinatorDownTriggersReelection: plain convergence to the highest ID
// is covered by TestSimultaneousElectionsConverge; this test documents the
// re-election path after the coordinator goes down.
func TestCoordinatorDownTriggersReelection(t *testing.T) {
	cluster := startMeshElectionCluster(t, []int{1, 2, 3}, testutil.DiscardLogger())
	for _, node := range cluster.nodes {
		waitLeader(t, node.e, 3)
	}

	cluster.nodes[3].stop(t)

	waitLeader(t, cluster.nodes[1].e, 2)
	waitLeader(t, cluster.nodes[2].e, 2)

	for _, id := range []int{1, 2} {
		first := nextLeaderChange(t, cluster.nodes[id].e.LeaderChanges())
		if first.OldLeader != 0 || first.NewLeader != 3 {
			t.Fatalf("node %d first change = %+v, want {0 3}", id, first)
		}
		second := nextLeaderChange(t, cluster.nodes[id].e.LeaderChanges())
		if second.OldLeader != 3 || second.NewLeader != 2 {
			t.Fatalf("node %d second change = %+v, want {3 2}", id, second)
		}
	}
}

// TestDownPeerFencing groups the stale-message rejections driven by the
// connectivity-down marker: controls from a peer reported down are ignored
// until its connectivity-up clears the marker.
func TestDownPeerFencing(t *testing.T) {
	t.Run("stale coordinator rejected and recovered peer reaccepted", func(t *testing.T) {
		net := newFakeNetwork(1, 2, 3)
		peers := map[int]string{1: "n1", 2: "n2", 3: "n3"}
		n1 := startFakeElection(t, 1, peers, net, testutil.DiscardLogger())
		n2 := startFakeElection(t, 2, peers, net, testutil.DiscardLogger())

		coordinator := protocol.Control{Type: protocol.CoordinatorType, FromID: 3}
		net.deliver(1, coordinator)
		net.deliver(2, coordinator)
		for _, n := range []*fakeElectionNode{n1, n2} {
			waitLeader(t, n.e, 3)
			change := nextLeaderChange(t, n.e.LeaderChanges())
			if change.OldLeader != 0 || change.NewLeader != 3 {
				t.Fatalf("first change = %+v, want {0 3}", change)
			}
		}

		event := mesh.ConnectivityEvent{Kind: mesh.ConnectivityDown, PeerID: 3, Generation: 1}
		if !n1.e.NotifyPeerEvent(context.Background(), event) || !n2.e.NotifyPeerEvent(context.Background(), event) {
			t.Fatal("peer event not delivered")
		}
		waitLeader(t, n1.e, 2)
		waitLeader(t, n2.e, 2)

		net.deliver(1, coordinator)
		net.deliver(2, coordinator)
		expectNoLeaderChangeTo(t, n1.e.LeaderChanges(), 3, 2*elTestTimeout)
		if got := n1.e.Leader(); got != 2 {
			t.Fatalf("leader = %d after stale coordinator, want 2", got)
		}

		up := mesh.ConnectivityEvent{Kind: mesh.ConnectivityUp, PeerID: 3, Generation: 2, PrevGeneration: 1}
		if !n1.e.NotifyPeerEvent(context.Background(), up) || !n2.e.NotifyPeerEvent(context.Background(), up) {
			t.Fatal("peer event not delivered")
		}
		deadline := time.Now().Add(elTestDeadline)
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for {
			net.deliver(1, coordinator)
			net.deliver(2, coordinator)
			if n1.e.Leader() == 3 && n2.e.Leader() == 3 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("coordinator from recovered peer not accepted: leaders = %d, %d",
					n1.e.Leader(), n2.e.Leader())
			}
			<-ticker.C
		}
	})

	t.Run("stale ok fenced", func(t *testing.T) {
		handler := &captureHandler{}
		net := newFakeNetwork(2, 3)
		peers := map[int]string{2: "n2", 3: "n3"}
		n2 := startFakeElection(t, 2, peers, net, slog.New(handler))

		event := mesh.ConnectivityEvent{Kind: mesh.ConnectivityDown, PeerID: 3, Generation: 1}
		if !n2.e.NotifyPeerEvent(context.Background(), event) {
			t.Fatal("peer event not delivered")
		}
		waitLogEvent(t, handler, "WD_ELECTION_STARTED")
		net.deliver(3, protocol.Control{Type: protocol.OKType, FromID: 3})
		waitLeader(t, n2.e, 2)
		if handler.contains("WD_ELECTION_OK_RECV") {
			t.Fatalf("stale OK from down peer was accepted; output:\n%s", handler.String())
		}
	})

	t.Run("stale election fenced until recovery", func(t *testing.T) {
		handler := &captureHandler{}
		net := newFakeNetwork(1, 2, 3)
		peers := map[int]string{1: "n1", 2: "n2", 3: "n3"}
		n1 := startFakeElection(t, 1, peers, net, slog.New(handler))
		n2 := startFakeElection(t, 2, peers, net, slog.New(handler))
		n3 := startFakeElection(t, 3, peers, net, slog.New(handler))
		waitLeader(t, n1.e, 3)
		waitLeader(t, n2.e, 3)
		waitLeader(t, n3.e, 3)

		n1.cancel()
		waitFakeStopped(t, n1)
		event := mesh.ConnectivityEvent{Kind: mesh.ConnectivityDown, PeerID: 1, Generation: 1}
		for _, n := range []*fakeElectionNode{n2, n3} {
			if !n.e.NotifyPeerEvent(context.Background(), event) {
				t.Fatal("peer event not delivered")
			}
		}

		handler.reset()
		stale := protocol.Control{Type: protocol.ElectionType, FromID: 1}
		net.deliver(2, stale)
		net.deliver(3, stale)
		time.Sleep(2 * elTestTimeout)
		if handler.contains("WD_ELECTION_OK_SENT") {
			t.Fatalf("stale ELECTION from down peer got an OK; output:\n%s", handler.String())
		}
		for _, n := range []*fakeElectionNode{n2, n3} {
			if got := n.e.Leader(); got != 3 {
				t.Fatalf("leader = %d after stale ELECTION, want 3", got)
			}
		}

		up := mesh.ConnectivityEvent{Kind: mesh.ConnectivityUp, PeerID: 1, Generation: 2, PrevGeneration: 1}
		for _, n := range []*fakeElectionNode{n2, n3} {
			if !n.e.NotifyPeerEvent(context.Background(), up) {
				t.Fatal("peer event not delivered")
			}
		}
		handler.reset()
		net.deliver(3, stale)
		waitLogEvent(t, handler, "WD_ELECTION_OK_SENT")
	})
}

func TestSimultaneousElectionsConverge(t *testing.T) {
	cluster := startMeshElectionCluster(t, []int{1, 2, 3}, testutil.DiscardLogger())
	for id, node := range cluster.nodes {
		waitLeader(t, node.e, 3)
		change := nextLeaderChange(t, node.e.LeaderChanges())
		if change.OldLeader != 0 || change.NewLeader != 3 {
			t.Fatalf("node %d first change = %+v, want {0 3}", id, change)
		}
	}

	for _, node := range cluster.nodes {
		expectNoLeaderChange(t, node.e.LeaderChanges(), 2*elTestTimeout)
	}
	for id, node := range cluster.nodes {
		if got := node.e.Leader(); got != 3 {
			t.Fatalf("node %d leader = %d after quiet window, want 3", id, got)
		}
	}
}

func TestRejoin(t *testing.T) {
	up := mesh.ConnectivityEvent{Kind: mesh.ConnectivityUp, PeerID: 3, Generation: 2, PrevGeneration: 1}
	electionFrom1 := protocol.Control{Type: protocol.ElectionType, FromID: 1}

	cases := []struct {
		name           string
		checkObserving bool
		stimulus       *protocol.Control
		quietWindow    time.Duration
	}{
		{"higher id does not steal leadership", true, nil, elTestObserver + elTestTimeout},
		{"stale election from lower peer does not reelect", false, &electionFrom1, 2 * elTestTimeout},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			net, n1, n2 := convergedOn2(t)

			n3 := startFakeElection(t, 3, map[int]string{1: "n1", 2: "n2", 3: "n3"}, net, testutil.DiscardLogger())
			if tc.checkObserving {
				if got := n3.e.Leader(); got != 0 {
					t.Fatalf("rejoined leader = %d, want 0 while observing", got)
				}
			}

			if !n2.e.NotifyPeerEvent(context.Background(), up) {
				t.Fatal("peer event not delivered")
			}
			change := nextLeaderChange(t, n3.e.LeaderChanges())
			if change.OldLeader != 0 || change.NewLeader != 2 {
				t.Fatalf("rejoined change = %+v, want {0 2}", change)
			}
			waitLeader(t, n3.e, 2)

			if tc.stimulus != nil {
				net.controls[3] <- *tc.stimulus
			}
			expectNoLeaderChange(t, n3.e.LeaderChanges(), tc.quietWindow)
			if got := n3.e.Leader(); got != 2 {
				t.Fatalf("leadership stolen: leader = %d, want 2", got)
			}
			waitLeader(t, n1.e, 2)
			waitLeader(t, n2.e, 2)
		})
	}
}

func TestObserverPeriod(t *testing.T) {
	t.Run("expires without coordinator", func(t *testing.T) {
		net := newFakeNetwork(3)
		e := NewElection(3, map[int]string{3: "n3"}, net.sender(3), elTestConfig(), testutil.DiscardLogger())
		ctx, cancel := context.WithCancel(context.Background())
		runErr := make(chan error, 1)
		go func() { runErr <- e.Run(ctx, net.controls[3]) }()
		defer cancel()

		time.Sleep(elTestObserver / 2)
		if got := e.Leader(); got != 0 {
			t.Fatalf("leader = %d before observer period expired, want 0", got)
		}
		select {
		case lc := <-e.LeaderChanges():
			t.Fatalf("leader change %+v before observer period expired", lc)
		default:
		}
		waitLeader(t, e, 3)
	})

	t.Run("zero starts immediately", func(t *testing.T) {
		net := newFakeNetwork(1, 2)
		peers := map[int]string{1: "n1", 2: "n2"}
		cfg := ElectionConfig{Timeout: elTestTimeout, ObserverPeriod: 0}
		e := NewElection(2, peers, net.sender(2), cfg, testutil.DiscardLogger())

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		runErr := make(chan error, 1)
		go func() { runErr <- e.Run(ctx, net.controls[2]) }()

		waitLeader(t, e, 2)
		change := nextLeaderChange(t, e.LeaderChanges())
		if change != (LeaderChange{OldLeader: 0, NewLeader: 2}) {
			t.Fatalf("leader change = %+v, want {0 2}", change)
		}
		cancel()
		<-runErr
	})
}

func TestElectionLogsVocabulary(t *testing.T) {
	handler := &captureHandler{}
	cluster := startMeshElectionCluster(t, []int{1, 2, 3}, slog.New(handler))
	for _, node := range cluster.nodes {
		waitLeader(t, node.e, 3)
	}

	cluster.nodes[3].stop(t)

	waitLogEvent(t, handler, "WD_REJOIN_OBSERVER")
	waitLogEvent(t, handler, "WD_ELECTION_STARTED")
	waitLogEvent(t, handler, "WD_ELECTION_OK_SENT")
	waitLogEvent(t, handler, "WD_ELECTION_OK_RECV")
	waitLogEvent(t, handler, "WD_COORDINATOR_ANNOUNCED")
	waitLeader(t, cluster.nodes[1].e, 2)
	waitLeader(t, cluster.nodes[2].e, 2)
}

func TestRunClosesLeaderChanges(t *testing.T) {
	t.Run("on cancel", func(t *testing.T) {
		net := newFakeNetwork(1, 2)
		peers := map[int]string{1: "n1", 2: "n2"}
		node := startFakeElection(t, 1, peers, net, testutil.DiscardLogger())

		node.cancel()
		waitFakeStopped(t, node)

		select {
		case _, ok := <-node.e.LeaderChanges():
			if ok {
				t.Fatal("leader changes still open after Run returned")
			}
		case <-time.After(elTestDeadline):
			t.Fatal("leader changes never closed")
		}

		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		event := mesh.ConnectivityEvent{Kind: mesh.ConnectivityDown, PeerID: 2, Generation: 1}
		if node.e.NotifyPeerEvent(ctx, event) {
			t.Fatal("peer event delivered after Run returned")
		}
	})

	t.Run("on invalid config", func(t *testing.T) {
		e := NewElection(1, map[int]string{1: "n1", 2: "n2"}, nil,
			ElectionConfig{Timeout: 0}, testutil.DiscardLogger())

		ctx := t.Context()
		if err := e.Run(ctx, make(chan protocol.Control)); err == nil {
			t.Fatal("Run() = nil, want config validation error")
		}

		select {
		case _, ok := <-e.LeaderChanges():
			if ok {
				t.Fatal("leader changes channel still open after Run returned")
			}
		case <-time.After(elTestDeadline):
			t.Fatal("leader changes channel never closed after Run returned")
		}
	})
}

func TestLowerCoordinatorReannouncesLeaderWithoutStealing(t *testing.T) {
	net := newFakeNetwork(1, 2, 3)
	peers := map[int]string{1: "n1", 2: "n2", 3: "n3"}
	n3 := startFakeElection(t, 3, peers, net, testutil.DiscardLogger())

	net.deliver(3, protocol.Control{Type: protocol.CoordinatorType, FromID: 2})
	waitLeader(t, n3.e, 2)
	nextLeaderChange(t, n3.e.LeaderChanges())

	net.deliver(3, protocol.Control{Type: protocol.CoordinatorType, FromID: 1})

	select {
	case msg := <-net.controls[1]:
		if msg != (protocol.Control{Type: protocol.CoordinatorType, FromID: 2}) {
			t.Fatalf("node 1 got %+v, want COORDINATOR(2)", msg)
		}
	case <-time.After(elTestDeadline):
		t.Fatal("node 1 did not receive re-announced COORDINATOR(2)")
	}
	if got := n3.e.Leader(); got != 2 {
		t.Fatalf("node 3 leader = %d, want 2 (must not steal leadership)", got)
	}
}

func TestStaleLeaderChallenged(t *testing.T) {
	electionFrom1 := protocol.Control{Type: protocol.ElectionType, FromID: 1}
	coordinatorFrom1 := protocol.Control{Type: protocol.CoordinatorType, FromID: 1}
	okFrom2 := protocol.Control{Type: protocol.OKType, FromID: 2}
	electionFrom2 := protocol.Control{Type: protocol.ElectionType, FromID: 2}

	cases := []struct {
		name        string
		stimulus    protocol.Control
		wantTo1     []protocol.Control
		wantTo3     []protocol.Control
		noExtraTo1  time.Duration
		finalLeader int
	}{
		{
			name:       "by election from lower peer",
			stimulus:   electionFrom1,
			wantTo1:    []protocol.Control{okFrom2},
			wantTo3:    []protocol.Control{electionFrom2},
			noExtraTo1: 100 * time.Millisecond,
		},
		{
			name:        "by coordinator from lower peer",
			stimulus:    coordinatorFrom1,
			finalLeader: 1,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			net, n2 := staleSecondHandCoordinator(t)

			net.deliver(2, tc.stimulus)

			for _, want := range tc.wantTo1 {
				if got := expectControl(t, net, 1); got != want {
					t.Fatalf("node 1 got %+v, want %+v", got, want)
				}
			}
			for _, want := range tc.wantTo3 {
				if got := expectControl(t, net, 3); got != want {
					t.Fatalf("node 3 got %+v, want %+v", got, want)
				}
			}
			if tc.noExtraTo1 > 0 {
				time.Sleep(tc.noExtraTo1)
				if got := len(net.controls[1]); got != 0 {
					t.Fatalf("node 1 received %d extra messages, want none", got)
				}
			}
			if tc.finalLeader != 0 {
				waitLeader(t, n2.e, tc.finalLeader)
			}
		})
	}
}

// TestLiveLeaderPastConfirmationWindow covers a live leader whose own
// confirmation window expired: it needs no external confirmation of its own
// liveness, so it answers a stale ELECTION with OK plus a self COORDINATOR
// and a lower COORDINATOR with a self re-announce, holding leadership in
// both cases.
func TestLiveLeaderPastConfirmationWindow(t *testing.T) {
	electionFrom1 := protocol.Control{Type: protocol.ElectionType, FromID: 1}
	coordinatorFrom1 := protocol.Control{Type: protocol.CoordinatorType, FromID: 1}
	okFrom3 := protocol.Control{Type: protocol.OKType, FromID: 3}
	coordinatorFrom3 := protocol.Control{Type: protocol.CoordinatorType, FromID: 3}

	cases := []struct {
		name     string
		stimulus protocol.Control
		wantTo1  []protocol.Control
	}{
		{"reannounces self on stale election", electionFrom1, []protocol.Control{okFrom3, coordinatorFrom3}},
		{"keeps leadership against lower coordinator", coordinatorFrom1, []protocol.Control{coordinatorFrom3}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			net, n3 := liveLeaderPastWindow(t)

			net.deliver(3, tc.stimulus)

			for _, want := range tc.wantTo1 {
				if got := expectControl(t, net, 1); got != want {
					t.Fatalf("node 1 got %+v, want %+v", got, want)
				}
			}
			expectNoLeaderChange(t, n3.e.LeaderChanges(), 2*elTestTimeout)
			if got := n3.e.Leader(); got != 3 {
				t.Fatalf("leader = %d, want 3", got)
			}
		})
	}
}
