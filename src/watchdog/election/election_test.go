package election_test

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"tp-wikimedia/watchdog/election"
	"tp-wikimedia/watchdog/internal/testutil"
	"tp-wikimedia/watchdog/mesh"
	"tp-wikimedia/watchdog/protocol"
	"tp-wikimedia/watchdog/testutils"
)

// TestCoordinatorDownTriggersReelection: plain convergence to the highest ID
// is covered by TestSimultaneousElectionsConverge; this test documents the
// re-election path after the coordinator goes down.
func TestCoordinatorDownTriggersReelection(t *testing.T) {
	cluster := testutils.StartMeshElectionCluster(t, []int{1, 2, 3}, testutil.DiscardLogger())
	for _, node := range cluster.Nodes {
		testutils.WaitLeader(t, node.E, 3)
	}

	cluster.Nodes[3].Stop(t)

	testutils.WaitLeader(t, cluster.Nodes[1].E, 2)
	testutils.WaitLeader(t, cluster.Nodes[2].E, 2)

	for _, id := range []int{1, 2} {
		first := testutils.NextLeaderChange(t, cluster.Nodes[id].E.LeaderChanges())
		if first.OldLeader != 0 || first.NewLeader != 3 {
			t.Fatalf("node %d first change = %+v, want {0 3}", id, first)
		}
		second := testutils.NextLeaderChange(t, cluster.Nodes[id].E.LeaderChanges())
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
		net := testutils.NewFakeNetwork(1, 2, 3)
		peers := map[int]string{1: "n1", 2: "n2", 3: "n3"}
		n1 := testutils.StartFakeElection(t, 1, peers, net, testutil.DiscardLogger())
		n2 := testutils.StartFakeElection(t, 2, peers, net, testutil.DiscardLogger())

		coordinator := protocol.Control{Type: protocol.CoordinatorType, FromID: 3}
		net.Deliver(1, coordinator)
		net.Deliver(2, coordinator)
		for _, n := range []*testutils.FakeElectionNode{n1, n2} {
			testutils.WaitLeader(t, n.E, 3)
			change := testutils.NextLeaderChange(t, n.E.LeaderChanges())
			if change.OldLeader != 0 || change.NewLeader != 3 {
				t.Fatalf("first change = %+v, want {0 3}", change)
			}
		}

		event := mesh.ConnectivityEvent{Kind: mesh.ConnectivityDown, PeerID: 3, Generation: 1}
		if !n1.E.NotifyPeerEvent(context.Background(), event) || !n2.E.NotifyPeerEvent(context.Background(), event) {
			t.Fatal("peer event not delivered")
		}
		testutils.WaitLeader(t, n1.E, 2)
		testutils.WaitLeader(t, n2.E, 2)

		net.Deliver(1, coordinator)
		net.Deliver(2, coordinator)
		testutils.ExpectNoLeaderChangeTo(t, n1.E.LeaderChanges(), 3, 2*testutils.ElTestTimeout)
		if got := n1.E.Leader(); got != 2 {
			t.Fatalf("leader = %d after stale coordinator, want 2", got)
		}

		up := mesh.ConnectivityEvent{Kind: mesh.ConnectivityUp, PeerID: 3, Generation: 2, PrevGeneration: 1}
		if !n1.E.NotifyPeerEvent(context.Background(), up) || !n2.E.NotifyPeerEvent(context.Background(), up) {
			t.Fatal("peer event not delivered")
		}
		deadline := time.Now().Add(testutils.ElTestDeadline)
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for {
			net.Deliver(1, coordinator)
			net.Deliver(2, coordinator)
			if n1.E.Leader() == 3 && n2.E.Leader() == 3 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("coordinator from recovered peer not accepted: leaders = %d, %d",
					n1.E.Leader(), n2.E.Leader())
			}
			<-ticker.C
		}
	})

	t.Run("stale ok fenced", func(t *testing.T) {
		handler := &testutils.CaptureHandler{}
		net := testutils.NewFakeNetwork(2, 3)
		peers := map[int]string{2: "n2", 3: "n3"}
		n2 := testutils.StartFakeElection(t, 2, peers, net, slog.New(handler))

		event := mesh.ConnectivityEvent{Kind: mesh.ConnectivityDown, PeerID: 3, Generation: 1}
		if !n2.E.NotifyPeerEvent(context.Background(), event) {
			t.Fatal("peer event not delivered")
		}
		testutils.WaitLogEvent(t, handler, "WD_ELECTION_STARTED")
		net.Deliver(3, protocol.Control{Type: protocol.OKType, FromID: 3})
		testutils.WaitLeader(t, n2.E, 2)
		if handler.Contains("WD_ELECTION_OK_RECV") {
			t.Fatalf("stale OK from down peer was accepted; output:\n%s", handler.String())
		}
	})

	t.Run("stale election fenced until recovery", func(t *testing.T) {
		handler := &testutils.CaptureHandler{}
		net := testutils.NewFakeNetwork(1, 2, 3)
		peers := map[int]string{1: "n1", 2: "n2", 3: "n3"}
		n1 := testutils.StartFakeElection(t, 1, peers, net, slog.New(handler))
		n2 := testutils.StartFakeElection(t, 2, peers, net, slog.New(handler))
		n3 := testutils.StartFakeElection(t, 3, peers, net, slog.New(handler))
		testutils.WaitLeader(t, n1.E, 3)
		testutils.WaitLeader(t, n2.E, 3)
		testutils.WaitLeader(t, n3.E, 3)

		n1.Cancel()
		testutils.WaitFakeStopped(t, n1)
		event := mesh.ConnectivityEvent{Kind: mesh.ConnectivityDown, PeerID: 1, Generation: 1}
		for _, n := range []*testutils.FakeElectionNode{n2, n3} {
			if !n.E.NotifyPeerEvent(context.Background(), event) {
				t.Fatal("peer event not delivered")
			}
		}

		handler.Reset()
		stale := protocol.Control{Type: protocol.ElectionType, FromID: 1}
		net.Deliver(2, stale)
		net.Deliver(3, stale)
		time.Sleep(2 * testutils.ElTestTimeout)
		if handler.Contains("WD_ELECTION_OK_SENT") {
			t.Fatalf("stale ELECTION from down peer got an OK; output:\n%s", handler.String())
		}
		for _, n := range []*testutils.FakeElectionNode{n2, n3} {
			if got := n.E.Leader(); got != 3 {
				t.Fatalf("leader = %d after stale ELECTION, want 3", got)
			}
		}

		up := mesh.ConnectivityEvent{Kind: mesh.ConnectivityUp, PeerID: 1, Generation: 2, PrevGeneration: 1}
		for _, n := range []*testutils.FakeElectionNode{n2, n3} {
			if !n.E.NotifyPeerEvent(context.Background(), up) {
				t.Fatal("peer event not delivered")
			}
		}
		handler.Reset()
		net.Deliver(3, stale)
		testutils.WaitLogEvent(t, handler, "WD_ELECTION_OK_SENT")
	})
}

func TestSimultaneousElectionsConverge(t *testing.T) {
	cluster := testutils.StartMeshElectionCluster(t, []int{1, 2, 3}, testutil.DiscardLogger())
	for id, node := range cluster.Nodes {
		testutils.WaitLeader(t, node.E, 3)
		change := testutils.NextLeaderChange(t, node.E.LeaderChanges())
		if change.OldLeader != 0 || change.NewLeader != 3 {
			t.Fatalf("node %d first change = %+v, want {0 3}", id, change)
		}
	}

	for _, node := range cluster.Nodes {
		testutils.ExpectNoLeaderChange(t, node.E.LeaderChanges(), 2*testutils.ElTestTimeout)
	}
	for id, node := range cluster.Nodes {
		if got := node.E.Leader(); got != 3 {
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
		{"higher id does not steal leadership", true, nil, testutils.ElTestObserver + testutils.ElTestTimeout},
		{"stale election from lower peer does not reelect", false, &electionFrom1, 2 * testutils.ElTestTimeout},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			net, n1, n2 := testutils.ConvergedOn2(t)

			n3 := testutils.StartFakeElection(t, 3, map[int]string{1: "n1", 2: "n2", 3: "n3"}, net, testutil.DiscardLogger())
			if tc.checkObserving {
				if got := n3.E.Leader(); got != 0 {
					t.Fatalf("rejoined leader = %d, want 0 while observing", got)
				}
			}

			if !n2.E.NotifyPeerEvent(context.Background(), up) {
				t.Fatal("peer event not delivered")
			}
			change := testutils.NextLeaderChange(t, n3.E.LeaderChanges())
			if change.OldLeader != 0 || change.NewLeader != 2 {
				t.Fatalf("rejoined change = %+v, want {0 2}", change)
			}
			testutils.WaitLeader(t, n3.E, 2)

			if tc.stimulus != nil {
				net.Controls[3] <- *tc.stimulus
			}
			testutils.ExpectNoLeaderChange(t, n3.E.LeaderChanges(), tc.quietWindow)
			if got := n3.E.Leader(); got != 2 {
				t.Fatalf("leadership stolen: leader = %d, want 2", got)
			}
			testutils.WaitLeader(t, n1.E, 2)
			testutils.WaitLeader(t, n2.E, 2)
		})
	}
}

func TestObserverPeriod(t *testing.T) {
	t.Run("expires without coordinator", func(t *testing.T) {
		net := testutils.NewFakeNetwork(3)
		e := election.NewElection(3, map[int]string{3: "n3"}, net.Sender(3), testutils.ElTestConfig(), testutil.DiscardLogger())
		ctx, cancel := context.WithCancel(context.Background())
		runErr := make(chan error, 1)
		go func() { runErr <- e.Run(ctx, net.Controls[3]) }()
		defer cancel()

		time.Sleep(testutils.ElTestObserver / 2)
		if got := e.Leader(); got != 0 {
			t.Fatalf("leader = %d before observer period expired, want 0", got)
		}
		select {
		case lc := <-e.LeaderChanges():
			t.Fatalf("leader change %+v before observer period expired", lc)
		default:
		}
		testutils.WaitLeader(t, e, 3)
	})

	t.Run("zero starts immediately", func(t *testing.T) {
		net := testutils.NewFakeNetwork(1, 2)
		peers := map[int]string{1: "n1", 2: "n2"}
		cfg := election.ElectionConfig{Timeout: testutils.ElTestTimeout, ObserverPeriod: 0}
		e := election.NewElection(2, peers, net.Sender(2), cfg, testutil.DiscardLogger())

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		runErr := make(chan error, 1)
		go func() { runErr <- e.Run(ctx, net.Controls[2]) }()

		testutils.WaitLeader(t, e, 2)
		change := testutils.NextLeaderChange(t, e.LeaderChanges())
		if change != (election.LeaderChange{OldLeader: 0, NewLeader: 2}) {
			t.Fatalf("leader change = %+v, want {0 2}", change)
		}
		cancel()
		<-runErr
	})
}

func TestElectionLogsVocabulary(t *testing.T) {
	handler := &testutils.CaptureHandler{}
	cluster := testutils.StartMeshElectionCluster(t, []int{1, 2, 3}, slog.New(handler))
	for _, node := range cluster.Nodes {
		testutils.WaitLeader(t, node.E, 3)
	}

	cluster.Nodes[3].Stop(t)

	testutils.WaitLogEvent(t, handler, "WD_REJOIN_OBSERVER")
	testutils.WaitLogEvent(t, handler, "WD_ELECTION_STARTED")
	testutils.WaitLogEvent(t, handler, "WD_ELECTION_OK_SENT")
	testutils.WaitLogEvent(t, handler, "WD_ELECTION_OK_RECV")
	testutils.WaitLogEvent(t, handler, "WD_COORDINATOR_ANNOUNCED")
	testutils.WaitLeader(t, cluster.Nodes[1].E, 2)
	testutils.WaitLeader(t, cluster.Nodes[2].E, 2)
}

func TestRunClosesLeaderChanges(t *testing.T) {
	t.Run("on cancel", func(t *testing.T) {
		net := testutils.NewFakeNetwork(1, 2)
		peers := map[int]string{1: "n1", 2: "n2"}
		node := testutils.StartFakeElection(t, 1, peers, net, testutil.DiscardLogger())

		node.Cancel()
		testutils.WaitFakeStopped(t, node)

		select {
		case _, ok := <-node.E.LeaderChanges():
			if ok {
				t.Fatal("leader changes still open after Run returned")
			}
		case <-time.After(testutils.ElTestDeadline):
			t.Fatal("leader changes never closed")
		}

		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		event := mesh.ConnectivityEvent{Kind: mesh.ConnectivityDown, PeerID: 2, Generation: 1}
		if node.E.NotifyPeerEvent(ctx, event) {
			t.Fatal("peer event delivered after Run returned")
		}
	})

	t.Run("on invalid config", func(t *testing.T) {
		e := election.NewElection(1, map[int]string{1: "n1", 2: "n2"}, nil,
			election.ElectionConfig{Timeout: 0}, testutil.DiscardLogger())

		ctx := t.Context()
		if err := e.Run(ctx, make(chan protocol.Control)); err == nil {
			t.Fatal("Run() = nil, want config validation error")
		}

		select {
		case _, ok := <-e.LeaderChanges():
			if ok {
				t.Fatal("leader changes channel still open after Run returned")
			}
		case <-time.After(testutils.ElTestDeadline):
			t.Fatal("leader changes channel never closed after Run returned")
		}
	})
}

func TestLowerCoordinatorReannouncesLeaderWithoutStealing(t *testing.T) {
	net := testutils.NewFakeNetwork(1, 2, 3)
	peers := map[int]string{1: "n1", 2: "n2", 3: "n3"}
	n3 := testutils.StartFakeElection(t, 3, peers, net, testutil.DiscardLogger())

	net.Deliver(3, protocol.Control{Type: protocol.CoordinatorType, FromID: 2})
	testutils.WaitLeader(t, n3.E, 2)
	testutils.NextLeaderChange(t, n3.E.LeaderChanges())

	net.Deliver(3, protocol.Control{Type: protocol.CoordinatorType, FromID: 1})

	select {
	case msg := <-net.Controls[1]:
		if msg != (protocol.Control{Type: protocol.CoordinatorType, FromID: 2}) {
			t.Fatalf("node 1 got %+v, want COORDINATOR(2)", msg)
		}
	case <-time.After(testutils.ElTestDeadline):
		t.Fatal("node 1 did not receive re-announced COORDINATOR(2)")
	}
	if got := n3.E.Leader(); got != 2 {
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
			net, n2 := testutils.StaleSecondHandCoordinator(t)

			net.Deliver(2, tc.stimulus)

			for _, want := range tc.wantTo1 {
				if got := testutils.ExpectControl(t, net, 1); got != want {
					t.Fatalf("node 1 got %+v, want %+v", got, want)
				}
			}
			for _, want := range tc.wantTo3 {
				if got := testutils.ExpectControl(t, net, 3); got != want {
					t.Fatalf("node 3 got %+v, want %+v", got, want)
				}
			}
			if tc.noExtraTo1 > 0 {
				time.Sleep(tc.noExtraTo1)
				if got := len(net.Controls[1]); got != 0 {
					t.Fatalf("node 1 received %d extra messages, want none", got)
				}
			}
			if tc.finalLeader != 0 {
				testutils.WaitLeader(t, n2.E, tc.finalLeader)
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
			net, n3 := testutils.LiveLeaderPastWindow(t)

			net.Deliver(3, tc.stimulus)

			for _, want := range tc.wantTo1 {
				if got := testutils.ExpectControl(t, net, 1); got != want {
					t.Fatalf("node 1 got %+v, want %+v", got, want)
				}
			}
			testutils.ExpectNoLeaderChange(t, n3.E.LeaderChanges(), 2*testutils.ElTestTimeout)
			if got := n3.E.Leader(); got != 3 {
				t.Fatalf("leader = %d, want 3", got)
			}
		})
	}
}
