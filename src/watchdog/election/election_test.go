package election

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"tp-wikimedia/watchdog/internal/testutil"
	"tp-wikimedia/watchdog/mesh"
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

// --- State-machine harness: fake ControlSender + test-owned control channel.

// fakeNetwork wires elections in memory: every Send delivers the message on
// the destination's control channel, mimicking the TCP mesh without sockets.
type fakeNetwork struct {
	controls map[int]chan protocol.Control
}

func newFakeNetwork(ids ...int) *fakeNetwork {
	n := &fakeNetwork{controls: make(map[int]chan protocol.Control, len(ids))}
	for _, id := range ids {
		n.controls[id] = make(chan protocol.Control, 64)
	}
	return n
}

func (n *fakeNetwork) sender(fromID int) *networkSender {
	return &networkSender{net: n, fromID: fromID}
}

// deliver injects a control as if it came from peer fromID, e.g. a late
// message from a peer whose process is already gone.
func (n *fakeNetwork) deliver(fromID int, msg protocol.Control) {
	n.controls[fromID] <- msg
}

type networkSender struct {
	net    *fakeNetwork
	fromID int
}

func (s *networkSender) Send(ctx context.Context, toID int, msg protocol.Control) bool {
	ch, ok := s.net.controls[toID]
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

type fakeElectionNode struct {
	e        *Election
	controls chan protocol.Control
	cancel   context.CancelFunc
	runErr   chan error
}

func startFakeElection(t *testing.T, id int, peers map[int]string, net *fakeNetwork,
	logger *slog.Logger) *fakeElectionNode {
	t.Helper()
	e := NewElection(id, peers, net.sender(id), elTestConfig(), logger)
	ctx, cancel := context.WithCancel(context.Background())
	runErr := make(chan error, 1)
	go func() { runErr <- e.Run(ctx, net.controls[id]) }()
	t.Cleanup(func() { cancel() })
	return &fakeElectionNode{e: e, controls: net.controls[id], cancel: cancel, runErr: runErr}
}

func waitFakeStopped(t *testing.T, n *fakeElectionNode) {
	t.Helper()
	select {
	case err := <-n.runErr:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run() = %v, want context.Canceled", err)
		}
	case <-time.After(elTestDeadline):
		t.Fatal("Run did not return after cancel")
	}
}

// --- Integration harness: real PeerMesh carrying the election traffic.

type meshElectionNode struct {
	e       *Election
	cancel  context.CancelFunc
	meshErr chan error
	elErr   chan error
}

type meshElectionCluster struct {
	nodes map[int]*meshElectionNode
	addrs map[int]string
}

// startMeshElectionCluster binds 127.0.0.1:0 listeners before building the
// cluster, so addresses are known without reserving ports racily. Every node
// forwards its connectivity events into its election, like the production
// watchdog.
func startMeshElectionCluster(t *testing.T, ids []int, logger *slog.Logger) *meshElectionCluster {
	t.Helper()
	listeners := make(map[int]net.Listener, len(ids))
	peers := make(map[int]string, len(ids))
	for _, id := range ids {
		ln := listenTCP(t)
		listeners[id] = ln
		peers[id] = ln.Addr().String()
	}
	cluster := &meshElectionCluster{nodes: make(map[int]*meshElectionNode, len(ids)), addrs: peers}
	for _, id := range ids {
		pm := mesh.NewPeerMesh(id, 1, peers, listeners[id], mesh.MeshConfig{
			ReconnectInterval: 20 * time.Millisecond,
			KeepAlive:         50 * time.Millisecond,
			HandshakeTimeout:  500 * time.Millisecond,
		}, logger)
		e := NewElection(id, peers, pm, elTestConfig(), logger)
		ctx, cancel := context.WithCancel(context.Background())
		meshErr := make(chan error, 1)
		elErr := make(chan error, 1)
		go func() { meshErr <- pm.Run(ctx) }()
		go func() { elErr <- e.Run(ctx, pm.Controls()) }()
		go func() {
			for ev := range pm.Events() {
				e.NotifyPeerEvent(ctx, ev)
			}
		}()
		cluster.nodes[id] = &meshElectionNode{e: e, cancel: cancel,
			meshErr: meshErr, elErr: elErr}
		t.Cleanup(func() { cancel() })
	}
	return cluster
}

// stop stops a node's mesh and election and waits for both to return,
// mimicking a process crash.
func (n *meshElectionNode) stop(t *testing.T) {
	t.Helper()
	n.cancel()
	select {
	case err := <-n.meshErr:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("mesh Run() = %v, want context.Canceled", err)
		}
	case <-time.After(elTestDeadline):
		t.Fatal("mesh Run did not return after cancel")
	}
	select {
	case err := <-n.elErr:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("election Run() = %v, want context.Canceled", err)
		}
	case <-time.After(elTestDeadline):
		t.Fatal("election Run did not return after cancel")
	}
}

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

	// The change after clearing the fallen leader remembers the previous
	// one: {3 2}, not {0 2}.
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

func TestRejoin(t *testing.T) {
	t.Run("higher id does not steal leadership", func(t *testing.T) {
		net, n1, n2 := convergedOn2(t)

		n3 := startFakeElection(t, 3, map[int]string{1: "n1", 2: "n2", 3: "n3"}, net, testutil.DiscardLogger())
		if got := n3.e.Leader(); got != 0 {
			t.Fatalf("rejoined leader = %d, want 0 while observing", got)
		}

		up := mesh.ConnectivityEvent{Kind: mesh.ConnectivityUp, PeerID: 3, Generation: 2, PrevGeneration: 1}
		if !n2.e.NotifyPeerEvent(context.Background(), up) {
			t.Fatal("peer event not delivered")
		}
		change := nextLeaderChange(t, n3.e.LeaderChanges())
		if change.OldLeader != 0 || change.NewLeader != 2 {
			t.Fatalf("rejoined change = %+v, want {0 2}", change)
		}
		if got := n3.e.Leader(); got != 2 {
			t.Fatalf("rejoined leader = %d, want 2", got)
		}

		expectNoLeaderChange(t, n3.e.LeaderChanges(), elTestObserver+elTestTimeout)
		if got := n3.e.Leader(); got != 2 {
			t.Fatalf("leadership stolen: leader = %d, want 2", got)
		}
		waitLeader(t, n1.e, 2)
		waitLeader(t, n2.e, 2)
	})

	t.Run("stale election from lower peer does not reelect", func(t *testing.T) {
		net, n1, n2 := convergedOn2(t)

		n3 := startFakeElection(t, 3, map[int]string{1: "n1", 2: "n2", 3: "n3"}, net, testutil.DiscardLogger())
		up := mesh.ConnectivityEvent{Kind: mesh.ConnectivityUp, PeerID: 3, Generation: 2, PrevGeneration: 1}
		if !n2.e.NotifyPeerEvent(context.Background(), up) {
			t.Fatal("peer event not delivered")
		}
		change := nextLeaderChange(t, n3.e.LeaderChanges())
		if change.OldLeader != 0 || change.NewLeader != 2 {
			t.Fatalf("rejoined change = %+v, want {0 2}", change)
		}
		waitLeader(t, n3.e, 2)

		net.controls[3] <- protocol.Control{Type: protocol.ElectionType, FromID: 1}

		expectNoLeaderChange(t, n3.e.LeaderChanges(), 2*elTestTimeout)
		if got := n3.e.Leader(); got != 2 {
			t.Fatalf("leadership stolen by stale ELECTION: leader = %d, want 2", got)
		}
		waitLeader(t, n1.e, 2)
		waitLeader(t, n2.e, 2)
	})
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

// captureHandler accumulates several nodes' log records into a
// concurrency-safe buffer.
type captureHandler struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (h *captureHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *captureHandler) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.buf.WriteString(r.Message)
	h.buf.WriteByte(' ')
	r.Attrs(func(a slog.Attr) bool {
		h.buf.WriteString(a.Key)
		h.buf.WriteByte('=')
		h.buf.WriteString(a.Value.String())
		h.buf.WriteByte(' ')
		return true
	})
	h.buf.WriteByte('\n')
	return nil
}

func (h *captureHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *captureHandler) WithGroup(string) slog.Handler      { return h }

func (h *captureHandler) contains(sub string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return strings.Contains(h.buf.String(), sub)
}

func (h *captureHandler) reset() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.buf.Reset()
}

func (h *captureHandler) String() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.buf.String()
}

func waitLogEvent(t *testing.T, h *captureHandler, event string) {
	t.Helper()
	deadline := time.NewTimer(elTestDeadline)
	defer deadline.Stop()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for !h.contains(event) {
		select {
		case <-ticker.C:
		case <-deadline.C:
			t.Fatalf("event %s never logged; output:\n%s", event, h.String())
		}
	}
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

func TestStaleLeaderChallenged(t *testing.T) {
	t.Run("by election from lower peer", func(t *testing.T) {
		net, _ := staleSecondHandCoordinator(t)

		net.deliver(2, protocol.Control{Type: protocol.ElectionType, FromID: 1})

		select {
		case msg := <-net.controls[1]:
			if msg != (protocol.Control{Type: protocol.OKType, FromID: 2}) {
				t.Fatalf("node 1 got %+v, want OK(2)", msg)
			}
		case <-time.After(elTestDeadline):
			t.Fatal("node 1 did not receive OK(2)")
		}
		select {
		case msg := <-net.controls[3]:
			if msg != (protocol.Control{Type: protocol.ElectionType, FromID: 2}) {
				t.Fatalf("node 3 got %+v, want ELECTION(2)", msg)
			}
		case <-time.After(elTestDeadline):
			t.Fatal("node 3 did not receive challenge ELECTION(2)")
		}

		time.Sleep(100 * time.Millisecond)
		if got := len(net.controls[1]); got != 0 {
			t.Fatalf("node 1 received %d extra messages, want none (no COORDINATOR re-announce)", got)
		}
	})

	t.Run("by coordinator from lower peer", func(t *testing.T) {
		net, n2 := staleSecondHandCoordinator(t)

		net.deliver(2, protocol.Control{Type: protocol.CoordinatorType, FromID: 1})
		waitLeader(t, n2.e, 1)
	})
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

// TestLiveLeaderPastConfirmationWindow covers a live leader whose own
// confirmation window expired: it needs no external confirmation of its own
// liveness, so it re-announces itself instead of challenging or yielding to
// a lower ID.
func TestLiveLeaderPastConfirmationWindow(t *testing.T) {
	t.Run("reannounces self on stale election", func(t *testing.T) {
		net, n3 := liveLeaderPastWindow(t)

		net.deliver(3, protocol.Control{Type: protocol.ElectionType, FromID: 1})

		select {
		case msg := <-net.controls[1]:
			if msg != (protocol.Control{Type: protocol.OKType, FromID: 3}) {
				t.Fatalf("node 1 got %+v, want OK(3)", msg)
			}
		case <-time.After(elTestDeadline):
			t.Fatal("node 1 did not receive OK(3)")
		}
		select {
		case msg := <-net.controls[1]:
			if msg != (protocol.Control{Type: protocol.CoordinatorType, FromID: 3}) {
				t.Fatalf("node 1 got %+v, want COORDINATOR(3)", msg)
			}
		case <-time.After(elTestDeadline):
			t.Fatal("node 1 did not receive re-announced COORDINATOR(3)")
		}

		expectNoLeaderChange(t, n3.e.LeaderChanges(), 2*elTestTimeout)
		if got := n3.e.Leader(); got != 3 {
			t.Fatalf("leader = %d, want 3 (live leader must not challenge itself)", got)
		}
	})

	t.Run("keeps leadership against lower coordinator", func(t *testing.T) {
		net, n3 := liveLeaderPastWindow(t)

		net.deliver(3, protocol.Control{Type: protocol.CoordinatorType, FromID: 1})

		select {
		case msg := <-net.controls[1]:
			if msg != (protocol.Control{Type: protocol.CoordinatorType, FromID: 3}) {
				t.Fatalf("node 1 got %+v, want COORDINATOR(3)", msg)
			}
		case <-time.After(elTestDeadline):
			t.Fatal("node 1 did not receive re-announced COORDINATOR(3)")
		}
		expectNoLeaderChange(t, n3.e.LeaderChanges(), 2*elTestTimeout)
		if got := n3.e.Leader(); got != 3 {
			t.Fatalf("leader = %d, want 3 (live leader must not yield to a lower ID)", got)
		}
	})
}
