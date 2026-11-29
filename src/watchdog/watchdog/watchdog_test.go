package watchdog

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"tp-wikimedia/common/ready"
	"tp-wikimedia/watchdog/election"
	"tp-wikimedia/watchdog/executor"
	"tp-wikimedia/watchdog/internal/testutil"
	"tp-wikimedia/watchdog/leadership"
	"tp-wikimedia/watchdog/mesh"
	"tp-wikimedia/watchdog/monitor"
	"tp-wikimedia/watchdog/protocol"
)

// discardSender drops every control message; the stress test only needs the
// election's sends to fail fast, exactly as if every peer were disconnected.
type discardSender struct{}

func (discardSender) Send(context.Context, int, protocol.Control) bool { return false }

// syncBuffer makes bytes.Buffer safe for concurrent slog output.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func redirectReady(t *testing.T) {
	t.Helper()
	ready.Path = t.TempDir() + "/ready"
}

// openSocket reserves a TCP control socket, retrying the bind so a restarted
// watchdog can reuse its previous port once the old listener is closed.
func openSocket(t *testing.T, wantPort int) (net.Listener, string) {
	t.Helper()
	for attempt := 0; attempt < 50; attempt++ {
		tcp, err := net.Listen("tcp4", fmt.Sprintf("127.0.0.1:%d", wantPort))
		if err != nil {
			if wantPort != 0 {
				continue
			}
			t.Fatalf("listen tcp: %v", err)
		}
		return tcp, tcp.Addr().String()
	}
	t.Fatalf("could not bind port %d", wantPort)
	return nil, ""
}

type watchdogHandle struct {
	wd       *Watchdog
	addr     string
	cancel   context.CancelFunc
	done     <-chan error
	stopOnce sync.Once
}

// stop cancels the watchdog and waits for run to return exactly once, so
// both the test body and the cleanup can call it safely.
func (h *watchdogHandle) stop() error {
	var err error
	h.stopOnce.Do(func() {
		h.cancel()
		err = <-h.done
	})
	return err
}

func wdTestConfig(id int, peers map[int]string, controlPort int) Config {
	return Config{
		ID:    id,
		Peers: peers,
		Mesh: mesh.MeshConfig{
			ReconnectInterval: 20 * time.Millisecond,
			KeepAlive:         50 * time.Millisecond,
			HandshakeTimeout:  500 * time.Millisecond,
		},
		Election: election.ElectionConfig{
			Timeout:        800 * time.Millisecond,
			ObserverPeriod: 150 * time.Millisecond,
		},
		Monitor: monitor.MonitorConfig{
			Interval:         15 * time.Millisecond,
			Timeout:          10 * time.Millisecond,
			NoProgressWindow: time.Hour,
			MissedPings:      2,
		},
		Executor: executor.ExecutorConfig{
			StartGrace:         time.Hour,
			RestartCooldown:    10 * time.Millisecond,
			FailBackoff:        time.Hour,
			MaxRestartAttempts: 5,
		},
		ControlPort: controlPort,
	}
}

// startCluster reserves one control socket per id, builds the shared peer
// map and launches one watchdog per id through the internal run helper.
func startCluster(t *testing.T, ids []int, generation uint64, logger *slog.Logger) map[int]*watchdogHandle {
	return startClusterWithNodes(t, ids, generation, logger, nil, nil)
}

// startClusterWithNodes additionally wires every watchdog with the same
// monitored node list and a per-id container controller (nil entries get
// none).
func startClusterWithNodes(t *testing.T, ids []int, generation uint64, logger *slog.Logger,
	nodes []monitor.NodeTarget, controllers map[int]executor.ContainerController) map[int]*watchdogHandle {
	t.Helper()
	sockets := make(map[int]net.Listener, len(ids))
	addrs := make(map[int]string, len(ids))
	for _, id := range ids {
		tcp, addr := openSocket(t, 0)
		sockets[id] = tcp
		addrs[id] = addr
	}

	handles := make(map[int]*watchdogHandle, len(ids))
	for _, id := range ids {
		peers := make(map[int]string, len(addrs))
		for peerID, addr := range addrs {
			peers[peerID] = addr
		}
		cfg := wdTestConfig(id, peers, sockets[id].Addr().(*net.TCPAddr).Port)
		cfg.Monitor.Nodes = nodes
		containers := controllers[id]
		if containers == nil {
			containers = &testutil.FakeContainerController{}
		}
		wd := New(cfg, generation, logger, containers)
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func(tcp net.Listener) {
			done <- wd.run(ctx, tcp)
		}(sockets[id])
		handles[id] = &watchdogHandle{wd: wd, addr: addrs[id], cancel: cancel, done: done}
		t.Cleanup(func() {
			_ = handles[id].stop()
		})
	}
	return handles
}

func waitForLeader(t *testing.T, wd *Watchdog, want int) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if wd.Leader() == want {
			return
		}
		timer := time.NewTimer(10 * time.Millisecond)
		<-timer.C
	}
	t.Fatalf("leader did not converge to %d, current leader is %d", want, wd.Leader())
}

func waitFor(t *testing.T, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		timer := time.NewTimer(10 * time.Millisecond)
		<-timer.C
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func TestConsumeEventsClassifiesFatalErrors(t *testing.T) {
	redirectReady(t)
	wd := New(Config{ID: 1}, 1, slog.New(slog.NewTextHandler(&syncBuffer{}, nil)), nil)
	closedLoop := func(errs <-chan error) eventLoop {
		events := make(chan mesh.ConnectivityEvent)
		close(events)
		changes := make(chan election.LeaderChange)
		close(changes)
		return eventLoop{
			events:  events,
			changes: changes,
			notify:  func(context.Context, mesh.ConnectivityEvent) bool { return true },
			errs:    errs,
		}
	}
	t.Run("component error while parent alive is fatal", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		boom := errors.New("mesh exploded")
		errs := make(chan error, 2)
		errs <- boom
		close(errs)

		runErr, fatal := wd.consumeEvents(ctx, cancel, closedLoop(errs), leadership.NewTracker(nil))

		if !fatal {
			t.Fatalf("expected fatal classification, runErr=%v", runErr)
		}
		if !errors.Is(runErr, boom) {
			t.Fatalf("expected component error %v, got %v", boom, runErr)
		}
	})

	t.Run("context error after parent cancel is graceful", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		errs := make(chan error, 2)
		errs <- context.Canceled
		close(errs)

		runErr, fatal := wd.consumeEvents(ctx, cancel, closedLoop(errs), leadership.NewTracker(nil))

		if fatal {
			t.Fatalf("expected graceful classification, runErr=%v", runErr)
		}
		if !errors.Is(runErr, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", runErr)
		}
	})
}

// TestWatchdogDrainsLeaderChangesAndPeerEventsConcurrently is a stress test
// for the event loop: it drives both channels past their capacity (16) at
// once — the election publishes almost 40 leader changes while 40
// connectivity events are forwarded — and asserts the run makes progress and
// terminates. With leader changes and event forwarding coupled in a single
// select loop this deadlocks: the election owner blocks publishing to a full
// leaderChanges channel, stops consuming peer events, and the loop blocks
// forwarding to a full election queue, so nobody drains leaderChanges.
func TestWatchdogDrainsLeaderChangesAndPeerEventsConcurrently(t *testing.T) {
	const (
		leaderSweep = 40 // coordinators injected → 39 leader changes (> 16)
		eventChurn  = 40 // connectivity events forwarded (> 16)
	)
	peers := make(map[int]string, leaderSweep)
	for id := 1; id <= leaderSweep; id++ {
		peers[id] = fmt.Sprintf("n%d", id)
	}
	e := election.NewElection(1, peers, discardSender{}, election.ElectionConfig{
		Timeout:        time.Hour, // keep the startup election from timing out
		ObserverPeriod: 0,         // launch the startup election immediately
	}, testutil.DiscardLogger())
	controls := make(chan protocol.Control, leaderSweep)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errs := make(chan error, 1)
	go func() {
		errs <- e.Run(ctx, controls)
		close(errs)
	}()

	// Fill the leader-change pipeline before the loop starts: every accepted
	// COORDINATOR publishes one change and publish #17 blocks the owner
	// until somebody drains the channel.
	for id := 2; id <= leaderSweep; id++ {
		controls <- protocol.Control{Type: protocol.CoordinatorType, FromID: uint32(id)}
	}

	// Peer 41 never coordinates, so its churn produces changes only via the
	// 40 forwarded connectivity events (> 16).
	events := make(chan mesh.ConnectivityEvent, eventChurn)
	for i := 0; i < eventChurn/2; i++ {
		events <- mesh.ConnectivityEvent{Kind: mesh.ConnectivityDown, PeerID: 41, Generation: 1}
		events <- mesh.ConnectivityEvent{Kind: mesh.ConnectivityUp, PeerID: 41, Generation: 2, PrevGeneration: 1}
	}
	close(events)

	wd := New(Config{ID: 1}, 1, testutil.DiscardLogger(), nil)
	var forwarded atomic.Int64
	loop := eventLoop{
		events:  events,
		changes: e.LeaderChanges(),
		notify: func(ctx context.Context, ev mesh.ConnectivityEvent) bool {
			forwarded.Add(1)
			return e.NotifyPeerEvent(ctx, ev)
		},
		errs: errs,
	}
	done := make(chan error, 1)
	go func() {
		runErr, _ := wd.consumeEvents(ctx, cancel, loop, leadership.NewTracker(nil))
		done <- runErr
	}()

	// Closing the control stream ends the election; the loop must still
	// drain everything pending and terminate.
	close(controls)

	select {
	case runErr := <-done:
		if !errors.Is(runErr, election.ErrControlsClosed) {
			t.Fatalf("consumeEvents() = %v, want election.ErrControlsClosed", runErr)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("consumeEvents did not finish: leader changes and peer events stalled each other")
	}
	if got := e.Leader(); got != leaderSweep {
		t.Fatalf("leader = %d, want %d: leader changes were not fully drained", got, leaderSweep)
	}
	if got := forwarded.Load(); got != eventChurn {
		t.Fatalf("forwarded %d connectivity events, want %d: events were not fully forwarded", got, eventChurn)
	}
}

func TestWatchdogElectsAndReelectsOverRealNetwork(t *testing.T) {
	redirectReady(t)
	logger := slog.New(slog.NewTextHandler(&syncBuffer{}, nil))

	handles := startCluster(t, []int{1, 2, 3}, 1, logger)

	waitForLeader(t, handles[1].wd, 3)
	waitForLeader(t, handles[2].wd, 3)
	waitForLeader(t, handles[3].wd, 3)

	if err := handles[3].stop(); err != nil {
		t.Fatalf("watchdog 3 did not stop cleanly: %v", err)
	}

	waitForLeader(t, handles[1].wd, 2)
	waitForLeader(t, handles[2].wd, 2)
}

func TestWatchdogRejoinObservesCurrentLeader(t *testing.T) {
	redirectReady(t)
	logger := slog.New(slog.NewTextHandler(&syncBuffer{}, nil))

	handles := startCluster(t, []int{1, 2, 3}, 1, logger)
	waitForLeader(t, handles[1].wd, 3)

	if err := handles[3].stop(); err != nil {
		t.Fatalf("watchdog 3 did not stop cleanly: %v", err)
	}
	waitForLeader(t, handles[1].wd, 2)
	waitForLeader(t, handles[2].wd, 2)

	// Restart 3 with a fresh generation on its old address. The mesh
	// reconnects, peers 1 and 2 report it up and the standing leader 2
	// re-announces itself, so the rejoined node accepts leader 2 instead of
	// electing itself.
	port, err := strconv.Atoi(strings.Split(handles[3].addr, ":")[1])
	if err != nil {
		t.Fatalf("parse port from %q: %v", handles[3].addr, err)
	}
	tcp, _ := openSocket(t, port)

	peers := make(map[int]string)
	for id, handle := range handles {
		peers[id] = handle.addr
	}
	cfg := wdTestConfig(3, peers, port)
	wd := New(cfg, 2, logger, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- wd.run(ctx, tcp)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})

	waitForLeader(t, wd, 2)
	if leader := handles[1].wd.Leader(); leader != 2 {
		t.Fatalf("watchdog 1 leader changed after rejoin: %d", leader)
	}
}

func TestWatchdogLogsEvents(t *testing.T) {
	redirectReady(t)
	logs := &syncBuffer{}
	logger := slog.New(slog.NewTextHandler(logs, nil))

	startCluster(t, []int{1}, 1, logger)

	waitFor(t, "event logs", func() bool {
		out := logs.String()
		return strings.Contains(out, "WD_STARTED") &&
			strings.Contains(out, "WD_COORDINATOR_ANNOUNCED") &&
			strings.Contains(out, "WD_LEADER_CHANGED")
	})
}

func TestWatchdogReadyOnlyAfterListeners(t *testing.T) {
	redirectReady(t)
	logger := slog.New(slog.NewTextHandler(&syncBuffer{}, nil))

	// Run must fail while the wildcard control port is taken; occupy it the
	// same way Run binds it, not through a loopback-only listener.
	occupied, _ := net.Listen("tcp4", ":0")
	defer occupied.Close()
	occupiedPort := occupied.Addr().(*net.TCPAddr).Port

	cfg := wdTestConfig(1, map[int]string{1: fmt.Sprintf("127.0.0.1:%d", occupiedPort)}, occupiedPort)
	wd := New(cfg, 1, logger, nil)
	if err := wd.Run(context.Background()); err == nil {
		t.Fatal("Run succeeded with an occupied control port")
	}
	if _, err := os.Stat(ready.Path); !os.IsNotExist(err) {
		t.Fatalf("ready file exists after failed Run: %v", err)
	}

	tcp, freeAddr := openSocket(t, 0)
	tcp.Close()
	freePort, err := strconv.Atoi(strings.Split(freeAddr, ":")[1])
	if err != nil {
		t.Fatalf("parse port from %q: %v", freeAddr, err)
	}
	cfg.Peers = map[int]string{1: freeAddr}
	cfg.ControlPort = freePort
	wd = New(cfg, 1, logger, nil)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- wd.Run(ctx)
	}()

	waitFor(t, "ready file", func() bool {
		_, err := os.Stat(ready.Path)
		return err == nil
	})

	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run did not stop cleanly: %v", err)
	}
	waitFor(t, "ready file removal", func() bool {
		_, err := os.Stat(ready.Path)
		return os.IsNotExist(err)
	})
}

// pingSourceTracker records how many pings each UDP remote sent to one fake
// node, so tests can assert that exactly one monitor socket (the leader's)
// pings at any time and that a failed leader's source goes silent.
type pingSourceTracker struct {
	mu      sync.Mutex
	pings   int
	remotes map[string]int
}

func (s *pingSourceTracker) record(remote *net.UDPAddr) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pings++
	if s.remotes == nil {
		s.remotes = make(map[string]int)
	}
	s.remotes[remote.String()]++
}

func (s *pingSourceTracker) reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pings = 0
	s.remotes = make(map[string]int)
}

func (s *pingSourceTracker) pingCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pings
}

func (s *pingSourceTracker) countFrom(remote string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.remotes[remote]
}

func (s *pingSourceTracker) countExcept(remote string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	total := 0
	for src, n := range s.remotes {
		if src != remote {
			total += n
		}
	}
	return total
}

func (s *pingSourceTracker) snapshotRemotes() map[string]int {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]int, len(s.remotes))
	for src, n := range s.remotes {
		out[src] = n
	}
	return out
}

func (s *pingSourceTracker) dominantRemote() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	best, bestN := "", -1
	for src, n := range s.remotes {
		if n > bestN {
			best, bestN = src, n
		}
	}
	return best
}

func remotesExcept(remotes map[string]int, exclude string) []string {
	var out []string
	for src := range remotes {
		if src != exclude {
			out = append(out, src)
		}
	}
	sort.Strings(out)
	return out
}

// waitForCall polls the fake controller until a call matching pred is
// recorded and returns it.
func waitForCall(t *testing.T, f *testutil.FakeContainerController, timeout time.Duration, pred func(testutil.ContainerCall) bool) testutil.ContainerCall {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for _, call := range f.Snapshot() {
			if pred(call) {
				return call
			}
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for matching call, got %v", f.Snapshot())
	return testutil.ContainerCall{}
}

func killCallFor(id string) func(testutil.ContainerCall) bool {
	return func(c testutil.ContainerCall) bool { return c.Kind == "kill" && c.ID == id }
}

func orchestrationControllers() map[int]executor.ContainerController {
	return map[int]executor.ContainerController{
		1: &testutil.FakeContainerController{},
		2: &testutil.FakeContainerController{},
		3: &testutil.FakeContainerController{},
	}
}

func TestOnlyLeaderMonitorsAndFailoverHandsOff(t *testing.T) {
	redirectReady(t)
	logger := slog.New(slog.NewTextHandler(&syncBuffer{}, nil))

	trackerA := &pingSourceTracker{}
	_, addrA := testutil.StartUDPNode(t, "worker_1", func(_ *testutil.UDPNode, seq uint64, remote *net.UDPAddr, reply func(uint64, protocol.NodePong)) {
		trackerA.record(remote)
		reply(seq, protocol.NodePong{ProcessedCount: 1, Generation: 1})
	})
	trackerB := &pingSourceTracker{}
	_, addrB := testutil.StartUDPNode(t, "worker_2", func(_ *testutil.UDPNode, seq uint64, remote *net.UDPAddr, reply func(uint64, protocol.NodePong)) {
		trackerB.record(remote)
		reply(seq, protocol.NodePong{ProcessedCount: 1, Generation: 1})
	})
	nodes := []monitor.NodeTarget{
		{ID: "worker_1", Role: "worker", Addr: addrA},
		{ID: "worker_2", Role: "worker", Addr: addrB},
	}

	handles := startClusterWithNodes(t, []int{1, 2, 3}, 1, logger, nodes, orchestrationControllers())

	waitForLeader(t, handles[3].wd, 3)
	trackerA.reset()
	trackerB.reset()
	waitFor(t, "leader pings every node", func() bool {
		return trackerA.pingCount() >= 3 && trackerB.pingCount() >= 3
	})

	// Each node is pinged from exactly one source: the leader's pinger
	// socket for that node.
	remotesA := trackerA.snapshotRemotes()
	remotesB := trackerB.snapshotRemotes()
	if len(remotesA) != 1 || len(remotesB) != 1 {
		t.Fatalf("nodes pinged from %v and %v, want a single source each", remotesA, remotesB)
	}
	oldRemoteA := trackerA.dominantRemote()
	oldRemoteB := trackerB.dominantRemote()

	// Stop the leader: its pings stop and the successor pings every node.
	if err := handles[3].stop(); err != nil {
		t.Fatalf("watchdog 3 did not stop cleanly: %v", err)
	}

	waitForLeader(t, handles[1].wd, 2)
	waitForLeader(t, handles[2].wd, 2)
	trackerA.reset()
	trackerB.reset()
	waitFor(t, "successor pings every node", func() bool {
		return trackerA.pingCount() >= 3 && trackerB.pingCount() >= 3
	})

	newA := remotesExcept(trackerA.snapshotRemotes(), oldRemoteA)
	newB := remotesExcept(trackerB.snapshotRemotes(), oldRemoteB)
	if len(newA) != 1 || len(newB) != 1 {
		t.Fatalf("successor sources = %v and %v, want one new source per node", newA, newB)
	}
	if before := trackerA.countFrom(oldRemoteA); before != 0 {
		t.Fatalf("old leader source still pinging after handoff: %d pings", before)
	}
	if before := trackerB.countFrom(oldRemoteB); before != 0 {
		t.Fatalf("old leader source still pinging after handoff: %d pings", before)
	}
}

func TestLeaderRestartsAlreadyDownPeerOnAssumption(t *testing.T) {
	redirectReady(t)
	logger := slog.New(slog.NewTextHandler(&syncBuffer{}, nil))

	_, addr := testutil.StartUDPNode(t, "worker_1", testutil.AnsweringNode(1))
	nodes := []monitor.NodeTarget{{ID: "worker_1", Role: "worker", Addr: addr}}
	controllers := orchestrationControllers()
	ctrl2 := controllers[2].(*testutil.FakeContainerController)
	ctrl3 := controllers[3].(*testutil.FakeContainerController)

	handles := startClusterWithNodes(t, []int{1, 2, 3}, 1, logger, nodes, controllers)
	waitForLeader(t, handles[3].wd, 3)

	// Peer 1 goes down while 3 leads: the standing leader restarts it.
	if err := handles[1].stop(); err != nil {
		t.Fatalf("watchdog 1 did not stop cleanly: %v", err)
	}
	const wantContainer = "watchdog_1"
	waitForCall(t, ctrl3, 5*time.Second, killCallFor(wantContainer))

	// While a follower, 2 generates no actions at all.
	testutil.AssertNoExtraCalls(t, ctrl2, 0, 300*time.Millisecond)

	// Fail over to 2: it must restart the already-down peer right on
	// assumption, without waiting for a new connectivity event.
	if err := handles[3].stop(); err != nil {
		t.Fatalf("watchdog 3 did not stop cleanly: %v", err)
	}
	waitForLeader(t, handles[2].wd, 2)
	waitForCall(t, ctrl2, 5*time.Second, killCallFor(wantContainer))
	waitForCall(t, ctrl2, 5*time.Second, func(c testutil.ContainerCall) bool {
		return c.Kind == "start" && c.ID == wantContainer
	})
}

func TestFollowerDoesNotRestartNodesOrPeers(t *testing.T) {
	redirectReady(t)
	logger := slog.New(slog.NewTextHandler(&syncBuffer{}, nil))

	_, silentAddr := testutil.StartUDPNode(t, "silent_1", func(*testutil.UDPNode, uint64, *net.UDPAddr, func(uint64, protocol.NodePong)) {})
	nodes := []monitor.NodeTarget{{ID: "silent_1", Role: "silent", Addr: silentAddr}}
	controllers := orchestrationControllers()
	ctrl1 := controllers[1].(*testutil.FakeContainerController)
	ctrl2 := controllers[2].(*testutil.FakeContainerController)
	ctrl3 := controllers[3].(*testutil.FakeContainerController)

	handles := startClusterWithNodes(t, []int{1, 2, 3}, 1, logger, nodes, controllers)
	waitForLeader(t, handles[3].wd, 3)

	// The monitored node goes down: only the leader's executor restarts it.
	waitForCall(t, ctrl3, 5*time.Second, killCallFor("silent_1"))

	// A peer goes down: again only the leader restarts it.
	if err := handles[1].stop(); err != nil {
		t.Fatalf("watchdog 1 did not stop cleanly: %v", err)
	}
	waitForCall(t, ctrl3, 5*time.Second, killCallFor("watchdog_1"))

	// Followers never ping nodes nor restart anything.
	testutil.AssertNoExtraCalls(t, ctrl1, 0, 300*time.Millisecond)
	testutil.AssertNoExtraCalls(t, ctrl2, 0, 300*time.Millisecond)
}

func TestOldMonitorPongCannotReachNewTerm(t *testing.T) {
	redirectReady(t)
	logger := slog.New(slog.NewTextHandler(&syncBuffer{}, nil))

	var mu sync.Mutex
	respond := true
	generation := uint64(1)
	setResponse := func(r bool, g uint64) {
		mu.Lock()
		defer mu.Unlock()
		respond, generation = r, g
	}
	tracker := &pingSourceTracker{}
	_, addr := testutil.StartUDPNode(t, "worker_1", func(_ *testutil.UDPNode, seq uint64, remote *net.UDPAddr, reply func(uint64, protocol.NodePong)) {
		tracker.record(remote)
		mu.Lock()
		ok, gen := respond, generation
		mu.Unlock()
		if ok {
			reply(seq, protocol.NodePong{ProcessedCount: 1, Generation: gen})
		}
	})
	nodes := []monitor.NodeTarget{{ID: "worker_1", Role: "worker", Addr: addr}}
	controllers := orchestrationControllers()
	ctrl1 := controllers[1].(*testutil.FakeContainerController)
	ctrl2 := controllers[2].(*testutil.FakeContainerController)

	handles := startClusterWithNodes(t, []int{1, 2, 3}, 1, logger, nodes, controllers)
	waitForLeader(t, handles[3].wd, 3)
	tracker.reset()
	waitFor(t, "leader pings", func() bool { return tracker.pingCount() >= 3 })
	oldRemote := tracker.dominantRemote()

	// Leave pings unanswered in the old term, then kill its leader.
	setResponse(false, 1)
	waitFor(t, "unanswered old-term pings", func() bool { return tracker.pingCount() >= 5 })
	if err := handles[3].stop(); err != nil {
		t.Fatalf("watchdog 3 did not stop cleanly: %v", err)
	}
	oldCount := tracker.countFrom(oldRemote)

	// The node recovers with a fresh generation under the new leader; pongs
	// answering the dead term's pings must not leak into the new term.
	setResponse(true, 2)
	waitForLeader(t, handles[2].wd, 2)
	waitFor(t, "new leader pings", func() bool { return tracker.countExcept(oldRemote) >= 3 })

	if after := tracker.countFrom(oldRemote); after != oldCount {
		t.Fatalf("old term source kept pinging after handoff: %d -> %d", oldCount, after)
	}

	// The follower never acted, and the new term never saw a stale restart or
	// recovery for the node: only the down peer container is restarted.
	testutil.AssertNoExtraCalls(t, ctrl1, 0, 300*time.Millisecond)
	for _, call := range ctrl2.Snapshot() {
		if call.ID == "worker_1" {
			t.Fatalf("stale monitor event reached the new term: %v", call)
		}
	}
	mark := len(ctrl2.Snapshot())
	time.Sleep(300 * time.Millisecond)
	if calls := ctrl2.Snapshot(); len(calls) != mark {
		t.Fatalf("new term processed stale events, extra calls: %v", calls[mark:])
	}
}
