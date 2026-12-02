package watchdog

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"tp-wikimedia/common/ready"
	"tp-wikimedia/watchdog/election"
	"tp-wikimedia/watchdog/internal/testutil"
	"tp-wikimedia/watchdog/leadership"
	"tp-wikimedia/watchdog/mesh"
	"tp-wikimedia/watchdog/monitor"
	"tp-wikimedia/watchdog/protocol"
	"tp-wikimedia/watchdog/testutils"
)

func TestConsumeEventsClassifiesFatalErrors(t *testing.T) {
	testutils.RedirectReady(t)
	wd := New(Config{ID: 1}, 1, slog.New(slog.NewTextHandler(&testutils.SyncBuffer{}, nil)), nil)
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
	e := election.NewElection(1, peers, testutils.DiscardSender{}, election.ElectionConfig{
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

	for id := 2; id <= leaderSweep; id++ {
		controls <- protocol.Control{Type: protocol.CoordinatorType, FromID: uint32(id)}
	}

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
	testutils.RedirectReady(t)
	logger := slog.New(slog.NewTextHandler(&testutils.SyncBuffer{}, nil))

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
	testutils.RedirectReady(t)
	logger := slog.New(slog.NewTextHandler(&testutils.SyncBuffer{}, nil))

	handles := startCluster(t, []int{1, 2, 3}, 1, logger)
	waitForLeader(t, handles[1].wd, 3)

	if err := handles[3].stop(); err != nil {
		t.Fatalf("watchdog 3 did not stop cleanly: %v", err)
	}
	waitForLeader(t, handles[1].wd, 2)
	waitForLeader(t, handles[2].wd, 2)

	port, err := strconv.Atoi(strings.Split(handles[3].addr, ":")[1])
	if err != nil {
		t.Fatalf("parse port from %q: %v", handles[3].addr, err)
	}
	tcp, _ := testutils.OpenSocket(t, port)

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
	testutils.RedirectReady(t)
	logs := &testutils.SyncBuffer{}
	logger := slog.New(slog.NewTextHandler(logs, nil))

	startCluster(t, []int{1}, 1, logger)

	testutils.WaitFor(t, "event logs", func() bool {
		out := logs.String()
		return strings.Contains(out, "WD_STARTED") &&
			strings.Contains(out, "WD_COORDINATOR_ANNOUNCED") &&
			strings.Contains(out, "WD_LEADER_CHANGED")
	})
}

func TestWatchdogReadyOnlyAfterListeners(t *testing.T) {
	testutils.RedirectReady(t)
	logger := slog.New(slog.NewTextHandler(&testutils.SyncBuffer{}, nil))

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

	tcp, freeAddr := testutils.OpenSocket(t, 0)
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

	testutils.WaitFor(t, "ready file", func() bool {
		_, err := os.Stat(ready.Path)
		return err == nil
	})

	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run did not stop cleanly: %v", err)
	}
	testutils.WaitFor(t, "ready file removal", func() bool {
		_, err := os.Stat(ready.Path)
		return os.IsNotExist(err)
	})
}

func TestOnlyLeaderMonitorsAndFailoverHandsOff(t *testing.T) {
	testutils.RedirectReady(t)
	logger := slog.New(slog.NewTextHandler(&testutils.SyncBuffer{}, nil))

	trackerA := &testutils.PingSourceTracker{}
	_, addrA := testutil.StartUDPNode(t, "worker_1", func(_ *testutil.UDPNode, seq uint64, remote *net.UDPAddr, reply func(uint64, protocol.NodePong)) {
		trackerA.Record(remote)
		reply(seq, protocol.NodePong{ProcessedCount: 1, Generation: 1})
	})
	trackerB := &testutils.PingSourceTracker{}
	_, addrB := testutil.StartUDPNode(t, "worker_2", func(_ *testutil.UDPNode, seq uint64, remote *net.UDPAddr, reply func(uint64, protocol.NodePong)) {
		trackerB.Record(remote)
		reply(seq, protocol.NodePong{ProcessedCount: 1, Generation: 1})
	})
	nodes := []monitor.NodeTarget{
		{ID: "worker_1", Role: "worker", Addr: addrA},
		{ID: "worker_2", Role: "worker", Addr: addrB},
	}

	handles := startClusterWithNodes(t, []int{1, 2, 3}, 1, logger, nodes, testutils.OrchestrationControllers())

	waitForLeader(t, handles[3].wd, 3)
	trackerA.Reset()
	trackerB.Reset()
	testutils.WaitFor(t, "leader pings every node", func() bool {
		return trackerA.PingCount() >= 3 && trackerB.PingCount() >= 3
	})

	remotesA := trackerA.SnapshotRemotes()
	remotesB := trackerB.SnapshotRemotes()
	if len(remotesA) != 1 || len(remotesB) != 1 {
		t.Fatalf("nodes pinged from %v and %v, want a single source each", remotesA, remotesB)
	}
	oldRemoteA := trackerA.DominantRemote()
	oldRemoteB := trackerB.DominantRemote()

	if err := handles[3].stop(); err != nil {
		t.Fatalf("watchdog 3 did not stop cleanly: %v", err)
	}

	waitForLeader(t, handles[1].wd, 2)
	waitForLeader(t, handles[2].wd, 2)
	trackerA.Reset()
	trackerB.Reset()
	testutils.WaitFor(t, "successor pings every node", func() bool {
		return trackerA.PingCount() >= 3 && trackerB.PingCount() >= 3
	})

	newA := testutils.RemotesExcept(trackerA.SnapshotRemotes(), oldRemoteA)
	newB := testutils.RemotesExcept(trackerB.SnapshotRemotes(), oldRemoteB)
	if len(newA) != 1 || len(newB) != 1 {
		t.Fatalf("successor sources = %v and %v, want one new source per node", newA, newB)
	}
	if before := trackerA.CountFrom(oldRemoteA); before != 0 {
		t.Fatalf("old leader source still pinging after handoff: %d pings", before)
	}
	if before := trackerB.CountFrom(oldRemoteB); before != 0 {
		t.Fatalf("old leader source still pinging after handoff: %d pings", before)
	}
}

func TestLeaderRestartsAlreadyDownPeerOnAssumption(t *testing.T) {
	testutils.RedirectReady(t)
	logger := slog.New(slog.NewTextHandler(&testutils.SyncBuffer{}, nil))

	_, addr := testutil.StartUDPNode(t, "worker_1", testutil.AnsweringNode(1))
	nodes := []monitor.NodeTarget{{ID: "worker_1", Role: "worker", Addr: addr}}
	controllers := testutils.OrchestrationControllers()
	ctrl2 := controllers[2].(*testutil.FakeContainerController)
	ctrl3 := controllers[3].(*testutil.FakeContainerController)

	handles := startClusterWithNodes(t, []int{1, 2, 3}, 1, logger, nodes, controllers)
	waitForLeader(t, handles[3].wd, 3)

	if err := handles[1].stop(); err != nil {
		t.Fatalf("watchdog 1 did not stop cleanly: %v", err)
	}
	const wantContainer = "watchdog_1"
	testutils.WaitForCall(t, ctrl3, 5*time.Second, testutils.KillCallFor(wantContainer))

	testutil.AssertNoExtraCalls(t, ctrl2, 0, 300*time.Millisecond)

	if err := handles[3].stop(); err != nil {
		t.Fatalf("watchdog 3 did not stop cleanly: %v", err)
	}
	waitForLeader(t, handles[2].wd, 2)
	testutils.WaitForCall(t, ctrl2, 5*time.Second, testutils.KillCallFor(wantContainer))
	testutils.WaitForCall(t, ctrl2, 5*time.Second, func(c testutil.ContainerCall) bool {
		return c.Kind == "start" && c.ID == wantContainer
	})
}

func TestFollowerDoesNotRestartNodesOrPeers(t *testing.T) {
	testutils.RedirectReady(t)
	logger := slog.New(slog.NewTextHandler(&testutils.SyncBuffer{}, nil))

	_, silentAddr := testutil.StartUDPNode(t, "silent_1", func(*testutil.UDPNode, uint64, *net.UDPAddr, func(uint64, protocol.NodePong)) {})
	nodes := []monitor.NodeTarget{{ID: "silent_1", Role: "silent", Addr: silentAddr}}
	controllers := testutils.OrchestrationControllers()
	ctrl1 := controllers[1].(*testutil.FakeContainerController)
	ctrl2 := controllers[2].(*testutil.FakeContainerController)
	ctrl3 := controllers[3].(*testutil.FakeContainerController)

	handles := startClusterWithNodes(t, []int{1, 2, 3}, 1, logger, nodes, controllers)
	waitForLeader(t, handles[3].wd, 3)

	testutils.WaitForCall(t, ctrl3, 5*time.Second, testutils.KillCallFor("silent_1"))

	if err := handles[1].stop(); err != nil {
		t.Fatalf("watchdog 1 did not stop cleanly: %v", err)
	}
	testutils.WaitForCall(t, ctrl3, 5*time.Second, testutils.KillCallFor("watchdog_1"))

	testutil.AssertNoExtraCalls(t, ctrl1, 0, 300*time.Millisecond)
	testutil.AssertNoExtraCalls(t, ctrl2, 0, 300*time.Millisecond)
}

func TestOldMonitorPongCannotReachNewTerm(t *testing.T) {
	testutils.RedirectReady(t)
	logger := slog.New(slog.NewTextHandler(&testutils.SyncBuffer{}, nil))

	var mu sync.Mutex
	respond := true
	generation := uint64(1)
	setResponse := func(r bool, g uint64) {
		mu.Lock()
		defer mu.Unlock()
		respond, generation = r, g
	}
	tracker := &testutils.PingSourceTracker{}
	_, addr := testutil.StartUDPNode(t, "worker_1", func(_ *testutil.UDPNode, seq uint64, remote *net.UDPAddr, reply func(uint64, protocol.NodePong)) {
		tracker.Record(remote)
		mu.Lock()
		ok, gen := respond, generation
		mu.Unlock()
		if ok {
			reply(seq, protocol.NodePong{ProcessedCount: 1, Generation: gen})
		}
	})
	nodes := []monitor.NodeTarget{{ID: "worker_1", Role: "worker", Addr: addr}}
	controllers := testutils.OrchestrationControllers()
	ctrl1 := controllers[1].(*testutil.FakeContainerController)
	ctrl2 := controllers[2].(*testutil.FakeContainerController)

	handles := startClusterWithNodes(t, []int{1, 2, 3}, 1, logger, nodes, controllers)
	waitForLeader(t, handles[3].wd, 3)
	tracker.Reset()
	testutils.WaitFor(t, "leader pings", func() bool { return tracker.PingCount() >= 3 })
	oldRemote := tracker.DominantRemote()

	setResponse(false, 1)
	testutils.WaitFor(t, "unanswered old-term pings", func() bool { return tracker.PingCount() >= 5 })
	if err := handles[3].stop(); err != nil {
		t.Fatalf("watchdog 3 did not stop cleanly: %v", err)
	}
	oldCount := tracker.CountFrom(oldRemote)

	setResponse(true, 2)
	waitForLeader(t, handles[2].wd, 2)
	testutils.WaitFor(t, "new leader pings", func() bool { return tracker.CountExcept(oldRemote) >= 3 })

	if after := tracker.CountFrom(oldRemote); after != oldCount {
		t.Fatalf("old term source kept pinging after handoff: %d -> %d", oldCount, after)
	}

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
