package monitor

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"tp-wikimedia/watchdog/executor"
	"tp-wikimedia/watchdog/internal/testutil"
	"tp-wikimedia/watchdog/protocol"
)

// eventCollector drains the executor event channel into a slice for
// assertions. It stops when ctx is cancelled.
type eventCollector struct {
	mu     sync.Mutex
	events []executor.ExecutorEvent
}

func startEventCollector(ctx context.Context, ch <-chan executor.ExecutorEvent) *eventCollector {
	c := &eventCollector{}
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case ev := <-ch:
				c.mu.Lock()
				c.events = append(c.events, ev)
				c.mu.Unlock()
			}
		}
	}()
	return c
}

func (c *eventCollector) snapshot() []executor.ExecutorEvent {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]executor.ExecutorEvent(nil), c.events...)
}

func (c *eventCollector) waitFor(t *testing.T, timeout time.Duration, pred func(executor.ExecutorEvent) bool) executor.ExecutorEvent {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for _, ev := range c.snapshot() {
			if pred(ev) {
				return ev
			}
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for event, got %v", c.snapshot())
	return executor.ExecutorEvent{}
}

// waitForCount polls until at least want events match pred.
func (c *eventCollector) waitForCount(t *testing.T, timeout time.Duration, want int, pred func(executor.ExecutorEvent) bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if c.count(pred) >= want {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %d events, got %v", want, c.snapshot())
}

func (c *eventCollector) len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.events)
}

// assertNone fails if any event matching pred is appended after the mark
// index during duration.
func (c *eventCollector) assertNone(t *testing.T, duration time.Duration, mark int, pred func(executor.ExecutorEvent) bool) {
	t.Helper()
	deadline := time.Now().Add(duration)
	for time.Now().Before(deadline) {
		c.mu.Lock()
		fresh := append([]executor.ExecutorEvent(nil), c.events[mark:]...)
		c.mu.Unlock()
		for _, ev := range fresh {
			if pred(ev) {
				t.Fatalf("unexpected event %v", ev)
			}
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func (c *eventCollector) count(pred func(executor.ExecutorEvent) bool) int {
	n := 0
	for _, ev := range c.snapshot() {
		if pred(ev) {
			n++
		}
	}
	return n
}

func restartFor(id string) func(executor.ExecutorEvent) bool {
	return func(ev executor.ExecutorEvent) bool { return ev.Kind == executor.RestartRequested && ev.TargetID == id }
}

func recoveryFor(id string) func(executor.ExecutorEvent) bool {
	return func(ev executor.ExecutorEvent) bool { return ev.Kind == executor.RecoveryObserved && ev.TargetID == id }
}

// startMonitor runs a NodeMonitor and returns its event collector, a cancel
// func and a wait-once accessor for the Run result. The cleanup cancels the
// monitor and waits for it, tolerating a body that already consumed the
// result.
func startMonitor(t *testing.T, cfg MonitorConfig) (*eventCollector, context.CancelFunc, func() error) {
	t.Helper()
	events := make(chan executor.ExecutorEvent, 64)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	monitor := NewNodeMonitor(cfg, events, logger)
	ctx, cancel := context.WithCancel(context.Background())
	collector := startEventCollector(ctx, events)
	errCh := make(chan error, 1)
	go func() { errCh <- monitor.Run(ctx) }()
	var once sync.Once
	var runErr error
	wait := func() error {
		once.Do(func() { runErr = <-errCh })
		return runErr
	}
	t.Cleanup(func() {
		cancel()
		done := make(chan struct{})
		go func() {
			wait()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Error("monitor did not stop after cancel")
		}
	})
	return collector, cancel, wait
}

func waitForPings(t *testing.T, n *testutil.UDPNode, want int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if n.PingCount() >= want {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %d pings, got %d", want, n.PingCount())
}

func TestMonitorSilentNodeDoesNotDelayHealthyNode(t *testing.T) {
	_, silentAddr := testutil.StartUDPNode(t, "silent_1", func(*testutil.UDPNode, uint64, *net.UDPAddr, func(uint64, protocol.NodePong)) {})
	healthy, healthyAddr := testutil.StartUDPNode(t, "healthy_1", testutil.AnsweringNode(1))
	cfg := MonitorConfig{
		Nodes: []NodeTarget{
			{ID: "silent_1", Role: "silent", Addr: silentAddr},
			{ID: "healthy_1", Role: "healthy", Addr: healthyAddr},
		},
		Interval:         20 * time.Millisecond,
		Timeout:          10 * time.Millisecond,
		NoProgressWindow: time.Hour,
		MissedPings:      2,
	}
	collector, _, _ := startMonitor(t, cfg)

	ev := collector.waitFor(t, 3*time.Second, restartFor("silent_1"))
	if ev.Reason != "down" || ev.TargetKind != executor.TargetNode {
		t.Fatalf("unexpected restart event: %+v", ev)
	}
	pings := healthy.PingCount()
	if pings < 2 {
		t.Fatalf("healthy node starved: %d pings when the silent node went down", pings)
	}
	mark := collector.len()
	collector.assertNone(t, 150*time.Millisecond, mark, restartFor("healthy_1"))
	if healthy.PingCount() < pings+3 {
		t.Fatalf("healthy node pinging stalled: %d pings before, %d after", pings, healthy.PingCount())
	}
}

func TestMonitorStalledEmitsRestartWhenInflightNeverDrains(t *testing.T) {
	_, addr := testutil.StartUDPNode(t, "worker_1", func(_ *testutil.UDPNode, seq uint64, _ *net.UDPAddr, reply func(uint64, protocol.NodePong)) {
		// The node keeps answering (it is alive) but holds 2 messages that
		// never complete: fixed count, constant in-flight.
		reply(seq, protocol.NodePong{ProcessedCount: 10, InFlight: 2, Generation: 1})
	})
	cfg := MonitorConfig{
		Nodes:            []NodeTarget{{ID: "worker_1", Role: "worker", Addr: addr}},
		Interval:         5 * time.Millisecond,
		Timeout:          50 * time.Millisecond,
		NoProgressWindow: 60 * time.Millisecond,
		MissedPings:      100,
	}
	collector, _, _ := startMonitor(t, cfg)

	ev := collector.waitFor(t, 5*time.Second, func(ev executor.ExecutorEvent) bool {
		return ev.Kind == executor.RestartRequested && ev.TargetID == "worker_1" && ev.Reason == "stalled"
	})
	if ev.Generation != 1 {
		t.Fatalf("unexpected generation: %+v", ev)
	}
}

func TestMonitorIdleNodeWithQuietCountNeverStalls(t *testing.T) {
	node, addr := testutil.StartUDPNode(t, "worker_1", func(_ *testutil.UDPNode, seq uint64, _ *net.UDPAddr, reply func(uint64, protocol.NodePong)) {
		// Alive and idle: no in-flight messages, count long frozen. It may
		// simply have no load and must never be restarted as stalled.
		reply(seq, protocol.NodePong{ProcessedCount: 10, InFlight: 0, Generation: 1})
	})
	cfg := MonitorConfig{
		Nodes:            []NodeTarget{{ID: "worker_1", Role: "worker", Addr: addr}},
		Interval:         5 * time.Millisecond,
		Timeout:          50 * time.Millisecond,
		NoProgressWindow: 60 * time.Millisecond,
		MissedPings:      100,
	}
	collector, _, _ := startMonitor(t, cfg)

	waitForPings(t, node, 20, 3*time.Second)
	collector.assertNone(t, 300*time.Millisecond, 0, restartFor("worker_1"))
}

func TestMonitorPerNodeWindowOverride(t *testing.T) {
	hung := func(_ *testutil.UDPNode, seq uint64, _ *net.UDPAddr, reply func(uint64, protocol.NodePong)) {
		reply(seq, protocol.NodePong{ProcessedCount: 1, InFlight: 1, Generation: 1})
	}
	_, addrA := testutil.StartUDPNode(t, "worker_a", hung)
	_, addrB := testutil.StartUDPNode(t, "worker_b", hung)
	cfg := MonitorConfig{
		Nodes: []NodeTarget{
			{ID: "worker_a", Role: "worker", Addr: addrA},
			{ID: "worker_b", Role: "worker", Addr: addrB},
		},
		Interval:         5 * time.Millisecond,
		Timeout:          50 * time.Millisecond,
		NoProgressWindow: time.Hour,
		NodeWindows:      map[string]time.Duration{"worker_a": 60 * time.Millisecond},
		MissedPings:      100,
	}
	collector, _, _ := startMonitor(t, cfg)

	collector.waitFor(t, 5*time.Second, restartFor("worker_a"))
	collector.assertNone(t, 200*time.Millisecond, 0, restartFor("worker_b"))
}

func TestMonitorOutOfOrderPongs(t *testing.T) {
	var mu sync.Mutex
	var buffered []uint64
	var count uint64
	node, addr := testutil.StartUDPNode(t, "worker_1", func(_ *testutil.UDPNode, seq uint64, _ *net.UDPAddr, reply func(uint64, protocol.NodePong)) {
		mu.Lock()
		defer mu.Unlock()
		buffered = append(buffered, seq)
		count++
		c := count
		if len(buffered) < 3 {
			return
		}
		// Answer the three buffered pings newest first.
		for i := len(buffered) - 1; i >= 0; i-- {
			reply(buffered[i], protocol.NodePong{ProcessedCount: c, Generation: 1})
		}
		buffered = buffered[:0]
	})
	cfg := MonitorConfig{
		Nodes:            []NodeTarget{{ID: "worker_1", Role: "worker", Addr: addr}},
		Interval:         5 * time.Millisecond,
		Timeout:          50 * time.Millisecond,
		NoProgressWindow: time.Hour,
		MissedPings:      100,
	}
	collector, _, _ := startMonitor(t, cfg)

	waitForPings(t, node, 12, 3*time.Second)
	if node.ReplyCount() < 9 {
		t.Fatalf("expected at least 9 pongs, got %d", node.ReplyCount())
	}
	collector.assertNone(t, 100*time.Millisecond, 0, restartFor("worker_1"))
}

func TestMonitorDropsUnknownAndDuplicateSeq(t *testing.T) {
	node, addr := testutil.StartUDPNode(t, "worker_1", func(_ *testutil.UDPNode, seq uint64, _ *net.UDPAddr, reply func(uint64, protocol.NodePong)) {
		reply(seq, protocol.NodePong{ProcessedCount: 1, Generation: 1})
		reply(seq, protocol.NodePong{ProcessedCount: 100, Generation: 1})        // stale duplicate seq
		reply(seq+500000, protocol.NodePong{ProcessedCount: 100, Generation: 1}) // unknown seq
	})
	cfg := MonitorConfig{
		Nodes:            []NodeTarget{{ID: "worker_1", Role: "worker", Addr: addr}},
		Interval:         10 * time.Millisecond,
		Timeout:          10 * time.Millisecond,
		NoProgressWindow: time.Hour,
		MissedPings:      100,
	}
	collector, _, _ := startMonitor(t, cfg)

	waitForPings(t, node, 10, 3*time.Second)
	collector.assertNone(t, 100*time.Millisecond, 0, restartFor("worker_1"))
}

func TestMonitorWrongNodeIDPongCountsAsMiss(t *testing.T) {
	// The node answers every ping but claims a different identity.
	_, addr := testutil.StartUDPNode(t, "impostor_1", testutil.AnsweringNode(1))
	cfg := MonitorConfig{
		Nodes:            []NodeTarget{{ID: "worker_1", Role: "worker", Addr: addr}},
		Interval:         20 * time.Millisecond,
		Timeout:          10 * time.Millisecond,
		NoProgressWindow: time.Hour,
		MissedPings:      2,
	}
	collector, _, _ := startMonitor(t, cfg)

	ev := collector.waitFor(t, 3*time.Second, restartFor("worker_1"))
	if ev.Reason != "down" {
		t.Fatalf("unexpected restart reason: %+v", ev)
	}
}

func TestMonitorDNSFailureCountedAsMiss(t *testing.T) {
	cfg := MonitorConfig{
		Nodes:            []NodeTarget{{ID: "worker_1", Role: "worker", Addr: "unresolvable-node.invalid:9100"}},
		Interval:         20 * time.Millisecond,
		Timeout:          10 * time.Millisecond,
		NoProgressWindow: time.Hour,
		MissedPings:      2,
	}
	collector, _, _ := startMonitor(t, cfg)

	ev := collector.waitFor(t, 10*time.Second, restartFor("worker_1"))
	if ev.Reason != "down" {
		t.Fatalf("unexpected restart reason: %+v", ev)
	}
}

func TestMonitorDownEmittedOnce(t *testing.T) {
	_, addr := testutil.StartUDPNode(t, "silent_1", func(*testutil.UDPNode, uint64, *net.UDPAddr, func(uint64, protocol.NodePong)) {})
	cfg := MonitorConfig{
		Nodes:            []NodeTarget{{ID: "silent_1", Role: "silent", Addr: addr}},
		Interval:         15 * time.Millisecond,
		Timeout:          10 * time.Millisecond,
		NoProgressWindow: time.Hour,
		MissedPings:      2,
	}
	collector, _, _ := startMonitor(t, cfg)

	collector.waitFor(t, 3*time.Second, restartFor("silent_1"))
	mark := collector.len()
	collector.assertNone(t, 250*time.Millisecond, mark, restartFor("silent_1"))
	if n := collector.count(restartFor("silent_1")); n != 1 {
		t.Fatalf("expected exactly one down event, got %d", n)
	}
}

func TestMonitorRecoveryWithOldAndNewGeneration(t *testing.T) {
	var mu sync.Mutex
	respond := true
	generation := uint64(1)
	var count uint64
	set := func(r bool, g uint64) {
		mu.Lock()
		defer mu.Unlock()
		respond, generation = r, g
	}
	_, addr := testutil.StartUDPNode(t, "worker_1", func(_ *testutil.UDPNode, seq uint64, _ *net.UDPAddr, reply func(uint64, protocol.NodePong)) {
		mu.Lock()
		defer mu.Unlock()
		if !respond {
			return
		}
		count++
		reply(seq, protocol.NodePong{ProcessedCount: count, Generation: generation})
	})
	cfg := MonitorConfig{
		Nodes:            []NodeTarget{{ID: "worker_1", Role: "worker", Addr: addr}},
		Interval:         15 * time.Millisecond,
		Timeout:          10 * time.Millisecond,
		NoProgressWindow: time.Hour,
		MissedPings:      2,
	}
	collector, _, _ := startMonitor(t, cfg)

	set(false, 1)
	collector.waitFor(t, 3*time.Second, restartFor("worker_1"))

	// The node answers again with its old generation.
	set(true, 1)
	collector.waitFor(t, 3*time.Second, func(e executor.ExecutorEvent) bool {
		return e.Kind == executor.RecoveryObserved && e.TargetID == "worker_1" && e.Generation == 1
	})

	set(false, 1)
	collector.waitForCount(t, 3*time.Second, 2, restartFor("worker_1"))

	// After the restart the process comes back with a new generation.
	set(true, 2)
	collector.waitFor(t, 3*time.Second, func(e executor.ExecutorEvent) bool {
		return e.Kind == executor.RecoveryObserved && e.TargetID == "worker_1" && e.Generation == 2
	})
	mark := collector.len()
	collector.assertNone(t, 100*time.Millisecond, mark, restartFor("worker_1"))
	if n := collector.count(recoveryFor("worker_1")); n != 2 {
		t.Fatalf("expected exactly two recovery events, got %d", n)
	}
}

func TestMonitorFastRestartEmitsRecoveryWithoutDownTransition(t *testing.T) {
	var mu sync.Mutex
	generation := uint64(1)
	node, addr := testutil.StartUDPNode(t, "worker_1", func(_ *testutil.UDPNode, seq uint64, _ *net.UDPAddr, reply func(uint64, protocol.NodePong)) {
		mu.Lock()
		g := generation
		mu.Unlock()
		reply(seq, protocol.NodePong{ProcessedCount: 1, Generation: g})
	})
	cfg := MonitorConfig{
		Nodes:            []NodeTarget{{ID: "worker_1", Role: "worker", Addr: addr}},
		Interval:         15 * time.Millisecond,
		Timeout:          10 * time.Millisecond,
		NoProgressWindow: time.Hour,
		MissedPings:      3,
	}
	collector, _, _ := startMonitor(t, cfg)

	// Let the monitor learn generation 1 while the node is healthy.
	waitForPings(t, node, 3, 3*time.Second)

	// The executor restarts the node (e.g. after a stalled report); the
	// replacement process answers so quickly that the pinger never reaches
	// nodeDown. Recovery must still be reported, otherwise the executor's
	// grace timer re-kills the healthy node in a loop.
	mu.Lock()
	generation = 2
	mu.Unlock()
	collector.waitFor(t, 3*time.Second, func(e executor.ExecutorEvent) bool {
		return e.Kind == executor.RecoveryObserved && e.TargetID == "worker_1" && e.Generation == 2
	})
	if n := collector.count(recoveryFor("worker_1")); n != 1 {
		t.Fatalf("expected exactly one recovery event, got %d", n)
	}
}

func TestMonitorReResolvesAddressWhileDown(t *testing.T) {
	var dialCalls atomic.Int64
	origDial := dialUDP
	dialUDP = func(network string, laddr, raddr *net.UDPAddr) (*net.UDPConn, error) {
		dialCalls.Add(1)
		return origDial(network, laddr, raddr)
	}
	t.Cleanup(func() { dialUDP = origDial })

	// Reserve a loopback port and release it: dials succeed but no UDP
	// server ever answers, so the node goes down and stays down.
	probe, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.ParseIP("127.0.0.1")})
	if err != nil {
		t.Fatal(err)
	}
	silentAddr := probe.LocalAddr().String()
	probe.Close()

	cfg := MonitorConfig{
		Nodes:            []NodeTarget{{ID: "silent_1", Role: "silent", Addr: silentAddr}},
		Interval:         5 * time.Millisecond,
		Timeout:          10 * time.Millisecond,
		NoProgressWindow: time.Hour,
		MissedPings:      2,
	}
	collector, _, _ := startMonitor(t, cfg)

	collector.waitFor(t, 5*time.Second, restartFor("silent_1"))

	// While down, every tick must close and re-dial the socket, re-resolving
	// DNS each time: the dial counter must keep growing past the initial dial.
	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		if dialCalls.Load() >= 3 {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("expected at least 3 dials while down, got %d", dialCalls.Load())
}

func TestMonitorCancelCleansPendingWaits(t *testing.T) {
	_, addr := testutil.StartUDPNode(t, "silent_1", func(*testutil.UDPNode, uint64, *net.UDPAddr, func(uint64, protocol.NodePong)) {})
	cfg := MonitorConfig{
		Nodes:            []NodeTarget{{ID: "silent_1", Role: "silent", Addr: addr}},
		Interval:         20 * time.Millisecond,
		Timeout:          5 * time.Second,
		NoProgressWindow: time.Hour,
		MissedPings:      2,
	}
	_, cancel, wait := startMonitor(t, cfg)

	// Let at least one ping go pending with its 5s timeout, then cancel: Run
	// must return without waiting for that timeout.
	time.Sleep(60 * time.Millisecond)
	cancel()
	done := make(chan error, 1)
	go func() { done <- wait() }()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("monitor did not return after cancel")
	}
}
