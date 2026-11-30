package monitor_test

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"tp-wikimedia/watchdog/executor"
	"tp-wikimedia/watchdog/internal/testutil"
	"tp-wikimedia/watchdog/monitor"
	"tp-wikimedia/watchdog/protocol"
	"tp-wikimedia/watchdog/testutils"
)

func TestMonitorSilentNodeDoesNotDelayHealthyNode(t *testing.T) {
	_, silentAddr := testutil.StartUDPNode(t, "silent_1", func(*testutil.UDPNode, uint64, *net.UDPAddr, func(uint64, protocol.NodePong)) {})
	healthy, healthyAddr := testutil.StartUDPNode(t, "healthy_1", testutil.AnsweringNode(1))
	cfg := monitor.MonitorConfig{
		Nodes: []monitor.NodeTarget{
			{ID: "silent_1", Role: "silent", Addr: silentAddr},
			{ID: "healthy_1", Role: "healthy", Addr: healthyAddr},
		},
		Interval:         20 * time.Millisecond,
		Timeout:          10 * time.Millisecond,
		NoProgressWindow: time.Hour,
		MissedPings:      2,
	}
	collector, _, _ := testutils.StartMonitor(t, cfg)

	ev := collector.WaitFor(t, 3*time.Second, testutils.RestartFor("silent_1"))
	if ev.Reason != "down" || ev.TargetKind != executor.TargetNode {
		t.Fatalf("unexpected restart event: %+v", ev)
	}
	pings := healthy.PingCount()
	if pings < 2 {
		t.Fatalf("healthy node starved: %d pings when the silent node went down", pings)
	}
	mark := collector.Len()
	collector.AssertNone(t, 150*time.Millisecond, mark, testutils.RestartFor("healthy_1"))
	if healthy.PingCount() < pings+3 {
		t.Fatalf("healthy node pinging stalled: %d pings before, %d after", pings, healthy.PingCount())
	}
}

func TestMonitorStalledEmitsRestartWhenInflightNeverDrains(t *testing.T) {
	_, addr := testutil.StartUDPNode(t, "worker_1", func(_ *testutil.UDPNode, seq uint64, _ *net.UDPAddr, reply func(uint64, protocol.NodePong)) {
		reply(seq, protocol.NodePong{ProcessedCount: 10, InFlight: 2, Generation: 1})
	})
	cfg := monitor.MonitorConfig{
		Nodes:            []monitor.NodeTarget{{ID: "worker_1", Role: "worker", Addr: addr}},
		Interval:         5 * time.Millisecond,
		Timeout:          50 * time.Millisecond,
		NoProgressWindow: 60 * time.Millisecond,
		MissedPings:      100,
	}
	collector, _, _ := testutils.StartMonitor(t, cfg)

	ev := collector.WaitFor(t, 5*time.Second, func(ev executor.ExecutorEvent) bool {
		return ev.Kind == executor.RestartRequested && ev.TargetID == "worker_1" && ev.Reason == "stalled"
	})
	if ev.Generation != 1 {
		t.Fatalf("unexpected generation: %+v", ev)
	}
}

func TestMonitorIdleNodeWithQuietCountNeverStalls(t *testing.T) {
	node, addr := testutil.StartUDPNode(t, "worker_1", func(_ *testutil.UDPNode, seq uint64, _ *net.UDPAddr, reply func(uint64, protocol.NodePong)) {
		reply(seq, protocol.NodePong{ProcessedCount: 10, InFlight: 0, Generation: 1})
	})
	cfg := monitor.MonitorConfig{
		Nodes:            []monitor.NodeTarget{{ID: "worker_1", Role: "worker", Addr: addr}},
		Interval:         5 * time.Millisecond,
		Timeout:          50 * time.Millisecond,
		NoProgressWindow: 60 * time.Millisecond,
		MissedPings:      100,
	}
	collector, _, _ := testutils.StartMonitor(t, cfg)

	testutils.WaitForPings(t, node, 20, 3*time.Second)
	collector.AssertNone(t, 300*time.Millisecond, 0, testutils.RestartFor("worker_1"))
}

func TestMonitorPerNodeWindowOverride(t *testing.T) {
	hung := func(_ *testutil.UDPNode, seq uint64, _ *net.UDPAddr, reply func(uint64, protocol.NodePong)) {
		reply(seq, protocol.NodePong{ProcessedCount: 1, InFlight: 1, Generation: 1})
	}
	_, addrA := testutil.StartUDPNode(t, "worker_a", hung)
	_, addrB := testutil.StartUDPNode(t, "worker_b", hung)
	cfg := monitor.MonitorConfig{
		Nodes: []monitor.NodeTarget{
			{ID: "worker_a", Role: "worker", Addr: addrA},
			{ID: "worker_b", Role: "worker", Addr: addrB},
		},
		Interval:         5 * time.Millisecond,
		Timeout:          50 * time.Millisecond,
		NoProgressWindow: time.Hour,
		NodeWindows:      map[string]time.Duration{"worker_a": 60 * time.Millisecond},
		MissedPings:      100,
	}
	collector, _, _ := testutils.StartMonitor(t, cfg)

	collector.WaitFor(t, 5*time.Second, testutils.RestartFor("worker_a"))
	collector.AssertNone(t, 200*time.Millisecond, 0, testutils.RestartFor("worker_b"))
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
		for i := len(buffered) - 1; i >= 0; i-- {
			reply(buffered[i], protocol.NodePong{ProcessedCount: c, Generation: 1})
		}
		buffered = buffered[:0]
	})
	cfg := monitor.MonitorConfig{
		Nodes:            []monitor.NodeTarget{{ID: "worker_1", Role: "worker", Addr: addr}},
		Interval:         5 * time.Millisecond,
		Timeout:          50 * time.Millisecond,
		NoProgressWindow: time.Hour,
		MissedPings:      100,
	}
	collector, _, _ := testutils.StartMonitor(t, cfg)

	testutils.WaitForPings(t, node, 12, 3*time.Second)
	if node.ReplyCount() < 9 {
		t.Fatalf("expected at least 9 pongs, got %d", node.ReplyCount())
	}
	collector.AssertNone(t, 100*time.Millisecond, 0, testutils.RestartFor("worker_1"))
}

func TestMonitorDropsUnknownAndDuplicateSeq(t *testing.T) {
	node, addr := testutil.StartUDPNode(t, "worker_1", func(_ *testutil.UDPNode, seq uint64, _ *net.UDPAddr, reply func(uint64, protocol.NodePong)) {
		reply(seq, protocol.NodePong{ProcessedCount: 1, Generation: 1})
		reply(seq, protocol.NodePong{ProcessedCount: 100, Generation: 1})
		reply(seq+500000, protocol.NodePong{ProcessedCount: 100, Generation: 1})
	})
	cfg := monitor.MonitorConfig{
		Nodes:            []monitor.NodeTarget{{ID: "worker_1", Role: "worker", Addr: addr}},
		Interval:         10 * time.Millisecond,
		Timeout:          10 * time.Millisecond,
		NoProgressWindow: time.Hour,
		MissedPings:      100,
	}
	collector, _, _ := testutils.StartMonitor(t, cfg)

	testutils.WaitForPings(t, node, 10, 3*time.Second)
	collector.AssertNone(t, 100*time.Millisecond, 0, testutils.RestartFor("worker_1"))
}

func TestMonitorWrongNodeIDPongCountsAsMiss(t *testing.T) {
	_, addr := testutil.StartUDPNode(t, "impostor_1", testutil.AnsweringNode(1))
	cfg := monitor.MonitorConfig{
		Nodes:            []monitor.NodeTarget{{ID: "worker_1", Role: "worker", Addr: addr}},
		Interval:         20 * time.Millisecond,
		Timeout:          10 * time.Millisecond,
		NoProgressWindow: time.Hour,
		MissedPings:      2,
	}
	collector, _, _ := testutils.StartMonitor(t, cfg)

	ev := collector.WaitFor(t, 3*time.Second, testutils.RestartFor("worker_1"))
	if ev.Reason != "down" {
		t.Fatalf("unexpected restart reason: %+v", ev)
	}
}

func TestMonitorDNSFailureCountedAsMiss(t *testing.T) {
	cfg := monitor.MonitorConfig{
		Nodes:            []monitor.NodeTarget{{ID: "worker_1", Role: "worker", Addr: "unresolvable-node.invalid:9100"}},
		Interval:         20 * time.Millisecond,
		Timeout:          10 * time.Millisecond,
		NoProgressWindow: time.Hour,
		MissedPings:      2,
	}
	collector, _, _ := testutils.StartMonitor(t, cfg)

	ev := collector.WaitFor(t, 10*time.Second, testutils.RestartFor("worker_1"))
	if ev.Reason != "down" {
		t.Fatalf("unexpected restart reason: %+v", ev)
	}
}

func TestMonitorDownEmittedOnce(t *testing.T) {
	_, addr := testutil.StartUDPNode(t, "silent_1", func(*testutil.UDPNode, uint64, *net.UDPAddr, func(uint64, protocol.NodePong)) {})
	cfg := monitor.MonitorConfig{
		Nodes:            []monitor.NodeTarget{{ID: "silent_1", Role: "silent", Addr: addr}},
		Interval:         15 * time.Millisecond,
		Timeout:          10 * time.Millisecond,
		NoProgressWindow: time.Hour,
		MissedPings:      2,
	}
	collector, _, _ := testutils.StartMonitor(t, cfg)

	collector.WaitFor(t, 3*time.Second, testutils.RestartFor("silent_1"))
	mark := collector.Len()
	collector.AssertNone(t, 250*time.Millisecond, mark, testutils.RestartFor("silent_1"))
	if n := collector.Count(testutils.RestartFor("silent_1")); n != 1 {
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
	cfg := monitor.MonitorConfig{
		Nodes:            []monitor.NodeTarget{{ID: "worker_1", Role: "worker", Addr: addr}},
		Interval:         15 * time.Millisecond,
		Timeout:          10 * time.Millisecond,
		NoProgressWindow: time.Hour,
		MissedPings:      2,
	}
	collector, _, _ := testutils.StartMonitor(t, cfg)

	set(false, 1)
	collector.WaitFor(t, 3*time.Second, testutils.RestartFor("worker_1"))

	set(true, 1)
	collector.WaitFor(t, 3*time.Second, func(e executor.ExecutorEvent) bool {
		return e.Kind == executor.RecoveryObserved && e.TargetID == "worker_1" && e.Generation == 1
	})

	set(false, 1)
	collector.WaitForCount(t, 3*time.Second, 2, testutils.RestartFor("worker_1"))

	set(true, 2)
	collector.WaitFor(t, 3*time.Second, func(e executor.ExecutorEvent) bool {
		return e.Kind == executor.RecoveryObserved && e.TargetID == "worker_1" && e.Generation == 2
	})
	mark := collector.Len()
	collector.AssertNone(t, 100*time.Millisecond, mark, testutils.RestartFor("worker_1"))
	if n := collector.Count(testutils.RecoveryFor("worker_1")); n != 2 {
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
	cfg := monitor.MonitorConfig{
		Nodes:            []monitor.NodeTarget{{ID: "worker_1", Role: "worker", Addr: addr}},
		Interval:         15 * time.Millisecond,
		Timeout:          10 * time.Millisecond,
		NoProgressWindow: time.Hour,
		MissedPings:      3,
	}
	collector, _, _ := testutils.StartMonitor(t, cfg)

	testutils.WaitForPings(t, node, 3, 3*time.Second)

	mu.Lock()
	generation = 2
	mu.Unlock()
	collector.WaitFor(t, 3*time.Second, func(e executor.ExecutorEvent) bool {
		return e.Kind == executor.RecoveryObserved && e.TargetID == "worker_1" && e.Generation == 2
	})
	if n := collector.Count(testutils.RecoveryFor("worker_1")); n != 1 {
		t.Fatalf("expected exactly one recovery event, got %d", n)
	}
}

func TestMonitorCancelCleansPendingWaits(t *testing.T) {
	_, addr := testutil.StartUDPNode(t, "silent_1", func(*testutil.UDPNode, uint64, *net.UDPAddr, func(uint64, protocol.NodePong)) {})
	cfg := monitor.MonitorConfig{
		Nodes:            []monitor.NodeTarget{{ID: "silent_1", Role: "silent", Addr: addr}},
		Interval:         20 * time.Millisecond,
		Timeout:          5 * time.Second,
		NoProgressWindow: time.Hour,
		MissedPings:      2,
	}
	_, cancel, wait := testutils.StartMonitor(t, cfg)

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
