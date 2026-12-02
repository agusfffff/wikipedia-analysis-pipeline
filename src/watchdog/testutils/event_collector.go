package testutils

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"tp-wikimedia/watchdog/executor"
	"tp-wikimedia/watchdog/internal/testutil"
	"tp-wikimedia/watchdog/monitor"
)

// EventCollector drains the executor event channel into a slice for
// assertions. It stops when ctx is cancelled.
type EventCollector struct {
	mu     sync.Mutex
	events []executor.ExecutorEvent
}

func StartEventCollector(ctx context.Context, ch <-chan executor.ExecutorEvent) *EventCollector {
	c := &EventCollector{}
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

func (c *EventCollector) snapshot() []executor.ExecutorEvent {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]executor.ExecutorEvent(nil), c.events...)
}

func (c *EventCollector) WaitFor(t *testing.T, timeout time.Duration, pred func(executor.ExecutorEvent) bool) executor.ExecutorEvent {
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

// WaitForCount polls until at least want events match pred.
func (c *EventCollector) WaitForCount(t *testing.T, timeout time.Duration, want int, pred func(executor.ExecutorEvent) bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if c.Count(pred) >= want {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %d events, got %v", want, c.snapshot())
}

func (c *EventCollector) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.events)
}

// AssertNone fails if any event matching pred is appended after the mark
// index during duration.
func (c *EventCollector) AssertNone(t *testing.T, duration time.Duration, mark int, pred func(executor.ExecutorEvent) bool) {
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

func (c *EventCollector) Count(pred func(executor.ExecutorEvent) bool) int {
	n := 0
	for _, ev := range c.snapshot() {
		if pred(ev) {
			n++
		}
	}
	return n
}

// StartMonitor runs a NodeMonitor and returns its event collector, a cancel
// func and a wait-once accessor for the Run result. The cleanup cancels the
// monitor and waits for it, tolerating a body that already consumed the
// result.
func StartMonitor(t *testing.T, cfg monitor.MonitorConfig) (*EventCollector, context.CancelFunc, func() error) {
	t.Helper()
	events := make(chan executor.ExecutorEvent, 64)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	mon := monitor.NewNodeMonitor(cfg, events, logger)
	ctx, cancel := context.WithCancel(context.Background())
	collector := StartEventCollector(ctx, events)
	errCh := make(chan error, 1)
	go func() { errCh <- mon.Run(ctx) }()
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

func WaitForPings(t *testing.T, n *testutil.UDPNode, want int, timeout time.Duration) {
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

func RestartFor(id string) func(executor.ExecutorEvent) bool {
	return func(ev executor.ExecutorEvent) bool { return ev.Kind == executor.RestartRequested && ev.TargetID == id }
}

func RecoveryFor(id string) func(executor.ExecutorEvent) bool {
	return func(ev executor.ExecutorEvent) bool { return ev.Kind == executor.RecoveryObserved && ev.TargetID == id }
}
