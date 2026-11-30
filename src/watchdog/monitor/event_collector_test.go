package monitor

import (
	"context"
	"sync"
	"testing"
	"time"

	"tp-wikimedia/watchdog/executor"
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
