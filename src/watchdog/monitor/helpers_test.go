package monitor

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"tp-wikimedia/watchdog/executor"
	"tp-wikimedia/watchdog/internal/testutil"
)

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

func restartFor(id string) func(executor.ExecutorEvent) bool {
	return func(ev executor.ExecutorEvent) bool { return ev.Kind == executor.RestartRequested && ev.TargetID == id }
}

func recoveryFor(id string) func(executor.ExecutorEvent) bool {
	return func(ev executor.ExecutorEvent) bool { return ev.Kind == executor.RecoveryObserved && ev.TargetID == id }
}
