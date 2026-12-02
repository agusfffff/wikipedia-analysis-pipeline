package monitor

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"tp-wikimedia/watchdog/executor"
	"tp-wikimedia/watchdog/internal/testutil"
)

// TestMonitorReResolvesAddressWhileDown lives in the internal test package
// because it overrides the unexported dialUDP seam.
func TestMonitorReResolvesAddressWhileDown(t *testing.T) {
	var dialCalls atomic.Int64
	origDial := dialUDP
	dialUDP = func(network string, laddr, raddr *net.UDPAddr) (*net.UDPConn, error) {
		dialCalls.Add(1)
		return origDial(network, laddr, raddr)
	}
	t.Cleanup(func() { dialUDP = origDial })

	probe, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.ParseIP("127.0.0.1")})
	if err != nil {
		t.Fatal(err)
	}
	silentAddr := probe.LocalAddr().String()
	probe.Close()

	events := make(chan executor.ExecutorEvent, 64)
	cfg := MonitorConfig{
		Nodes:            []NodeTarget{{ID: "silent_1", Role: "silent", Addr: silentAddr}},
		Interval:         5 * time.Millisecond,
		Timeout:          10 * time.Millisecond,
		NoProgressWindow: time.Hour,
		MissedPings:      2,
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() {
		_ = NewNodeMonitor(cfg, events, testutil.DiscardLogger()).Run(ctx)
	}()

	deadline := time.Now().Add(5 * time.Second)
	for {
		select {
		case ev := <-events:
			if ev.Kind == executor.RestartRequested && ev.TargetID == "silent_1" {
				goto down
			}
		case <-time.After(time.Until(deadline)):
			t.Fatal("timed out waiting for the node down event")
		}
	}

down:
	deadline = time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		if dialCalls.Load() >= 3 {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("expected at least 3 dials while down, got %d", dialCalls.Load())
}
