package leadership

import (
	"context"
	"reflect"
	"testing"
	"time"

	"tp-wikimedia/watchdog/election"
	"tp-wikimedia/watchdog/executor"
	"tp-wikimedia/watchdog/internal/testutil"
	"tp-wikimedia/watchdog/monitor"
)

func TestTrackerContainerNameAndDownPeerSnapshots(t *testing.T) {
	tracker := NewTracker(map[int]string{
		1: "wd_alpha:9101",
		2: "127.0.0.1:9102",
		3: "wd_gamma:9103",
	})

	if got := tracker.ContainerName(1); got != "wd_alpha" {
		t.Fatalf("ContainerName(1) = %q, want wd_alpha", got)
	}
	if got := tracker.ContainerName(2); got != "watchdog_2" {
		t.Fatalf("ContainerName(2) = %q, want watchdog_2 fallback for IP", got)
	}

	// All peers start as "connecting" and are eligible for restart on assumption.
	want := []PeerDownSnapshot{
		{ID: 1, Container: "wd_alpha"},
		{ID: 2, Container: "watchdog_2"},
		{ID: 3, Container: "wd_gamma"},
	}
	if got := tracker.DownPeerSnapshots(); !reflect.DeepEqual(got, want) {
		t.Fatalf("DownPeerSnapshots() = %v, want %v", got, want)
	}

	tracker.Set(2, "up", 10)
	tracker.Set(3, "down", 20)
	want = []PeerDownSnapshot{
		{ID: 1, Container: "wd_alpha"},
		{ID: 3, Container: "wd_gamma", Generation: 20},
	}
	if got := tracker.DownPeerSnapshots(); !reflect.DeepEqual(got, want) {
		t.Fatalf("DownPeerSnapshots() = %v, want %v", got, want)
	}
	if got := tracker.Generation(3); got != 20 {
		t.Fatalf("Generation(3) = %d, want 20", got)
	}
	if got := tracker.Snapshot(); got != "1=connecting 2=up 3=down" {
		t.Fatalf("Snapshot() = %q, want %q", got, "1=connecting 2=up 3=down")
	}
}

func TestLeaderSupervisorRestartsNeverConnectedPeersOnAssumption(t *testing.T) {
	ctrl := &testutil.FakeContainerController{}
	sup := NewLeaderSupervisor(
		3,
		monitor.MonitorConfig{Interval: 50 * time.Millisecond, Timeout: 20 * time.Millisecond, MissedPings: 2},
		executor.ExecutorConfig{StartGrace: time.Hour, MaxRestartAttempts: 2},
		ctrl,
		testutil.DiscardLogger(),
	)

	tracker := NewTracker(map[int]string{
		1: "wd_alpha:9101",
		2: "wd_beta:9102",
	})
	tracker.Set(2, "up", 1)

	ctx, cancel := context.WithCancel(context.Background())
	defer func() {
		cancel()
		sup.StopTerm()
	}()

	sup.HandleChange(ctx, election.LeaderChange{OldLeader: 0, NewLeader: 3}, tracker)

	calls := testutil.WaitForCalls(t, ctrl, 2, 2*time.Second)
	if calls[0].Kind != "kill" || calls[0].ID != "wd_alpha" {
		t.Fatalf("expected kill wd_alpha, got %+v", calls[0])
	}
	if calls[1].Kind != "start" || calls[1].ID != "wd_alpha" {
		t.Fatalf("expected start wd_alpha, got %+v", calls[1])
	}

	// Stepping down stops the term cleanly.
	sup.HandleChange(ctx, election.LeaderChange{OldLeader: 3, NewLeader: 2}, tracker)
	sup.Forward(executor.ExecutorEvent{Kind: executor.RestartRequested, TargetID: "wd_beta", TargetKind: executor.TargetWatchdog, Generation: 1})
	testutil.AssertNoExtraCalls(t, ctrl, 2, 100*time.Millisecond)
}
