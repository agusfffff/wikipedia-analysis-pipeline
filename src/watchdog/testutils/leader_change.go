package testutils

import (
	"testing"
	"time"

	"tp-wikimedia/watchdog/election"
)

func WaitLeader(t *testing.T, e *election.Election, want int) {
	t.Helper()
	deadline := time.Now().Add(ElTestDeadline)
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

func NextLeaderChange(t *testing.T, changes <-chan election.LeaderChange) election.LeaderChange {
	t.Helper()
	select {
	case lc, ok := <-changes:
		if !ok {
			t.Fatal("leader changes closed, want change")
		}
		return lc
	case <-time.After(ElTestDeadline):
		t.Fatal("timed out waiting for leader change")
		return election.LeaderChange{}
	}
}

// ExpectNoLeaderChange fails if any change arrives within the silence window.
func ExpectNoLeaderChange(t *testing.T, changes <-chan election.LeaderChange, window time.Duration) {
	t.Helper()
	select {
	case lc, ok := <-changes:
		if ok {
			t.Fatalf("unexpected leader change %+v", lc)
		}
	case <-time.After(window):
	}
}

// ExpectNoLeaderChangeTo drains the window and fails only if some change
// transitions to newLeader; the rest are discarded.
func ExpectNoLeaderChangeTo(t *testing.T, changes <-chan election.LeaderChange, newLeader int, window time.Duration) {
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
