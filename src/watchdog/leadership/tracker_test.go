package leadership

import (
	"reflect"
	"testing"
)

func TestTrackerDownPeerSnapshotsConsistent(t *testing.T) {
	tracker := NewTracker(map[int]string{
		1: "wd_alpha:9101",
		2: "127.0.0.1:9102",
	})
	tracker.Set(1, "up", 5)
	tracker.Set(2, "down", 7)

	want := []PeerDownSnapshot{{ID: 2, Container: "watchdog_2", Generation: 7}}
	if got := tracker.DownPeerSnapshots(); !reflect.DeepEqual(got, want) {
		t.Fatalf("DownPeerSnapshots() = %v, want %v", got, want)
	}

	// Three peers with two down: sorted by ID, one snapshot per down peer.
	tracker3 := NewTracker(map[int]string{
		1: "wd_alpha:9101",
		2: "127.0.0.1:9102",
		3: "wd_gamma:9103",
	})
	tracker3.Set(1, "up", 5)
	tracker3.Set(2, "down", 7)
	tracker3.Set(3, "down", 9)
	want = []PeerDownSnapshot{
		{ID: 2, Container: "watchdog_2", Generation: 7},
		{ID: 3, Container: "wd_gamma", Generation: 9},
	}
	if got := tracker3.DownPeerSnapshots(); !reflect.DeepEqual(got, want) {
		t.Fatalf("DownPeerSnapshots() = %v, want %v", got, want)
	}
}
