package watchdog

import (
	"slices"
	"testing"
)

func TestPeerSuspectedOnFirstMiss(t *testing.T) {
	peer := NewPeerState(5, 3)

	events := peer.Miss()

	want := []PeerEvent{
		{Kind: PeerSuspected, PeerID: 5, Missed: 1},
	}
	if !slices.Equal(events, want) {
		t.Fatalf("Miss() = %+v, want %+v", events, want)
	}
}

func TestPeerDownOnlyOnceAtThreshold(t *testing.T) {
	peer := NewPeerState(5, 3)

	events := peer.Miss()
	events = append(events, peer.Miss()...)
	if len(events) != 1 || events[0].Kind != PeerSuspected {
		t.Fatalf("after two misses, events = %+v, want only suspected", events)
	}

	events = peer.Miss()
	if len(events) != 1 || events[0].Kind != PeerDown || events[0].Missed != 3 {
		t.Fatalf("third Miss() = %+v, want single down with Missed 3", events)
	}

	if events := peer.Miss(); len(events) != 0 {
		t.Fatalf("fourth Miss() = %+v, want no events once down", events)
	}
}

func TestPeerPongResetsMisses(t *testing.T) {
	peer := NewPeerState(5, 3)

	peer.Miss()
	peer.Miss()
	peer.Pong(1)

	events := peer.Miss()
	events = append(events, peer.Miss()...)
	want := []PeerEvent{
		{Kind: PeerSuspected, PeerID: 5, Missed: 1},
	}
	if !slices.Equal(events, want) {
		t.Fatalf("after pong, two misses = %+v, want only first-miss suspected, no down", events)
	}
}

func TestPeerRecoveryIncludesGenerations(t *testing.T) {
	peer := NewPeerState(5, 3)

	if events := peer.Pong(7); len(events) != 0 {
		t.Fatalf("Pong while up = %+v, want no events", events)
	}
	peer.Miss()
	peer.Miss()
	peer.Miss()
	if events := peer.Miss(); len(events) != 0 {
		t.Fatalf("down peer Miss() = %+v, want no new events while down", events)
	}

	events := peer.Pong(8)
	want := []PeerEvent{
		{Kind: PeerUp, PeerID: 5, Generation: 8, PrevGeneration: 7},
	}
	if !slices.Equal(events, want) {
		t.Fatalf("Pong() = %+v, want %+v", events, want)
	}
}

func TestPeerThresholdOneEmitsSuspectedAndDown(t *testing.T) {
	peer := NewPeerState(5, 1)

	events := peer.Miss()

	want := []PeerEvent{
		{Kind: PeerSuspected, PeerID: 5, Missed: 1},
		{Kind: PeerDown, PeerID: 5, Missed: 1},
	}
	if !slices.Equal(events, want) {
		t.Fatalf("Miss() = %+v, want %+v", events, want)
	}
}
