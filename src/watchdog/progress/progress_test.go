package progress

import (
	"sort"
	"testing"
	"time"
)

// testTracker builds a tracker with two parser replicas and one gateway
// singleton over a 30s window, plus a base instant for fake clock math.
func testTracker() (*Tracker, time.Time) {
	base := time.Now()
	tracker := NewTracker([]Target{
		{ID: "parser_1", Role: "parser"},
		{ID: "parser_2", Role: "parser"},
		{ID: "gateway_1", Role: "gateway"},
	}, 30*time.Second)
	return tracker, base
}

func stalledIDs(tracker *Tracker, now time.Time) []string {
	var ids []string
	for _, st := range tracker.Stalled(now) {
		ids = append(ids, st.ID)
	}
	sort.Strings(ids)
	return ids
}

func TestProgressStalledRequiresAdvancingReplica(t *testing.T) {
	tracker, base := testTracker()
	tracker.Observe(Sample{NodeID: "parser_1", Role: "parser", Count: 5, Generation: 1}, base)
	tracker.Observe(Sample{NodeID: "parser_2", Role: "parser", Count: 0, Generation: 1}, base)
	tracker.Observe(Sample{NodeID: "parser_2", Role: "parser", Count: 1, Generation: 1}, base.Add(10*time.Second))

	// parser_1 has been quiet for 29s: inside the window, no detection yet.
	if ids := stalledIDs(tracker, base.Add(29*time.Second)); len(ids) != 0 {
		t.Fatalf("unexpected stalled nodes: %v", ids)
	}
	// At 39s parser_1 is past the window and parser_2 advanced 29s ago.
	got := stalledIDs(tracker, base.Add(39*time.Second))
	if len(got) != 1 || got[0] != "parser_1" {
		t.Fatalf("expected [parser_1], got %v", got)
	}
	stalled := tracker.Stalled(base.Add(39 * time.Second))
	if stalled[0].Role != "parser" || stalled[0].Generation != 1 {
		t.Fatalf("unexpected stalled info: %+v", stalled[0])
	}
}

func TestProgressAllReplicasQuietNoStall(t *testing.T) {
	tracker, base := testTracker()
	tracker.Observe(Sample{NodeID: "parser_1", Role: "parser", Count: 5, Generation: 1}, base)
	tracker.Observe(Sample{NodeID: "parser_2", Role: "parser", Count: 1, Generation: 1}, base)

	if ids := stalledIDs(tracker, base.Add(2*30*time.Second)); len(ids) != 0 {
		t.Fatalf("all-quiet role must not stall, got %v", ids)
	}
}

func TestProgressSingletonRoleNeverStalls(t *testing.T) {
	tracker, base := testTracker()
	tracker.Observe(Sample{NodeID: "gateway_1", Role: "gateway", Count: 3, Generation: 1}, base)

	if ids := stalledIDs(tracker, base.Add(2*30*time.Second)); len(ids) != 0 {
		t.Fatalf("singleton role must never stall, got %v", ids)
	}
}

func TestProgressGenerationChangeResetsBaseline(t *testing.T) {
	tracker, base := testTracker()
	tracker.Observe(Sample{NodeID: "parser_1", Role: "parser", Count: 5, Generation: 1}, base)
	tracker.Observe(Sample{NodeID: "parser_2", Role: "parser", Count: 1, Generation: 1}, base.Add(10*time.Second))

	// parser_1 restarts: generation 2 resets its baseline at +35s. It has
	// not processed anything in the new generation yet, so even when
	// parser_2 keeps advancing it must not be declared stalled: a replica
	// stuck before its first work of the generation is restarted by the
	// down-by-timeouts path, not by the stalled rule.
	tracker.Observe(Sample{NodeID: "parser_1", Role: "parser", Count: 0, Generation: 2}, base.Add(35*time.Second))
	tracker.Observe(Sample{NodeID: "parser_2", Role: "parser", Count: 2, Generation: 1}, base.Add(60*time.Second))
	tracker.Observe(Sample{NodeID: "parser_2", Role: "parser", Count: 3, Generation: 1}, base.Add(65*time.Second))
	for _, now := range []time.Duration{64 * time.Second, 66 * time.Second, 96 * time.Second} {
		if ids := stalledIDs(tracker, base.Add(now)); len(ids) != 0 {
			t.Fatalf("replica without work in its generation must not stall, got %v at +%s", ids, now)
		}
	}

	// Once parser_1 does real work in generation 2 and then hangs while
	// parser_2 keeps advancing, the stalled rule applies again.
	tracker.Observe(Sample{NodeID: "parser_1", Role: "parser", Count: 1, Generation: 2}, base.Add(100*time.Second))
	tracker.Observe(Sample{NodeID: "parser_2", Role: "parser", Count: 4, Generation: 1}, base.Add(125*time.Second))
	got := stalledIDs(tracker, base.Add(131*time.Second))
	if len(got) != 1 || got[0] != "parser_1" {
		t.Fatalf("expected [parser_1] after real work then quiet, got %v", got)
	}
}

func TestProgressNeverWorkedReplicaNotStalledWhileSiblingAdvances(t *testing.T) {
	tracker, base := testTracker()
	// parser_1 works early, then restarts and stays at count 0 across
	// several windows; parser_2 keeps advancing the whole time. The
	// restarted replica never worked in its current generation, so no
	// window may ever flag it, no matter how often it restarts.
	tracker.Observe(Sample{NodeID: "parser_1", Role: "parser", Count: 5, Generation: 1}, base)
	tracker.Observe(Sample{NodeID: "parser_2", Role: "parser", Count: 1, Generation: 1}, base.Add(5*time.Second))
	tracker.Observe(Sample{NodeID: "parser_1", Role: "parser", Count: 0, Generation: 2}, base.Add(35*time.Second))
	for now := 40 * time.Second; now <= 200*time.Second; now += 10 * time.Second {
		tracker.Observe(Sample{NodeID: "parser_2", Role: "parser", Count: uint64(now/time.Second) + 1, Generation: 1}, base.Add(now))
		if ids := stalledIDs(tracker, base.Add(now)); len(ids) != 0 {
			t.Fatalf("count-0 replica with advancing sibling must never stall, got %v at +%s", ids, now)
		}
	}
	// A second restart of parser_1 while parser_2 advances: still quiet.
	tracker.Observe(Sample{NodeID: "parser_1", Role: "parser", Count: 0, Generation: 3}, base.Add(150*time.Second))
	tracker.Observe(Sample{NodeID: "parser_2", Role: "parser", Count: 300, Generation: 1}, base.Add(180*time.Second))
	if ids := stalledIDs(tracker, base.Add(185*time.Second)); len(ids) != 0 {
		t.Fatalf("restarted count-0 replica must not stall, got %v", ids)
	}
}

func TestProgressAdvanceOutsideWindowDoesNotCount(t *testing.T) {
	tracker, base := testTracker()
	tracker.Observe(Sample{NodeID: "parser_1", Role: "parser", Count: 5, Generation: 1}, base)
	tracker.Observe(Sample{NodeID: "parser_2", Role: "parser", Count: 1, Generation: 1}, base.Add(10*time.Second))

	// parser_2's only advance is 31s old: outside the window, so the role
	// counts as all-quiet and parser_1 must not be flagged.
	if ids := stalledIDs(tracker, base.Add(41*time.Second)); len(ids) != 0 {
		t.Fatalf("stale advance must not count as current progress, got %v", ids)
	}
}

func TestProgressDuplicateSampleIsNotAdvance(t *testing.T) {
	tracker, base := testTracker()
	tracker.Observe(Sample{NodeID: "parser_1", Role: "parser", Count: 5, Generation: 1}, base)
	tracker.Observe(Sample{NodeID: "parser_2", Role: "parser", Count: 1, Generation: 1}, base.Add(10*time.Second))
	// Same count again: not an advance, lastAdvance stays at +10s.
	tracker.Observe(Sample{NodeID: "parser_2", Role: "parser", Count: 1, Generation: 1}, base.Add(39*time.Second))

	if ids := stalledIDs(tracker, base.Add(41*time.Second)); len(ids) != 0 {
		t.Fatalf("duplicate sample must not count as advance, got %v", ids)
	}
}

func TestProgressResetSuppressesRetrigger(t *testing.T) {
	tracker, base := testTracker()
	tracker.Observe(Sample{NodeID: "parser_1", Role: "parser", Count: 5, Generation: 1}, base)
	tracker.Observe(Sample{NodeID: "parser_2", Role: "parser", Count: 0, Generation: 1}, base)
	tracker.Observe(Sample{NodeID: "parser_2", Role: "parser", Count: 1, Generation: 1}, base.Add(10*time.Second))

	got := stalledIDs(tracker, base.Add(39*time.Second))
	if len(got) != 1 || got[0] != "parser_1" {
		t.Fatalf("expected [parser_1], got %v", got)
	}
	tracker.Reset("parser_1", base.Add(39*time.Second))

	// parser_2 keeps advancing while parser_1 is suppressed: no re-trigger
	// before a full window since the report, and parser_2 is never flagged
	// because parser_1's true baseline stays old.
	tracker.Observe(Sample{NodeID: "parser_2", Role: "parser", Count: 2, Generation: 1}, base.Add(50*time.Second))
	if ids := stalledIDs(tracker, base.Add(60*time.Second)); len(ids) != 0 {
		t.Fatalf("reported node must be suppressed for a window, got %v", ids)
	}
	tracker.Observe(Sample{NodeID: "parser_2", Role: "parser", Count: 3, Generation: 1}, base.Add(70*time.Second))
	if got := stalledIDs(tracker, base.Add(75*time.Second)); len(got) != 1 || got[0] != "parser_1" {
		t.Fatalf("expected [parser_1] once the suppression window elapsed, got %v", got)
	}
}

func TestProgressRestartedReplicaIsNotAdvanceEvidence(t *testing.T) {
	tracker, base := testTracker()
	tracker.Observe(Sample{NodeID: "parser_1", Role: "parser", Count: 5, Generation: 1}, base)
	tracker.Observe(Sample{NodeID: "parser_2", Role: "parser", Count: 1, Generation: 1}, base.Add(10*time.Second))

	// parser_2 restarts at +35s: new generation, count reset, and no work
	// afterwards. A restart is not role progress, so the role stays quiet
	// and parser_1 must never be flagged — otherwise one restart cascades
	// stalled restarts across healthy quiet replicas.
	tracker.Observe(Sample{NodeID: "parser_2", Role: "parser", Count: 0, Generation: 2}, base.Add(35*time.Second))
	tracker.Observe(Sample{NodeID: "parser_2", Role: "parser", Count: 0, Generation: 2}, base.Add(50*time.Second))
	for _, now := range []time.Duration{60 * time.Second, 75 * time.Second, 91 * time.Second} {
		if ids := stalledIDs(tracker, base.Add(now)); len(ids) != 0 {
			t.Fatalf("restart in a quiet role must not stall replicas, got %v at +%s", ids, now)
		}
	}
}

func TestProgressFirstSampleAfterRestartIsNotAdvanceEvidence(t *testing.T) {
	tracker, base := testTracker()
	// parser_1 did real work early, then the whole role went quiet.
	tracker.Observe(Sample{NodeID: "parser_1", Role: "parser", Count: 5, Generation: 1}, base)
	// parser_2 is killed before its first pong is ever observed; its first
	// sample only arrives after the restart, still at count 0. Seeding
	// role-advance evidence from that sample flags the healthy quiet
	// parser_1 — the live boot-storm cascade.
	tracker.Observe(Sample{NodeID: "parser_2", Role: "parser", Count: 0, Generation: 2}, base.Add(20*time.Second))

	for _, now := range []time.Duration{49 * time.Second, 55 * time.Second, 80 * time.Second} {
		if ids := stalledIDs(tracker, base.Add(now)); len(ids) != 0 {
			t.Fatalf("first sample after restart with no work must not stall replicas, got %v at +%s", ids, now)
		}
	}
}

func TestProgressQuietRoleRestartCascadeNeverStalls(t *testing.T) {
	tracker, base := testTracker()
	tracker.Observe(Sample{NodeID: "parser_1", Role: "parser", Count: 5, Generation: 1}, base)
	tracker.Observe(Sample{NodeID: "parser_2", Role: "parser", Count: 1, Generation: 1}, base.Add(10*time.Second))

	// Simulates the executor reaction loop: one replica restarts, and once
	// the executor restarts the other, both are fresh and quiet. No count
	// ever advances, so no stalled detection may fire at any point.
	tracker.Observe(Sample{NodeID: "parser_2", Role: "parser", Count: 0, Generation: 2}, base.Add(35*time.Second))
	tracker.Observe(Sample{NodeID: "parser_1", Role: "parser", Count: 0, Generation: 2}, base.Add(61*time.Second))
	for now := 62 * time.Second; now <= 200*time.Second; now += 7 * time.Second {
		if ids := stalledIDs(tracker, base.Add(now)); len(ids) != 0 {
			t.Fatalf("quiet role with restarted replicas must not stall, got %v at +%s", ids, now)
		}
	}
}

func TestProgressFailoverIdleReplicasWithOffsetFirstSamplesNeverStall(t *testing.T) {
	tracker, base := testTracker()
	// After a leader failover, both replicas are idle with historical Count > 0,
	// and their first pongs arrive slightly staggered. Neither actually
	// advances, so neither may ever be flagged stalled.
	tracker.Observe(Sample{NodeID: "parser_1", Role: "parser", Count: 500, Generation: 1}, base)
	tracker.Observe(Sample{NodeID: "parser_2", Role: "parser", Count: 500, Generation: 1}, base.Add(2*time.Second))

	for _, now := range []time.Duration{30 * time.Second, 31 * time.Second, 35 * time.Second, 60 * time.Second} {
		if ids := stalledIDs(tracker, base.Add(now)); len(ids) != 0 {
			t.Fatalf("idle replicas after failover must not stall, got %v at +%s", ids, now)
		}
	}
}
