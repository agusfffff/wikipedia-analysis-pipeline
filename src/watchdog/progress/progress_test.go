package progress

import (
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
	return ids
}

func TestStalledHungNodeWithInflight(t *testing.T) {
	tracker, base := testTracker()
	// parser_1 processed 5 messages and still has 2 in flight; afterwards
	// it hangs: no completions and in-flight never drains.
	tracker.Observe(Sample{NodeID: "parser_1", Role: "parser", Count: 5, InFlight: 2, Generation: 1}, base)

	if ids := stalledIDs(tracker, base.Add(29*time.Second)); len(ids) != 0 {
		t.Fatalf("inside the window no detection yet, got %v", ids)
	}
	got := stalledIDs(tracker, base.Add(30*time.Second))
	if len(got) != 1 || got[0] != "parser_1" {
		t.Fatalf("expected [parser_1] once the window elapsed, got %v", got)
	}
	stalled := tracker.Stalled(base.Add(30 * time.Second))
	if stalled[0].Role != "parser" || stalled[0].Generation != 1 {
		t.Fatalf("unexpected stalled info: %+v", stalled[0])
	}
}

func TestStalledAppliesToSingletonRole(t *testing.T) {
	tracker, base := testTracker()
	tracker.Observe(Sample{NodeID: "gateway_1", Role: "gateway", Count: 3, InFlight: 1, Generation: 1}, base)

	if got := stalledIDs(tracker, base.Add(30*time.Second)); len(got) != 1 || got[0] != "gateway_1" {
		t.Fatalf("singleton with hung in-flight messages must stall, got %v", got)
	}
}

func TestIdleNodeNeverStalls(t *testing.T) {
	tracker, base := testTracker()
	tracker.Observe(Sample{NodeID: "parser_1", Role: "parser", Count: 5, InFlight: 0, Generation: 1}, base)

	// No load for two whole windows: not stalled, an idle node may simply
	// have no work.
	if ids := stalledIDs(tracker, base.Add(2*30*time.Second)); len(ids) != 0 {
		t.Fatalf("idle node must never stall, got %v", ids)
	}
}

func TestContinuousCompletionWithSteadyInflightNeverStalls(t *testing.T) {
	tracker, base := testTracker()
	// parser_1 permanently holds 3 in-flight messages but keeps completing:
	// steady progress, never stalled.
	tracker.Observe(Sample{NodeID: "parser_1", Role: "parser", Count: 1, InFlight: 3, Generation: 1}, base)
	for now := 10 * time.Second; now <= 120*time.Second; now += 10 * time.Second {
		tracker.Observe(Sample{NodeID: "parser_1", Role: "parser", Count: uint64(now/time.Second) + 1, InFlight: 3, Generation: 1}, base.Add(now))
		if ids := stalledIDs(tracker, base.Add(now)); len(ids) != 0 {
			t.Fatalf("node completing with steady in-flight must not stall, got %v at +%s", ids, now)
		}
	}
}

func TestDrainedInflightResetsProgress(t *testing.T) {
	tracker, base := testTracker()
	// parser_1 works, drains to idle at +10s, then receives a new burst at
	// +12s that hangs. The drain is the last observed progress, so the new
	// burst is only stalled a full window after it.
	tracker.Observe(Sample{NodeID: "parser_1", Role: "parser", Count: 5, InFlight: 0, Generation: 1}, base.Add(10*time.Second))
	tracker.Observe(Sample{NodeID: "parser_1", Role: "parser", Count: 5, InFlight: 4, Generation: 1}, base.Add(12*time.Second))

	if ids := stalledIDs(tracker, base.Add(39*time.Second)); len(ids) != 0 {
		t.Fatalf("fresh burst inside a window since the drain must not stall, got %v", ids)
	}
	if got := stalledIDs(tracker, base.Add(40*time.Second)); len(got) != 1 || got[0] != "parser_1" {
		t.Fatalf("expected [parser_1] a window after the drain, got %v", got)
	}
}

func TestCompletionResetsProgress(t *testing.T) {
	tracker, base := testTracker()
	// parser_1 hangs with 4 in flight until +20s, then completes one and
	// hangs again. The completion is progress: the stalled clock restarts.
	tracker.Observe(Sample{NodeID: "parser_1", Role: "parser", Count: 5, InFlight: 4, Generation: 1}, base)
	tracker.Observe(Sample{NodeID: "parser_1", Role: "parser", Count: 6, InFlight: 3, Generation: 1}, base.Add(20*time.Second))

	if ids := stalledIDs(tracker, base.Add(49*time.Second)); len(ids) != 0 {
		t.Fatalf("a window without completions since the last one must not stall, got %v", ids)
	}
	if got := stalledIDs(tracker, base.Add(50*time.Second)); len(got) != 1 || got[0] != "parser_1" {
		t.Fatalf("expected [parser_1] a window after the last completion, got %v", got)
	}
}

func TestGenerationChangeResetsBaseline(t *testing.T) {
	tracker, base := testTracker()
	tracker.Observe(Sample{NodeID: "parser_1", Role: "parser", Count: 5, InFlight: 4, Generation: 1}, base)

	// parser_1 restarts: generation 2 resets its baseline at +20s with no
	// in-flight messages. The old hang must not leak into the new process.
	tracker.Observe(Sample{NodeID: "parser_1", Role: "parser", Count: 0, InFlight: 0, Generation: 2}, base.Add(20*time.Second))
	if ids := stalledIDs(tracker, base.Add(49*time.Second)); len(ids) != 0 {
		t.Fatalf("restarted node must not inherit the old stall, got %v", ids)
	}

	// New process hangs with in-flight messages: stalled a window after the
	// restart was first observed.
	tracker.Observe(Sample{NodeID: "parser_1", Role: "parser", Count: 0, InFlight: 2, Generation: 2}, base.Add(25*time.Second))
	if ids := stalledIDs(tracker, base.Add(49*time.Second)); len(ids) != 0 {
		t.Fatalf("inside the window since the restart no detection yet, got %v", ids)
	}
	if got := stalledIDs(tracker, base.Add(50*time.Second)); len(got) != 1 || got[0] != "parser_1" {
		t.Fatalf("expected [parser_1] a window after the restart, got %v", got)
	}
}

func TestResetSuppressesRetrigger(t *testing.T) {
	tracker, base := testTracker()
	tracker.Observe(Sample{NodeID: "parser_1", Role: "parser", Count: 5, InFlight: 2, Generation: 1}, base)

	got := stalledIDs(tracker, base.Add(30*time.Second))
	if len(got) != 1 || got[0] != "parser_1" {
		t.Fatalf("expected [parser_1], got %v", got)
	}
	tracker.Reset("parser_1", base.Add(30*time.Second))

	if ids := stalledIDs(tracker, base.Add(59*time.Second)); len(ids) != 0 {
		t.Fatalf("reported node must be suppressed for a window, got %v", ids)
	}
	if got := stalledIDs(tracker, base.Add(60*time.Second)); len(got) != 1 || got[0] != "parser_1" {
		t.Fatalf("expected [parser_1] once the suppression window elapsed, got %v", got)
	}
}

func TestUnobservedNodeNeverStalls(t *testing.T) {
	tracker, base := testTracker()
	// parser_2 never sends a sample: without evidence it can never be
	// declared stalled.
	if ids := stalledIDs(tracker, base.Add(2*30*time.Second)); len(ids) != 0 {
		t.Fatalf("unobserved node must never stall, got %v", ids)
	}
}

func TestStalledUsesPerNodeWindowOverride(t *testing.T) {
	base := time.Now()
	tracker := NewTracker([]Target{
		{ID: "parser_1", Role: "parser"},
		{ID: "images_1", Role: "images_downloader", Window: 90 * time.Second},
	}, 30*time.Second)
	tracker.Observe(Sample{NodeID: "parser_1", Count: 1, InFlight: 1, Generation: 1}, base)
	tracker.Observe(Sample{NodeID: "images_1", Count: 1, InFlight: 1, Generation: 1}, base)

	// At the default window only parser_1 is stalled; images_1 holds a
	// longer window and is not.
	got := stalledIDs(tracker, base.Add(30*time.Second))
	if len(got) != 1 || got[0] != "parser_1" {
		t.Fatalf("expected [parser_1] at the default window, got %v", got)
	}
	// At its own window images_1 stalls too (and parser_1, whose suppression
	// window already elapsed, is re-reported).
	got = stalledIDs(tracker, base.Add(90*time.Second))
	if len(got) != 2 {
		t.Fatalf("expected both nodes at the long window, got %v", got)
	}
}

func TestStalledPerNodeWindowAppliesToSuppression(t *testing.T) {
	base := time.Now()
	tracker := NewTracker([]Target{
		{ID: "parser_1", Role: "parser"},
		{ID: "images_1", Role: "images_downloader", Window: 90 * time.Second},
	}, 30*time.Second)
	tracker.Observe(Sample{NodeID: "images_1", Count: 1, InFlight: 1, Generation: 1}, base)

	got := stalledIDs(tracker, base.Add(90*time.Second))
	if len(got) != 1 || got[0] != "images_1" {
		t.Fatalf("expected [images_1], got %v", got)
	}
	tracker.Reset("images_1", base.Add(90*time.Second))

	// The override window also governs re-report suppression: 30s after the
	// report (a full default window) images_1 must stay quiet.
	if ids := stalledIDs(tracker, base.Add(120*time.Second)); len(ids) != 0 {
		t.Fatalf("reported node must be suppressed for its own window, got %v", ids)
	}
	if got := stalledIDs(tracker, base.Add(180*time.Second)); len(got) != 1 || got[0] != "images_1" {
		t.Fatalf("expected [images_1] once its suppression window elapsed, got %v", got)
	}
}
