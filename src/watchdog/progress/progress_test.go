package progress

import (
	"reflect"
	"sort"
	"testing"
	"time"
)

type sample struct {
	at       time.Duration
	id       string
	count    uint64
	inFlight uint64
	gen      uint64
}

type check struct {
	at    time.Duration
	want  []StalledNode
	reset string
}

func TestTrackerStalledScenarios(t *testing.T) {
	parser1 := StalledNode{ID: "parser_1", Role: "parser", Generation: 1}
	parser1Gen2 := StalledNode{ID: "parser_1", Role: "parser", Generation: 2}
	gateway1 := StalledNode{ID: "gateway_1", Role: "gateway", Generation: 1}
	images1 := StalledNode{ID: "images_1", Role: "images_downloader", Generation: 1}
	defaultTargets := []Target{
		{ID: "parser_1", Role: "parser"},
		{ID: "parser_2", Role: "parser"},
		{ID: "gateway_1", Role: "gateway"},
	}

	var steadySamples []sample
	var steadyChecks []check
	for at := time.Duration(0); at <= 120*time.Second; at += 10 * time.Second {
		steadySamples = append(steadySamples, sample{at, "parser_1", uint64(at/time.Second) + 1, 3, 1})
		steadyChecks = append(steadyChecks, check{at: at})
	}

	cases := []struct {
		name    string
		targets []Target
		samples []sample
		checks  []check
	}{
		{
			name:    "hung node with inflight stalls after the window",
			samples: []sample{{0, "parser_1", 5, 2, 1}},
			checks: []check{
				{at: 29 * time.Second},
				{at: 30 * time.Second, want: []StalledNode{parser1}},
			},
		},
		{
			name:    "applies to singleton role",
			samples: []sample{{0, "gateway_1", 3, 1, 1}},
			checks:  []check{{at: 30 * time.Second, want: []StalledNode{gateway1}}},
		},
		{
			name:    "idle observed and unobserved nodes never stall",
			samples: []sample{{0, "parser_1", 5, 0, 1}},
			checks:  []check{{at: 60 * time.Second}},
		},
		{
			name:    "steady completion with constant inflight never stalls",
			samples: steadySamples,
			checks:  steadyChecks,
		},
		{
			name: "drained inflight is the last progress",
			samples: []sample{
				{10 * time.Second, "parser_1", 5, 0, 1},
				{12 * time.Second, "parser_1", 5, 4, 1},
			},
			checks: []check{
				{at: 39 * time.Second},
				{at: 40 * time.Second, want: []StalledNode{parser1}},
			},
		},
		{
			name: "completion resets the stalled clock",
			samples: []sample{
				{0, "parser_1", 5, 4, 1},
				{20 * time.Second, "parser_1", 6, 3, 1},
			},
			checks: []check{
				{at: 49 * time.Second},
				{at: 50 * time.Second, want: []StalledNode{parser1}},
			},
		},
		{
			name: "generation change resets the baseline",
			samples: []sample{
				{0, "parser_1", 5, 4, 1},
				{20 * time.Second, "parser_1", 0, 0, 2},
				{25 * time.Second, "parser_1", 0, 2, 2},
			},
			checks: []check{
				{at: 49 * time.Second},
				{at: 50 * time.Second, want: []StalledNode{parser1Gen2}},
			},
		},
		{
			name:    "reset suppresses retrigger for a window",
			samples: []sample{{0, "parser_1", 5, 2, 1}},
			checks: []check{
				{at: 30 * time.Second, want: []StalledNode{parser1}, reset: "parser_1"},
				{at: 59 * time.Second},
				{at: 60 * time.Second, want: []StalledNode{parser1}},
			},
		},
		{
			name: "per-node window override",
			targets: []Target{
				{ID: "parser_1", Role: "parser"},
				{ID: "images_1", Role: "images_downloader", Window: 90 * time.Second},
			},
			samples: []sample{{0, "parser_1", 1, 1, 1}, {0, "images_1", 1, 1, 1}},
			checks: []check{
				{at: 30 * time.Second, want: []StalledNode{parser1}},
				{at: 90 * time.Second, want: []StalledNode{images1, parser1}},
			},
		},
		{
			name: "override window governs re-report suppression",
			targets: []Target{
				{ID: "images_1", Role: "images_downloader", Window: 90 * time.Second},
			},
			samples: []sample{{0, "images_1", 1, 1, 1}},
			checks: []check{
				{at: 90 * time.Second, want: []StalledNode{images1}, reset: "images_1"},
				{at: 120 * time.Second},
				{at: 180 * time.Second, want: []StalledNode{images1}},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			base := time.Now()
			targets := tc.targets
			if targets == nil {
				targets = defaultTargets
			}
			tracker := NewTracker(targets, 30*time.Second)
			next := 0
			for _, chk := range tc.checks {
				for next < len(tc.samples) && tc.samples[next].at <= chk.at {
					s := tc.samples[next]
					tracker.Observe(Sample{NodeID: s.id, Count: s.count, InFlight: s.inFlight, Generation: s.gen}, base.Add(s.at))
					next++
				}
				got := tracker.Stalled(base.Add(chk.at))
				sort.Slice(got, func(i, j int) bool { return got[i].ID < got[j].ID })
				if !reflect.DeepEqual(got, chk.want) {
					t.Fatalf("Stalled at +%s = %v, want %v", chk.at, got, chk.want)
				}
				if chk.reset != "" {
					tracker.Reset(chk.reset, base.Add(chk.at))
				}
			}
		})
	}
}
