// Package progress folds node progress evidence into stalled detections
// using the in-flight rule: a node is stalled when it holds messages that
// entered but never completed for a whole window. A node with no in-flight
// messages is merely idle and is never restarted by this rule. It is pure
// logic with no concurrency; the caller owns the clock.
package progress

import "time"

// Target identifies one monitored node for stalled detection. Window
// overrides the tracker default stalled window for this node alone; zero
// uses the default.
type Target struct {
	ID     string
	Role   string
	Window time.Duration
}

// Sample distills a valid node pong into progress evidence for the
// stalled rule: a node is stalled when it holds in-flight messages that
// never complete for a whole window.
type Sample struct {
	NodeID     string
	Role       string
	Count      uint64
	InFlight   uint64
	Generation uint64
}

// nodeProgress is the stalled-detection baseline of one node.
type nodeProgress struct {
	role         string
	window       time.Duration
	generation   uint64
	count        uint64
	inFlight     uint64
	lastProgress time.Time
	haveSample   bool
	lastReport   time.Time
	haveReport   bool
}

// StalledNode is one stalled detection ready to be reported.
type StalledNode struct {
	ID         string
	Role       string
	Generation uint64
}

// Tracker folds progress samples per node using the caller's monotonic
// clock. It is not safe for concurrent use.
type Tracker struct {
	window time.Duration
	nodes  map[string]*nodeProgress
}

func NewTracker(targets []Target, window time.Duration) *Tracker {
	t := &Tracker{
		window: window,
		nodes:  make(map[string]*nodeProgress, len(targets)),
	}
	for _, target := range targets {
		if _, ok := t.nodes[target.ID]; ok {
			continue
		}
		window := target.Window
		if window <= 0 {
			window = t.window
		}
		t.nodes[target.ID] = &nodeProgress{role: target.Role, window: window}
	}
	return t
}

// Observe folds one sample taken at now. A generation change resets the node
// baseline, so stalled detection only measures the current process.
func (t *Tracker) Observe(s Sample, now time.Time) {
	np := t.nodes[s.NodeID]
	if np == nil {
		return
	}
	if !np.haveSample || s.Generation != np.generation {
		np.generation = s.Generation
		np.count = s.Count
		np.inFlight = s.InFlight
		np.lastProgress = now
		np.haveSample = true
		return
	}
	if s.Count > np.count {
		np.count = s.Count
		np.lastProgress = now
	}
	if s.InFlight == 0 {
		np.lastProgress = now
	}
	np.inFlight = s.InFlight
}

// Stalled returns every node that holds in-flight messages and showed no
// progress for the whole window: neither a count increase nor an observed
// drain to zero in-flight. A node with no in-flight messages is idle, not
// stalled, no matter how long ago it last processed; an unobserved node is
// never reported.
func (t *Tracker) Stalled(now time.Time) []StalledNode {
	var out []StalledNode
	for id, np := range t.nodes {
		if !np.haveSample || np.inFlight == 0 {
			continue
		}
		if now.Sub(np.lastProgress) < np.window {
			continue
		}
		if np.haveReport && now.Sub(np.lastReport) < np.window {
			continue
		}
		out = append(out, StalledNode{ID: id, Role: np.role, Generation: np.generation})
	}
	return out
}

// Reset records a stall report so the node is not re-reported before a full
// window elapsed.
func (t *Tracker) Reset(id string, now time.Time) {
	if np := t.nodes[id]; np != nil {
		np.lastReport = now
		np.haveReport = true
	}
}
