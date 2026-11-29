// Package progress folds node progress evidence into stalled detections
// using the comparative rule: a node is stalled when its count did not
// advance for a whole window while another replica of the same role did.
// It is pure logic with no concurrency; the caller owns the clock.
package progress

import "time"

// Target identifies one monitored node for stalled detection.
type Target struct {
	ID   string
	Role string
}

// Sample distills a valid node pong into progress evidence for the
// stalled-comparative rule.
type Sample struct {
	NodeID     string
	Role       string
	Count      uint64
	Generation uint64
}

// nodeProgress is the stalled-detection baseline of one node.
type nodeProgress struct {
	generation  uint64
	count       uint64
	lastAdvance time.Time
	haveSample  bool
	lastReport  time.Time
	haveReport  bool
	// lastWork is the last real count increase, as opposed to lastAdvance
	// which also moves on generation resets. Only actual work may serve as
	// role-advance evidence; a restarted replica is quiet until it processes
	// again, otherwise one restart cascades stalled restarts across the role.
	lastWork time.Time
}

// StalledNode is one stalled detection ready to be reported.
type StalledNode struct {
	ID         string
	Role       string
	Generation uint64
}

// Tracker folds progress samples per node and role using the caller's
// monotonic clock. It is not safe for concurrent use.
type Tracker struct {
	window time.Duration
	nodes  map[string]*nodeProgress
	roles  map[string][]string
}

func NewTracker(targets []Target, window time.Duration) *Tracker {
	t := &Tracker{
		window: window,
		nodes:  make(map[string]*nodeProgress, len(targets)),
		roles:  make(map[string][]string),
	}
	for _, target := range targets {
		if _, ok := t.nodes[target.ID]; ok {
			continue
		}
		t.nodes[target.ID] = &nodeProgress{}
		t.roles[target.Role] = append(t.roles[target.Role], target.ID)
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
		np.lastAdvance = now
		np.haveSample = true
		// Only real work is role-advance evidence. A (re)started replica
		// reporting count 0 has done nothing yet in this generation; seeding
		// lastWork from that baseline made an unsampled restarted replica
		// look like recent progress and cascaded stalled restarts across
		// healthy quiet replicas.
		if s.Count > 0 {
			np.lastWork = now
		} else {
			np.lastWork = time.Time{}
		}
		return
	}
	if s.Count > np.count {
		np.count = s.Count
		np.lastAdvance = now
		np.lastWork = now
	}
}

// Stalled returns every node whose count did not advance for the whole
// window while another replica of the same role did advance within it.
// A node only qualifies once it has done real work in its current
// generation: a replica stuck before its first processed item is left to
// the down-by-timeouts path, so a fresh idle replica is never restarted
// just because its sibling is busy. Singleton roles and all-quiet roles
// never produce detections.
func (t *Tracker) Stalled(now time.Time) []StalledNode {
	var out []StalledNode
	for role, ids := range t.roles {
		if len(ids) < 2 {
			continue
		}
		for _, id := range ids {
			np := t.nodes[id]
			if !np.haveSample || now.Sub(np.lastAdvance) < t.window {
				continue
			}
			if np.lastWork.IsZero() {
				continue
			}
			if np.haveReport && now.Sub(np.lastReport) < t.window {
				continue
			}
			if !t.roleAdvanced(ids, id, now) {
				continue
			}
			out = append(out, StalledNode{ID: id, Role: role, Generation: np.generation})
		}
	}
	return out
}

func (t *Tracker) roleAdvanced(ids []string, self string, now time.Time) bool {
	for _, id := range ids {
		if id == self {
			continue
		}
		np := t.nodes[id]
		if np.haveSample && !np.lastWork.IsZero() && now.Sub(np.lastWork) < t.window {
			return true
		}
	}
	return false
}

// Reset records a stall report so the node is not re-reported before a full
// window elapsed. The true progress baseline is preserved: a reported node
// must not count as role-advance evidence for its replicas.
func (t *Tracker) Reset(id string, now time.Time) {
	if np := t.nodes[id]; np != nil {
		np.lastReport = now
		np.haveReport = true
	}
}
