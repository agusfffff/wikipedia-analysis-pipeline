package watchdog

import "time"

// ProgressSample distills a valid node pong into progress evidence for the
// stalled-comparative rule.
type ProgressSample struct {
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

// stalledNode is one stalled detection ready to be reported.
type stalledNode struct {
	id         string
	role       string
	generation uint64
}

// progressTracker folds progress samples per node and role using the
// monitor's local monotonic clock. It is owned by the monitor loop and is
// not safe for concurrent use.
type progressTracker struct {
	window time.Duration
	nodes  map[string]*nodeProgress
	roles  map[string][]string
}

func newProgressTracker(targets []NodeTarget, window time.Duration) *progressTracker {
	t := &progressTracker{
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

// observe folds one sample taken at now. A generation change resets the node
// baseline, so stalled detection only measures the current process.
func (t *progressTracker) observe(s ProgressSample, now time.Time) {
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

// stalled returns every node whose count did not advance for the whole
// window while another replica of the same role did advance within it.
// A node only qualifies once it has done real work in its current
// generation: a replica stuck before its first processed item is left to
// the down-by-timeouts path, so a fresh idle replica is never restarted
// just because its sibling is busy. Singleton roles and all-quiet roles
// never produce detections.
func (t *progressTracker) stalled(now time.Time) []stalledNode {
	var out []stalledNode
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
			if !roleAdvanced(t, ids, id, now) {
				continue
			}
			out = append(out, stalledNode{id: id, role: role, generation: np.generation})
		}
	}
	return out
}

func roleAdvanced(t *progressTracker, ids []string, self string, now time.Time) bool {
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

// reset records a stall report so the node is not re-reported before a full
// window elapsed. The true progress baseline is preserved: a reported node
// must not count as role-advance evidence for its replicas.
func (t *progressTracker) reset(id string, now time.Time) {
	if np := t.nodes[id]; np != nil {
		np.lastReport = now
		np.haveReport = true
	}
}
