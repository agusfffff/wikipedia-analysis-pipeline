package leadership

import (
	"sort"
	"strconv"
	"strings"
	"sync"
)

// peerState is the last known connectivity of one peer, with the generation
// of the session involved, so a leadership term can restart a peer with the
// same generation bookkeeping the live event stream uses.
type peerState struct {
	state      string
	generation uint64
}

// Tracker records the last known connectivity state of every peer for logs
// and for leadership handoff. The watchdog event loop and the leader-change
// drainer access it concurrently, so it guards the map with a mutex.
type Tracker struct {
	mu     sync.Mutex
	states map[int]peerState
}

func NewTracker(peers map[int]string) *Tracker {
	states := make(map[int]peerState, len(peers))
	for peerID := range peers {
		states[peerID] = peerState{state: "connecting"}
	}
	return &Tracker{states: states}
}

func (t *Tracker) Set(peerID int, state string, generation uint64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.states[peerID] = peerState{state: state, generation: generation}
}

func (t *Tracker) Generation(peerID int) uint64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.states[peerID].generation
}

// DownPeers returns the IDs of every peer currently known down, sorted for
// deterministic restarts on leadership assumption.
func (t *Tracker) DownPeers() []int {
	t.mu.Lock()
	defer t.mu.Unlock()
	var ids []int
	for id, st := range t.states {
		if st.state == "down" {
			ids = append(ids, id)
		}
	}
	sort.Ints(ids)
	return ids
}

func (t *Tracker) Snapshot() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	ids := make([]int, 0, len(t.states))
	for id := range t.states {
		ids = append(ids, id)
	}
	sort.Ints(ids)
	parts := make([]string, 0, len(ids))
	for _, id := range ids {
		parts = append(parts, strconv.Itoa(id)+"="+t.states[id].state)
	}
	return strings.Join(parts, " ")
}
