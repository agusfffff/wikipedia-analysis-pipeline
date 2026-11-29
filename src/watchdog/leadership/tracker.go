package leadership

import (
	"fmt"
	"net"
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
	container  string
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
	for peerID, addr := range peers {
		states[peerID] = peerState{
			state:     "connecting",
			container: containerNameFor(peerID, addr),
		}
	}
	return &Tracker{states: states}
}

func containerNameFor(peerID int, addr string) string {
	host, _, err := net.SplitHostPort(addr)
	if err == nil && host != "" && net.ParseIP(host) == nil {
		return host
	}
	return ContainerName(peerID)
}

func (t *Tracker) Set(peerID int, state string, generation uint64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	st := t.states[peerID]
	st.state = state
	st.generation = generation
	if st.container == "" {
		st.container = ContainerName(peerID)
	}
	t.states[peerID] = st
}

func (t *Tracker) ContainerName(peerID int) string {
	t.mu.Lock()
	defer t.mu.Unlock()
	if st, ok := t.states[peerID]; ok && st.container != "" {
		return st.container
	}
	return ContainerName(peerID)
}

func (t *Tracker) Generation(peerID int) uint64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.states[peerID].generation
}

// DownPeers returns the IDs of every peer not currently up (either down or
// never connected since startup), sorted for deterministic restarts on
// leadership assumption.
func (t *Tracker) DownPeers() []int {
	t.mu.Lock()
	defer t.mu.Unlock()
	var ids []int
	for id, st := range t.states {
		if st.state != "up" {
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

// ContainerName is the fallback container name for a peer when its address
// does not carry a service hostname (e.g. loopback IP in tests).
func ContainerName(peerID int) string {
	return fmt.Sprintf("watchdog_%d", peerID)
}
