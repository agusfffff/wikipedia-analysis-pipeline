package watchdog

import (
	"net"
	"sort"
	"sync"
)

// pingSourceTracker records how many pings each UDP remote sent to one fake
// node, so tests can assert that exactly one monitor socket (the leader's)
// pings at any time and that a failed leader's source goes silent.
type pingSourceTracker struct {
	mu      sync.Mutex
	pings   int
	remotes map[string]int
}

func (s *pingSourceTracker) record(remote *net.UDPAddr) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pings++
	if s.remotes == nil {
		s.remotes = make(map[string]int)
	}
	s.remotes[remote.String()]++
}

func (s *pingSourceTracker) reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pings = 0
	s.remotes = make(map[string]int)
}

func (s *pingSourceTracker) pingCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pings
}

func (s *pingSourceTracker) countFrom(remote string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.remotes[remote]
}

func (s *pingSourceTracker) countExcept(remote string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	total := 0
	for src, n := range s.remotes {
		if src != remote {
			total += n
		}
	}
	return total
}

func (s *pingSourceTracker) snapshotRemotes() map[string]int {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]int, len(s.remotes))
	for src, n := range s.remotes {
		out[src] = n
	}
	return out
}

func (s *pingSourceTracker) dominantRemote() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	best, bestN := "", -1
	for src, n := range s.remotes {
		if n > bestN {
			best, bestN = src, n
		}
	}
	return best
}

func remotesExcept(remotes map[string]int, exclude string) []string {
	var out []string
	for src := range remotes {
		if src != exclude {
			out = append(out, src)
		}
	}
	sort.Strings(out)
	return out
}
