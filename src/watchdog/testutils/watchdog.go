package testutils

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"sort"
	"sync"
	"testing"
	"time"

	"tp-wikimedia/common/ready"
	"tp-wikimedia/watchdog/executor"
	"tp-wikimedia/watchdog/internal/testutil"
	"tp-wikimedia/watchdog/protocol"
)

// SyncBuffer makes bytes.Buffer safe for concurrent slog output.
type SyncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *SyncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *SyncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// DiscardSender drops every control message; the stress test only needs the
// election's sends to fail fast, exactly as if every peer were disconnected.
type DiscardSender struct{}

func (DiscardSender) Send(context.Context, int, protocol.Control) bool { return false }

// PingSourceTracker records how many pings each UDP remote sent to one fake
// node, so tests can assert that exactly one monitor socket (the leader's)
// pings at any time and that a failed leader's source goes silent.
type PingSourceTracker struct {
	mu      sync.Mutex
	pings   int
	remotes map[string]int
}

func (s *PingSourceTracker) Record(remote *net.UDPAddr) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pings++
	if s.remotes == nil {
		s.remotes = make(map[string]int)
	}
	s.remotes[remote.String()]++
}

func (s *PingSourceTracker) Reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pings = 0
	s.remotes = make(map[string]int)
}

func (s *PingSourceTracker) PingCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pings
}

func (s *PingSourceTracker) CountFrom(remote string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.remotes[remote]
}

func (s *PingSourceTracker) CountExcept(remote string) int {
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

func (s *PingSourceTracker) SnapshotRemotes() map[string]int {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]int, len(s.remotes))
	for src, n := range s.remotes {
		out[src] = n
	}
	return out
}

func (s *PingSourceTracker) DominantRemote() string {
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

func RemotesExcept(remotes map[string]int, exclude string) []string {
	var out []string
	for src := range remotes {
		if src != exclude {
			out = append(out, src)
		}
	}
	sort.Strings(out)
	return out
}

func RedirectReady(t *testing.T) {
	t.Helper()
	ready.Path = t.TempDir() + "/ready"
}

// OpenSocket reserves a TCP control socket, retrying the bind so a restarted
// watchdog can reuse its previous port once the old listener is closed.
func OpenSocket(t *testing.T, wantPort int) (net.Listener, string) {
	t.Helper()
	for attempt := 0; attempt < 50; attempt++ {
		tcp, err := net.Listen("tcp4", fmt.Sprintf("127.0.0.1:%d", wantPort))
		if err != nil {
			if wantPort != 0 {
				continue
			}
			t.Fatalf("listen tcp: %v", err)
		}
		return tcp, tcp.Addr().String()
	}
	t.Fatalf("could not bind port %d", wantPort)
	return nil, ""
}

func WaitFor(t *testing.T, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		timer := time.NewTimer(10 * time.Millisecond)
		<-timer.C
	}
	t.Fatalf("timed out waiting for %s", desc)
}

// WaitForCall polls the fake controller until a call matching pred is
// recorded and returns it.
func WaitForCall(t *testing.T, f *testutil.FakeContainerController, timeout time.Duration, pred func(testutil.ContainerCall) bool) testutil.ContainerCall {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for _, call := range f.Snapshot() {
			if pred(call) {
				return call
			}
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for matching call, got %v", f.Snapshot())
	return testutil.ContainerCall{}
}

func KillCallFor(id string) func(testutil.ContainerCall) bool {
	return func(c testutil.ContainerCall) bool { return c.Kind == "kill" && c.ID == id }
}

func OrchestrationControllers() map[int]executor.ContainerController {
	return map[int]executor.ContainerController{
		1: &testutil.FakeContainerController{},
		2: &testutil.FakeContainerController{},
		3: &testutil.FakeContainerController{},
	}
}
