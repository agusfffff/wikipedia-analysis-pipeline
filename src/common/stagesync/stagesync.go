package stagesync

import (
	"log/slog"
	"sync"

	"tp-wikimedia/common/state"
)

const DefaultFlushEvery uint32 = 10

type Report struct {
	ReplicaID int    `json:"replica_id"`
	Received  uint32 `json:"received"`
	Eofs      uint32 `json:"eofs"`
	Expected  uint32 `json:"expected"`
}

type Result struct {
	Closed    bool
	Broadcast *Report
}

type clientState struct {
	received   uint32
	eofs       uint32
	expected   uint32
	closed     bool
	dirtyCount uint32
	seenEOF    map[string]struct{}
	reports    map[int]Report
}

type persistedClient struct {
	Received uint32          `json:"received"`
	Eofs     uint32          `json:"eofs"`
	Expected uint32          `json:"expected"`
	Closed   bool            `json:"closed"`
	Finished bool            `json:"finished"`
	SeenEOF  map[string]bool `json:"seen_eof,omitempty"`
	Reports  map[int]Report  `json:"reports,omitempty"`
}

type Tracker struct {
	mu         sync.Mutex
	replicaID  int
	upstreams  int
	flushEvery uint32
	store      *state.ClientStore[persistedClient]
	clients    map[string]*clientState
	finished   map[string]struct{}
}

func New(replicaID, upstreams int) *Tracker {
	return &Tracker{
		replicaID:  replicaID,
		upstreams:  upstreams,
		flushEvery: DefaultFlushEvery,
		clients:    make(map[string]*clientState),
		finished:   make(map[string]struct{}),
	}
}

// NewPersistent creates a Tracker backed by atomic per-client snapshots in dir,
// immediately recovering any client states and finished markers persisted on disk.
// Data batch counts are persisted every flushEvery batches (defaults to DefaultFlushEvery
// if 0 is passed), on every EOF/Report/Finish transition, and on Flush().
func NewPersistent(replicaID, upstreams int, dir string, flushEvery uint32) (*Tracker, error) {
	tr := New(replicaID, upstreams)
	if err := tr.EnablePersistence(dir, flushEvery); err != nil {
		return nil, err
	}
	return tr, nil
}

// EnablePersistence attaches a disk store at dir and loads any previously saved state.
func (t *Tracker) EnablePersistence(dir string, flushEvery uint32) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	if flushEvery == 0 {
		flushEvery = DefaultFlushEvery
	}
	t.flushEvery = flushEvery
	t.store = state.NewClientStore[persistedClient](dir)

	all, err := t.store.LoadAll()
	if err != nil {
		return err
	}
	for clientID, snap := range all {
		if snap.Finished {
			t.finished[clientID] = struct{}{}
			delete(t.clients, clientID)
			continue
		}
		seen := make(map[string]struct{}, len(snap.SeenEOF))
		for k := range snap.SeenEOF {
			seen[k] = struct{}{}
		}
		reports := make(map[int]Report, len(snap.Reports))
		for k, v := range snap.Reports {
			reports[k] = v
		}
		t.clients[clientID] = &clientState{
			received: snap.Received,
			eofs:     snap.Eofs,
			expected: snap.Expected,
			closed:   snap.Closed,
			seenEOF:  seen,
			reports:  reports,
		}
	}
	return nil
}

func (t *Tracker) RecordData(clientID string) Result {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.isFinished(clientID) {
		return Result{}
	}
	c := t.getClient(clientID)
	c.received++
	c.dirtyCount++

	if c.closed || c.dirtyCount >= t.flushEvery {
		t.persistClientLocked(clientID, c)
	}
	if !c.closed {
		return Result{}
	}
	return Result{Broadcast: t.reportLocked(c)}
}

func (t *Tracker) RecordUpstreamEOF(clientID, upstreamKey string, expected uint32) Result {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.isFinished(clientID) {
		return Result{}
	}
	c := t.getClient(clientID)
	if upstreamKey != "" {
		if _, dup := c.seenEOF[upstreamKey]; dup {
			// already counted: re-broadcast the current report so a redelivered
			// EOF (nack/requeue) retries a previously failed publish
			return Result{Broadcast: t.reportLocked(c)}
		}
		c.seenEOF[upstreamKey] = struct{}{}
	}
	c.eofs++
	c.expected += expected
	c.closed = true
	t.persistClientLocked(clientID, c)
	return Result{Broadcast: t.reportLocked(c)}
}

func (t *Tracker) HandleReport(clientID string, r Report) Result {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.isFinished(clientID) {
		return Result{}
	}
	c := t.getClient(clientID)

	last, ok := c.reports[r.ReplicaID]
	if !ok || (r.Received >= last.Received && r.Eofs >= last.Eofs) {
		c.reports[r.ReplicaID] = r
	}

	var broadcast *Report
	if !c.closed {
		c.closed = true
		broadcast = t.reportLocked(c)
	}
	t.persistClientLocked(clientID, c)

	var totalReceived, totalEOFs, totalExpected uint32
	for _, rep := range c.reports {
		totalReceived += rep.Received
		totalEOFs += rep.Eofs
		totalExpected += rep.Expected
	}
	if totalEOFs != uint32(t.upstreams) || totalReceived != totalExpected {
		return Result{Broadcast: broadcast}
	}

	return Result{Closed: true, Broadcast: broadcast}
}

// Finish marks the client as finished and drops its in-memory state. The caller
// invokes it only after its close action (the final publishes) succeeded: until
// then a nacked message redelivers and HandleReport signals Closed again, so a
// failed publish retries instead of being lost. Callers must make the close
// action idempotent; downstream stages deduplicate by replica ID.
func (t *Tracker) Finish(clientID string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.finished[clientID] = struct{}{}
	delete(t.clients, clientID)
	t.persistFinishedLocked(clientID)
}

// Flush persists all active clients with pending uncommitted batch counts to disk.
// Should be called during a node's clean shutdown.
func (t *Tracker) Flush() error {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.store == nil {
		return nil
	}
	var firstErr error
	for clientID, c := range t.clients {
		if c.dirtyCount > 0 {
			if err := t.saveClientLocked(clientID, c); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}

func (t *Tracker) IsFinished(clientID string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.isFinished(clientID)
}

func (t *Tracker) isFinished(clientID string) bool {
	_, ok := t.finished[clientID]
	return ok
}

func (t *Tracker) getClient(clientID string) *clientState {
	c, ok := t.clients[clientID]
	if !ok {
		c = &clientState{
			seenEOF: make(map[string]struct{}),
			reports: make(map[int]Report),
		}
		t.clients[clientID] = c
	}
	return c
}

func (t *Tracker) reportLocked(c *clientState) *Report {
	return &Report{
		ReplicaID: t.replicaID,
		Received:  c.received,
		Eofs:      c.eofs,
		Expected:  c.expected,
	}
}

func (t *Tracker) persistClientLocked(clientID string, c *clientState) {
	if err := t.saveClientLocked(clientID, c); err != nil {
		slog.Error("failed to persist stagesync client state", "client", clientID, "err", err)
	}
}

func (t *Tracker) saveClientLocked(clientID string, c *clientState) error {
	if t.store == nil {
		c.dirtyCount = 0
		return nil
	}
	seen := make(map[string]bool, len(c.seenEOF))
	for k := range c.seenEOF {
		seen[k] = true
	}
	snap := persistedClient{
		Received: c.received,
		Eofs:     c.eofs,
		Expected: c.expected,
		Closed:   c.closed,
		Finished: false,
		SeenEOF:  seen,
		Reports:  c.reports,
	}
	if err := t.store.Save(clientID, snap); err != nil {
		return err
	}
	c.dirtyCount = 0
	return nil
}

func (t *Tracker) persistFinishedLocked(clientID string) {
	if t.store == nil {
		return
	}
	if err := t.store.Save(clientID, persistedClient{Finished: true}); err != nil {
		slog.Error("failed to persist stagesync finished marker", "client", clientID, "err", err)
	}
}
