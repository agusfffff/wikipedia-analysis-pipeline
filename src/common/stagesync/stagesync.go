package stagesync

import "sync"

type Report struct {
	ReplicaID int
	Received  uint32
	Eofs      uint32
	Expected  uint32
}

type Result struct {
	Closed    bool
	Broadcast *Report
}

type clientState struct {
	received uint32
	eofs     uint32
	expected uint32
	closed   bool
	seenEOF  map[string]struct{}
	reports  map[int]Report
}

type Tracker struct {
	mu        sync.Mutex
	replicaID int
	upstreams int
	clients   map[string]*clientState
	finished  map[string]struct{}
}

func New(replicaID, upstreams int) *Tracker {
	return &Tracker{
		replicaID: replicaID,
		upstreams: upstreams,
		clients:   make(map[string]*clientState),
		finished:  make(map[string]struct{}),
	}
}

func (t *Tracker) RecordData(clientID string) Result {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.isFinished(clientID) {
		return Result{}
	}
	c := t.getClient(clientID)
	c.received++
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

// Finish marks the client as finished and drops its state. The caller invokes
// it only after its close action (the final publishes) succeeded: until then a
// nacked message redelivers and HandleReport signals Closed again, so a failed
// publish retries instead of being lost. Callers must make the close action
// idempotent; downstream stages deduplicate by replica ID.
func (t *Tracker) Finish(clientID string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.finished[clientID] = struct{}{}
	delete(t.clients, clientID)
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
