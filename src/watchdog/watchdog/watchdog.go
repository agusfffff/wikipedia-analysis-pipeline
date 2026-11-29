package watchdog

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"tp-wikimedia/common/ready"
)

const eventAttr = "event"

const leadershipChannelCapacity = 64

// peerState is the last known connectivity of one peer, with the generation
// of the session involved, so a leadership term can restart a peer with the
// same generation bookkeeping the live event stream uses.
type peerState struct {
	state      string
	generation uint64
}

// peerTracker records the last known connectivity state of every peer for
// logs and for leadership handoff. The event loop and the leader-change
// drainer access it concurrently, so it guards the map with a mutex.
type peerTracker struct {
	mu     sync.Mutex
	states map[int]peerState
}

func newPeerTracker(peers map[int]string) *peerTracker {
	states := make(map[int]peerState, len(peers))
	for peerID := range peers {
		states[peerID] = peerState{state: "connecting"}
	}
	return &peerTracker{states: states}
}

func (t *peerTracker) set(peerID int, state string, generation uint64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.states[peerID] = peerState{state: state, generation: generation}
}

func (t *peerTracker) get(peerID int) string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.states[peerID].state
}

func (t *peerTracker) generation(peerID int) uint64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.states[peerID].generation
}

// downPeers returns the IDs of every peer currently known down, sorted for
// deterministic restarts on leadership assumption.
func (t *peerTracker) downPeers() []int {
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

func (t *peerTracker) snapshot() string {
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

// leadershipTerm bundles everything owned by one self-leadership period: its
// own context, the executor event channel shared by the monitor and the
// executor, and a done channel closed once both returned. A new term is
// created on every assumption, so events from an old term can never reach a
// new one: their channels, monitor socket and executor state are all fresh.
type leadershipTerm struct {
	ctx    context.Context
	cancel context.CancelFunc
	events chan ExecutorEvent
	done   chan struct{}
}

// Watchdog orchestrates the persistent TCP peer mesh and the bully election
// over the control socket opened by Run (or supplied pre-bound by tests
// through run). A single event loop forwards mesh connectivity events into
// the election while a dedicated goroutine drains leader changes, so all
// cross-component wiring lives in one place. Each self-leadership term gets
// its own monitor and executor; followers run neither and never restart
// anything.
type Watchdog struct {
	cfg        Config
	generation uint64
	logger     *slog.Logger
	containers ContainerController

	leader       atomic.Int64
	readyCreated bool

	// fatalErrs receives the first fatal monitor/executor error of the
	// current leadership term; consumeEvents selects on it.
	fatalErrs chan error

	mu   sync.Mutex
	term *leadershipTerm
}

func New(cfg Config, generation uint64, logger *slog.Logger, containers ContainerController) *Watchdog {
	if logger == nil {
		logger = slog.Default()
	}
	return &Watchdog{
		cfg:        cfg,
		generation: generation,
		logger:     logger.With("wd_id", cfg.ID),
		containers: containers,
		fatalErrs:  make(chan error, 1),
	}
}

// Leader returns the last coordinator announced to this node, or 0 when the
// cluster has none yet.
func (w *Watchdog) Leader() int {
	return int(w.leader.Load())
}

// Run clears a stale readiness file, opens the control socket and delegates
// to run, so a restart never inherits the readiness of a previous process.
func (w *Watchdog) Run(ctx context.Context) error {
	if err := os.Remove(ready.Path); err != nil && !errors.Is(err, os.ErrNotExist) {
		w.logger.Warn("while clearing stale ready file", "err", err)
	}

	control, err := net.Listen("tcp4", fmt.Sprintf(":%d", w.cfg.ControlPort))
	if err != nil {
		return fmt.Errorf("listen control port %d: %w", w.cfg.ControlPort, err)
	}
	defer control.Close()

	return w.run(ctx, control)
}

// run starts both components on the given pre-bound control socket and
// consumes their events until one fails or ctx is cancelled. It returns nil
// on a clean shutdown and the component error on a fatal failure.
func (w *Watchdog) run(ctx context.Context, control net.Listener) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	cfg := w.cfg
	peers := selflessPeers(cfg.ID, cfg.Peers)
	mesh := NewPeerMesh(cfg.ID, w.generation, peers, control, cfg.Mesh, w.logger)
	el := NewElection(cfg.ID, peers, mesh, cfg.Election, w.logger)

	errs := make(chan error, 2)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		errs <- mesh.Run(ctx)
	}()
	go func() {
		defer wg.Done()
		errs <- el.Run(ctx, mesh.Controls())
	}()

	w.logger.Info("watchdog started", eventAttr, "WD_STARTED",
		"id", w.cfg.ID, "peers", w.cfg.Peers, "generation", w.generation)

	ready.Mark()
	w.readyCreated = true

	tracker := newPeerTracker(peers)
	runErr, fatal := w.consumeEvents(ctx, cancel, mesh.Events(), el, tracker, errs, 2)

	// Join the leadership term (if any) so a stopped watchdog never keeps
	// pinging or restarting behind the caller's back.
	w.stopLeadership()

	wg.Wait()

	if w.readyCreated {
		if err := os.Remove(ready.Path); err != nil && !errors.Is(err, os.ErrNotExist) {
			w.logger.Warn("while removing ready file", "err", err)
		}
	}

	if fatal {
		return fmt.Errorf("watchdog component failed: %w", runErr)
	}
	return nil
}

// consumeEvents forwards mesh connectivity events into the election and
// drains component errors until one fails or ctx is cancelled. Leader
// changes are drained by a dedicated goroutine whose lifecycle is joined to
// this loop: the election owner publishes changes with a blocking send and
// this loop forwards events with a blocking send, so coupling both in one
// select would be a circular wait whenever both queues fill up — a busy
// election must never stall event forwarding and vice versa. Each mesh and
// election goroutine sends exactly one error when it returns; the loop
// drains them all (componentCount) before exiting, so a component failure
// is never lost behind closed event channels. Fatal monitor/executor errors
// of the leadership term arrive on w.fatalErrs and cancel the watchdog the
// same way. It returns the first component error and whether it was fatal:
// a component ending while the parent context is still alive failed on its
// own, while one ending after parent cancellation is a graceful shutdown.
func (w *Watchdog) consumeEvents(ctx context.Context, cancel context.CancelFunc,
	events <-chan ConnectivityEvent, el *Election, tracker *peerTracker,
	errs <-chan error, componentCount int) (error, bool) {
	var changesDone chan struct{}
	if el != nil {
		changesDone = make(chan struct{})
		go func() {
			defer close(changesDone)
			for change := range el.LeaderChanges() {
				w.handleLeaderChange(ctx, change, tracker)
			}
		}()
	}

	var runErr error
	fatal := false
	pending := componentCount
	for events != nil || pending > 0 {
		select {
		case ev, ok := <-events:
			if !ok {
				events = nil
				continue
			}
			w.handlePeerEvent(ctx, ev, el, tracker)
		case err := <-errs:
			pending--
			if runErr == nil {
				runErr = err
				fatal = err != nil && ctx.Err() == nil
			}
			cancel()
		case err := <-w.fatalErrs:
			if runErr == nil {
				runErr = err
				fatal = true
			}
			cancel()
		}
	}
	// The election closed leaderChanges when it returned (all component
	// errors are drained by now), so the drainer terminates once it applied
	// every pending change.
	if changesDone != nil {
		<-changesDone
	}
	return runErr, fatal
}

// handlePeerEvent forwards connectivity transitions into the election so it
// can fence coordinators from down peers and re-announce to rejoined ones,
// keeps the snapshot used when this node becomes leader and, only while it
// leads, forwards watchdog restart/recovery events into the current
// leadership term.
func (w *Watchdog) handlePeerEvent(ctx context.Context, ev ConnectivityEvent, el *Election, tracker *peerTracker) {
	switch ev.Kind {
	case ConnectivityDown:
		tracker.set(ev.PeerID, "down", ev.Generation)
	case ConnectivityUp:
		tracker.set(ev.PeerID, "up", ev.Generation)
	}
	el.NotifyPeerEvent(ctx, ev)

	switch ev.Kind {
	case ConnectivityDown:
		w.forwardPeerEvent(ExecutorEvent{
			Kind:       RestartRequested,
			TargetID:   w.peerContainer(ev.PeerID),
			TargetKind: TargetWatchdog,
			Reason:     "peer_down",
			Generation: ev.Generation,
		})
	case ConnectivityUp:
		w.forwardPeerEvent(ExecutorEvent{
			Kind:       RecoveryObserved,
			TargetID:   w.peerContainer(ev.PeerID),
			TargetKind: TargetWatchdog,
			Generation: ev.Generation,
		})
	}
}

// forwardPeerEvent delivers one watchdog-level event to the current
// leadership term. Followers have no term and drop the event; a term being
// torn down never blocks the caller, the send aborts with its context.
func (w *Watchdog) forwardPeerEvent(ev ExecutorEvent) {
	w.mu.Lock()
	term := w.term
	w.mu.Unlock()
	if term == nil {
		return
	}
	select {
	case term.events <- ev:
	case <-term.ctx.Done():
	}
}

// handleLeaderChange transitions the leadership term: assuming self
// leadership starts a fresh term (context, executor channel, monitor and
// executor) after cancelling and joining any previous one, so two terms
// never overlap; any other leader tears the local term down. The leader
// flag is stored after the term transition so peers events observed by the
// forwarding path always see a consistent term.
func (w *Watchdog) handleLeaderChange(ctx context.Context, change LeaderChange, tracker *peerTracker) {
	if change.NewLeader == w.cfg.ID {
		w.startLeadership(ctx, tracker)
	} else {
		w.stopLeadership()
	}
	w.leader.Store(int64(change.NewLeader))

	attrs := []any{
		eventAttr, "WD_LEADER_CHANGED",
		"old_leader", change.OldLeader,
		"new_leader", change.NewLeader,
	}
	if change.NewLeader == w.cfg.ID {
		attrs = append(attrs, "peers", tracker.snapshot())
	}
	w.logger.Info("leader changed", attrs...)
}

// startLeadership creates the term for a new self-leadership period and
// launches its monitor and executor. Peers already known down are enqueued
// right away: the monitor only reports transitions, and their
// ConnectivityDown predates this term, so assumption is the only place that
// can restart them.
func (w *Watchdog) startLeadership(ctx context.Context, tracker *peerTracker) {
	w.stopLeadership()

	termCtx, cancel := context.WithCancel(ctx)
	term := &leadershipTerm{
		ctx:    termCtx,
		cancel: cancel,
		events: make(chan ExecutorEvent, leadershipChannelCapacity),
		done:   make(chan struct{}),
	}
	w.mu.Lock()
	w.term = term
	w.mu.Unlock()

	w.logger.Info("leadership assumed", eventAttr, "WD_LEADERSHIP_ASSUMED",
		"peers", tracker.snapshot())

	go func() {
		defer close(term.done)
		monitor := NewNodeMonitor(w.cfg.Monitor, term.events, w.logger)
		executor := NewActionExecutor(w.cfg.Executor, w.containers, term.events, w.logger)
		errs := make(chan error, 2)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			errs <- monitor.Run(termCtx)
		}()
		go func() {
			defer wg.Done()
			errs <- executor.Run(termCtx)
		}()
		wg.Wait()
		close(errs)
		for err := range errs {
			// Errors caused by the term's own cancellation (leadership lost
			// or watchdog shutdown) are expected; only a failure while the
			// context is still alive is fatal to the watchdog.
			if err != nil && termCtx.Err() == nil {
				select {
				case w.fatalErrs <- err:
				default:
				}
			}
		}
	}()

	for _, peerID := range tracker.downPeers() {
		w.logger.Info("restarting peer known down on assumption",
			eventAttr, "WD_PEER_RESTART_ENQUEUED", "peer_id", peerID)
		select {
		case term.events <- ExecutorEvent{
			Kind:       RestartRequested,
			TargetID:   w.peerContainer(peerID),
			TargetKind: TargetWatchdog,
			Reason:     "peer_down",
			Generation: tracker.generation(peerID),
		}:
		case <-term.ctx.Done():
		}
	}
}

// stopLeadership cancels the current leadership term and joins it, so no
// monitor or executor of the old term outlives the transition into a new
// one. It is a no-op for followers.
func (w *Watchdog) stopLeadership() {
	w.mu.Lock()
	term := w.term
	w.term = nil
	w.mu.Unlock()
	if term == nil {
		return
	}
	term.cancel()
	<-term.done
}

// peerContainer maps a peer ID to the container the executor restarts: the
// host part of the configured host:port address.
func (w *Watchdog) peerContainer(peerID int) string {
	addr := w.cfg.Peers[peerID]
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return addr
	}
	return host
}

func selflessPeers(selfID int, peers map[int]string) map[int]string {
	out := make(map[int]string, len(peers))
	for peerID, addr := range peers {
		if peerID != selfID {
			out[peerID] = addr
		}
	}
	return out
}
