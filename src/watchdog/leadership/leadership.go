// Package leadership owns the self-leadership lifecycle of a watchdog: it
// starts or tears down leadership terms (each with its own node monitor and
// action executor) on leader changes, forwards watchdog-level restart and
// recovery events into the current term, and tracks the last known
// connectivity of every peer for logs and handoff.
package leadership

import (
	"context"
	"log/slog"
	"sync"

	"tp-wikimedia/watchdog/election"
	"tp-wikimedia/watchdog/executor"
	"tp-wikimedia/watchdog/internal/chanutil"
	"tp-wikimedia/watchdog/monitor"
)

const eventAttr = "event"

const leadershipChannelCapacity = 64

// leadershipTerm bundles everything owned by one self-leadership period. A
// new term per assumption keeps old-term events from reaching a new one:
// fresh channels, monitor and executor.
type leadershipTerm struct {
	ctx    context.Context
	cancel context.CancelFunc
	events chan executor.ExecutorEvent
	wg     sync.WaitGroup
}

// LeaderSupervisor reacts to leader changes by starting or tearing down
// terms (monitor plus executor), forwards watchdog-level events into the
// current term and reports fatal term errors. Followers run no term and
// never restart anything. The mutex only guards the term pointer.
type LeaderSupervisor struct {
	id          int
	monitorCfg  monitor.MonitorConfig
	executorCfg executor.ExecutorConfig
	logger      *slog.Logger
	containers  executor.ContainerController

	fatalErrs chan error

	mu   sync.Mutex
	term *leadershipTerm
}

func NewLeaderSupervisor(id int, monitorCfg monitor.MonitorConfig, executorCfg executor.ExecutorConfig,
	containers executor.ContainerController, logger *slog.Logger) *LeaderSupervisor {
	return &LeaderSupervisor{
		id:          id,
		monitorCfg:  monitorCfg,
		executorCfg: executorCfg,
		logger:      logger,
		containers:  containers,
		fatalErrs:   make(chan error, 1),
	}
}

// FatalErrs receives the first fatal monitor/executor error of the current
// term; the watchdog event loop selects on it.
func (s *LeaderSupervisor) FatalErrs() <-chan error {
	return s.fatalErrs
}

// HandleChange transitions the leadership term: self leadership starts a
// fresh term after joining any previous one, so two terms never overlap;
// any other leader tears the local term down.
func (s *LeaderSupervisor) HandleChange(ctx context.Context, change election.LeaderChange, tracker *Tracker) {
	if change.NewLeader == s.id {
		s.startTerm(ctx, tracker)
	} else {
		s.StopTerm()
	}

	attrs := []any{
		eventAttr, "WD_LEADER_CHANGED",
		"old_leader", change.OldLeader,
		"new_leader", change.NewLeader,
	}
	if change.NewLeader == s.id {
		attrs = append(attrs, "peers", tracker.Snapshot())
	}
	s.logger.Info("leader changed", attrs...)
}

// Forward delivers one watchdog-level event to the current term. Followers
// have no term and drop the event; a term being torn down never blocks the
// caller.
func (s *LeaderSupervisor) Forward(ev executor.ExecutorEvent) {
	s.mu.Lock()
	term := s.term
	s.mu.Unlock()
	if term == nil {
		return
	}
	chanutil.SendOrDone(term.ctx, term.events, ev)
}

// startTerm creates the term for a new self-leadership period and launches
// its monitor and executor. Peers already known down are enqueued right
// away: the monitor only reports transitions, so assumption is the only
// place that can restart them.
func (s *LeaderSupervisor) startTerm(ctx context.Context, tracker *Tracker) {
	s.StopTerm()

	termCtx, cancel := context.WithCancel(ctx)
	term := &leadershipTerm{
		ctx:    termCtx,
		cancel: cancel,
		events: make(chan executor.ExecutorEvent, leadershipChannelCapacity),
	}
	term.wg.Add(2)
	s.mu.Lock()
	s.term = term
	s.mu.Unlock()

	s.logger.Info("leadership assumed", eventAttr, "WD_LEADERSHIP_ASSUMED",
		"peers", tracker.Snapshot())

	nodeMonitor := monitor.NewNodeMonitor(s.monitorCfg, term.events, s.logger)
	actionExecutor := executor.NewActionExecutor(s.executorCfg, s.containers, term.events, s.logger)
	run := func(fn func(context.Context) error) {
		defer term.wg.Done()
		// Errors from the term's own cancellation (leadership lost or
		// shutdown) are expected; only a failure while the context is
		// still alive is fatal to the watchdog.
		if err := fn(termCtx); err != nil && termCtx.Err() == nil {
			select {
			case s.fatalErrs <- err:
			default:
			}
		}
	}
	go run(nodeMonitor.Run)
	go run(actionExecutor.Run)

	for _, snap := range tracker.DownPeerSnapshots() {
		s.logger.Info("restarting peer known down on assumption",
			eventAttr, "WD_PEER_RESTART_ENQUEUED", "peer_id", snap.ID)
		chanutil.SendOrDone(term.ctx, term.events, executor.ExecutorEvent{
			Kind:       executor.RestartRequested,
			TargetID:   snap.Container,
			TargetKind: executor.TargetWatchdog,
			Reason:     "peer_down",
			Generation: snap.Generation,
		})
	}
}

// StopTerm cancels the current term and joins it, so no monitor or executor
// of the old term outlives the transition into a new one. No-op for
// followers.
func (s *LeaderSupervisor) StopTerm() {
	s.mu.Lock()
	term := s.term
	s.term = nil
	s.mu.Unlock()
	if term == nil {
		return
	}
	term.cancel()
	term.wg.Wait()
}
