// Package watchdog orchestrates the peer mesh, the bully election and the
// leadership lifecycle of one watchdog node.
package watchdog

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"sync"
	"sync/atomic"

	"tp-wikimedia/common/ready"
	"tp-wikimedia/watchdog/election"
	"tp-wikimedia/watchdog/executor"
	"tp-wikimedia/watchdog/leadership"
	"tp-wikimedia/watchdog/mesh"
)

const eventAttr = "event"

// Watchdog orchestrates the persistent TCP peer mesh and the bully election
// over the control socket opened by Run (or supplied pre-bound by tests
// through run). A single event loop forwards mesh connectivity events into
// the election while a dedicated goroutine drains leader changes, so all
// cross-component wiring lives in one place. Leadership terms (monitor plus
// executor per self-leadership period) are delegated to the LeaderSupervisor.
type Watchdog struct {
	cfg        Config
	generation uint64
	logger     *slog.Logger
	containers executor.ContainerController

	leadership *leadership.LeaderSupervisor
	// election is stored on run so Leader can answer from the election, the
	// single source of truth for the current coordinator.
	election atomic.Pointer[election.Election]
}

func New(cfg Config, generation uint64, logger *slog.Logger, containers executor.ContainerController) *Watchdog {
	if logger == nil {
		logger = slog.Default()
	}
	logger = logger.With("wd_id", cfg.ID)
	return &Watchdog{
		cfg:        cfg,
		generation: generation,
		logger:     logger,
		containers: containers,
		leadership: leadership.NewLeaderSupervisor(cfg.ID, cfg.Monitor, cfg.Executor, containers, logger),
	}
}

// Leader returns the current coordinator ID, or 0 when the cluster has none
// yet or the watchdog is not running.
func (w *Watchdog) Leader() int {
	if el := w.election.Load(); el != nil {
		return el.Leader()
	}
	return 0
}

// Run clears a stale readiness file, opens the control socket, marks the
// node ready and delegates to run, removing the readiness file on exit.
func (w *Watchdog) Run(ctx context.Context) error {
	if err := os.Remove(ready.Path); err != nil && !errors.Is(err, os.ErrNotExist) {
		w.logger.Warn("while clearing stale ready file", "err", err)
	}

	control, err := net.Listen("tcp4", fmt.Sprintf(":%d", w.cfg.ControlPort))
	if err != nil {
		return fmt.Errorf("listen control port %d: %w", w.cfg.ControlPort, err)
	}
	defer control.Close()

	ready.Mark()
	defer func() {
		if err := os.Remove(ready.Path); err != nil && !errors.Is(err, os.ErrNotExist) {
			w.logger.Warn("while removing ready file", "err", err)
		}
	}()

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
	tracker := leadership.NewTracker(peers)
	peerMesh := mesh.NewPeerMesh(cfg.ID, w.generation, peers, control, cfg.Mesh, w.logger)
	el := election.NewElection(cfg.ID, peers, peerMesh, cfg.Election, w.logger)
	w.election.Store(el)

	errs := make(chan error, 2)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		errs <- peerMesh.Run(ctx)
	}()
	go func() {
		defer wg.Done()
		errs <- el.Run(ctx, peerMesh.Controls())
	}()
	go func() {
		wg.Wait()
		close(errs)
	}()

	w.logger.Info("watchdog started", eventAttr, "WD_STARTED",
		"id", w.cfg.ID, "peers", w.cfg.Peers, "generation", w.generation)

	loop := eventLoop{
		events:  peerMesh.Events(),
		changes: el.LeaderChanges(),
		notify:  el.NotifyPeerEvent,
		errs:    errs,
	}
	runErr, fatal := w.consumeEvents(ctx, cancel, loop, tracker)

	// Join the leadership term (if any) so a stopped watchdog never keeps
	// pinging or restarting behind the caller's back.
	w.leadership.StopTerm()

	wg.Wait()

	if fatal {
		return fmt.Errorf("watchdog component failed: %w", runErr)
	}
	return nil
}

// eventLoop bundles the streams the watchdog event loop drains, so the
// wiring built by run arrives as one value.
type eventLoop struct {
	// events carries mesh connectivity transitions; changes carries election
	// leader transitions.
	events  <-chan mesh.ConnectivityEvent
	changes <-chan election.LeaderChange
	// notify feeds a connectivity event back into the election.
	notify func(context.Context, mesh.ConnectivityEvent) bool
	// errs receives one error per component and is closed once all returned.
	errs <-chan error
}

// consumeEvents forwards mesh connectivity events into the election and
// drains component errors until every stream dries up or ctx is cancelled.
// Leader changes are drained by a dedicated goroutine joined to this loop:
// the election owner publishes changes with a blocking send and this loop
// forwards events with a blocking send, so coupling both in one select would
// be a circular wait whenever both queues fill up. It returns the first
// component error and whether it was fatal: a component ending while the
// parent context is still alive failed on its own, while one ending after
// parent cancellation is a graceful shutdown.
func (w *Watchdog) consumeEvents(ctx context.Context, cancel context.CancelFunc, loop eventLoop, tracker *leadership.Tracker) (error, bool) {
	changesDone := make(chan struct{})
	go func() {
		defer close(changesDone)
		for change := range loop.changes {
			w.leadership.HandleChange(ctx, change, tracker)
		}
	}()
	defer func() { <-changesDone }()

	var runErr error
	fatal := false
	for loop.events != nil || loop.errs != nil {
		select {
		case ev, ok := <-loop.events:
			if !ok {
				loop.events = nil
				continue
			}
			w.handlePeerEvent(ctx, ev, loop.notify, tracker)
		case err, ok := <-loop.errs:
			if !ok {
				loop.errs = nil
				continue
			}
			if runErr == nil {
				runErr = err
				fatal = err != nil && ctx.Err() == nil
			}
			cancel()
		case err := <-w.leadership.FatalErrs():
			if runErr == nil {
				runErr = err
				fatal = true
			}
			cancel()
		}
	}
	return runErr, fatal
}

// handlePeerEvent forwards every connectivity transition into the election
// so it can fence coordinators from down peers and re-announce to rejoined
// ones, and keeps the snapshot used when this node becomes leader. Only
// while leading (a term exists) it also forwards watchdog restart/recovery
// events into the current leadership term.
func (w *Watchdog) handlePeerEvent(ctx context.Context, ev mesh.ConnectivityEvent,
	notify func(context.Context, mesh.ConnectivityEvent) bool, tracker *leadership.Tracker) {
	var fwd executor.ExecutorEvent
	switch ev.Kind {
	case mesh.ConnectivityDown:
		tracker.Set(ev.PeerID, "down", ev.Generation)
		fwd = executor.ExecutorEvent{
			Kind:       executor.RestartRequested,
			TargetID:   tracker.ContainerName(ev.PeerID),
			TargetKind: executor.TargetWatchdog,
			Reason:     "peer_down",
			Generation: ev.Generation,
		}
	case mesh.ConnectivityUp:
		tracker.Set(ev.PeerID, "up", ev.Generation)
		fwd = executor.ExecutorEvent{
			Kind:       executor.RecoveryObserved,
			TargetID:   tracker.ContainerName(ev.PeerID),
			TargetKind: executor.TargetWatchdog,
			Generation: ev.Generation,
		}
	default:
		notify(ctx, ev)
		return
	}

	notify(ctx, ev)
	w.leadership.Forward(fwd)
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
