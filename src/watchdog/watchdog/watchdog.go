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

// Watchdog orchestrates the heartbeat supervisor and the bully election over
// sockets opened by Run (or supplied pre-bound by tests through run). A
// single event loop forwards peer events into the election and tracks the
// coordinator, so all cross-component wiring lives in one place.
type Watchdog struct {
	cfg        Config
	generation uint64
	logger     *slog.Logger

	leader       atomic.Int64
	readyCreated bool
}

func New(cfg Config, generation uint64, logger *slog.Logger) *Watchdog {
	if logger == nil {
		logger = slog.Default()
	}
	return &Watchdog{
		cfg:        cfg,
		generation: generation,
		logger:     logger.With("wd_id", cfg.ID),
	}
}

// Leader returns the last coordinator announced to this node, or 0 when the
// cluster has none yet.
func (w *Watchdog) Leader() int {
	return int(w.leader.Load())
}

// Run clears a stale readiness file, opens the control and heartbeat sockets
// and delegates to run, so a restart never inherits the readiness of a
// previous process.
func (w *Watchdog) Run(ctx context.Context) error {
	if err := os.Remove(ready.Path); err != nil && !errors.Is(err, os.ErrNotExist) {
		w.logger.Warn("while clearing stale ready file", "err", err)
	}

	control, err := net.Listen("tcp4", fmt.Sprintf(":%d", w.cfg.ControlPort))
	if err != nil {
		return fmt.Errorf("listen control port %d: %w", w.cfg.ControlPort, err)
	}
	defer control.Close()

	heartbeat, err := net.ListenUDP("udp4", &net.UDPAddr{Port: w.cfg.HeartbeatPort})
	if err != nil {
		return fmt.Errorf("listen heartbeat port %d: %w", w.cfg.HeartbeatPort, err)
	}
	defer heartbeat.Close()

	return w.run(ctx, control, heartbeat)
}

// run starts both components on the given pre-bound sockets and consumes
// their events until one fails or ctx is cancelled. It returns nil on a
// clean shutdown and the component error on a fatal failure.
func (w *Watchdog) run(ctx context.Context, control net.Listener, heartbeatConn *net.UDPConn) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	peers := selflessPeers(w.cfg.ID, w.cfg.Peers)
	hb := NewHeartbeat(heartbeatConn, w.cfg.ID, w.generation, peers,
		w.cfg.HeartbeatInterval, w.cfg.HeartbeatTimeout, w.cfg.MissedPings, w.logger)
	el := NewElection(w.cfg.ID, control, peers,
		w.cfg.ElectionTimeout, w.cfg.RejoinObserverPeriod, w.logger)

	errs := make(chan error, 2)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		errs <- hb.Run(ctx)
	}()
	go func() {
		defer wg.Done()
		errs <- el.Run(ctx)
	}()

	w.logger.Info("watchdog started", eventAttr, "WD_STARTED",
		"id", w.cfg.ID, "peers", w.cfg.Peers, "generation", w.generation)

	ready.Mark()
	w.readyCreated = true

	peerStates := initialPeerStates(peers)
	runErr, fatal := w.consumeEvents(ctx, cancel, hb.Events(), el.LeaderChanges(), el, peerStates, errs, 2)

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

// consumeEvents is the single event loop: heartbeat peer events feed the
// election and the leader-change stream feeds the local leader snapshot.
// Each component sends exactly one error when it returns; the loop drains
// them all (componentCount) before exiting, so a component failure is never
// lost behind closed event channels. It returns the first component error
// and whether it was fatal: a component ending while the parent context is
// still alive failed on its own, while one ending after parent cancellation
// is a graceful shutdown.
func (w *Watchdog) consumeEvents(ctx context.Context, cancel context.CancelFunc,
	events <-chan PeerEvent, changes <-chan LeaderChange,
	el *Election, peerStates map[int]string, errs <-chan error, componentCount int) (error, bool) {
	var runErr error
	fatal := false
	pending := componentCount
	for events != nil || changes != nil || pending > 0 {
		select {
		case ev, ok := <-events:
			if !ok {
				events = nil
				continue
			}
			w.handlePeerEvent(ev, el, peerStates)
		case change, ok := <-changes:
			if !ok {
				changes = nil
				continue
			}
			w.handleLeaderChange(change, peerStates)
		case err := <-errs:
			pending--
			if runErr == nil {
				runErr = err
				fatal = err != nil && ctx.Err() == nil
			}
			cancel()
		}
	}
	return runErr, fatal
}

// handlePeerEvent forwards liveness transitions into the election so it can
// fence coordinators from down peers and re-announce to rejoined ones, and
// keeps the snapshot used when this node becomes leader.
func (w *Watchdog) handlePeerEvent(ev PeerEvent, el *Election, peerStates map[int]string) {
	switch ev.Kind {
	case PeerSuspected:
		peerStates[ev.PeerID] = "suspected"
	case PeerDown:
		peerStates[ev.PeerID] = "down"
		el.NotifyCoordinatorDown(ev.PeerID)
	case PeerUp:
		peerStates[ev.PeerID] = "up"
		el.NotifyPeerUp(ev.PeerID)
	}
}

func (w *Watchdog) handleLeaderChange(change LeaderChange, peerStates map[int]string) {
	w.leader.Store(int64(change.NewLeader))

	attrs := []any{
		eventAttr, "WD_LEADER_CHANGED",
		"old_leader", change.OldLeader,
		"new_leader", change.NewLeader,
	}
	if change.NewLeader == w.cfg.ID {
		attrs = append(attrs, "peers", peerSnapshot(peerStates))
	}
	w.logger.Info("leader changed", attrs...)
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

func initialPeerStates(peers map[int]string) map[int]string {
	states := make(map[int]string, len(peers))
	for peerID := range peers {
		states[peerID] = "up"
	}
	return states
}

func peerSnapshot(states map[int]string) string {
	ids := make([]int, 0, len(states))
	for id := range states {
		ids = append(ids, id)
	}
	sort.Ints(ids)
	parts := make([]string, 0, len(ids))
	for _, id := range ids {
		parts = append(parts, strconv.Itoa(id)+"="+states[id])
	}
	return strings.Join(parts, " ")
}
