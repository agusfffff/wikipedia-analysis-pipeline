package executor

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"tp-wikimedia/watchdog/internal/chanutil"
)

// TargetKind identifies which kind of monitored target a restart applies to.
type TargetKind byte

const (
	TargetNode TargetKind = iota
	TargetWatchdog
)

// ExecutorEventKind enumerates the events the ActionExecutor understands.
type ExecutorEventKind byte

const (
	RestartRequested ExecutorEventKind = iota
	RecoveryObserved
	GraceExpired
	BackoffExpired
	CooldownExpired
)

// ExecutorEvent drives the ActionExecutor. External producers send
// RestartRequested and RecoveryObserved; the executor reingests GraceExpired,
// BackoffExpired and CooldownExpired through the same channel, stamped with
// the CycleID of the timer that produced them.
type ExecutorEvent struct {
	Kind       ExecutorEventKind
	TargetID   string
	TargetKind TargetKind
	Reason     string
	Generation uint64
	CycleID    uint64
}

// ExecutorConfig bounds the restart behavior of the ActionExecutor.
type ExecutorConfig struct {
	StartGrace         time.Duration
	RestartCooldown    time.Duration
	FailBackoff        time.Duration
	MaxRestartAttempts int
}

func (c ExecutorConfig) validate() error {
	if c.StartGrace <= 0 {
		return fmt.Errorf("executor: start grace must be positive")
	}
	if c.RestartCooldown < 0 {
		return fmt.Errorf("executor: restart cooldown must not be negative")
	}
	if c.FailBackoff < 0 {
		return fmt.Errorf("executor: fail backoff must not be negative")
	}
	if c.MaxRestartAttempts < 1 {
		return fmt.Errorf("executor: max restart attempts must be at least 1")
	}
	return nil
}

// ContainerController restarts containers. It is satisfied by
// common/docker.Client in production and by fakes in tests.
type ContainerController interface {
	KillContainer(context.Context, string, string) error
	StartContainer(context.Context, string) error
}

// restartSignal is the only signal the executor uses to restart a container.
const (
	eventAttr     = "event"
	restartSignal = "SIGKILL"
	startTimeout  = 10 * time.Second
)

type executorTargetState struct {
	kind          TargetKind
	reason        string
	generation    uint64
	attempts      int
	restarting    bool
	cycleID       uint64
	cooldownUntil time.Time
}

// ActionExecutor restarts monitored targets driven entirely by events on a
// single channel. Its Run goroutine owns every per-target state and is the
// only goroutine that talks to the container controller.
type ActionExecutor struct {
	cfg        ExecutorConfig
	containers ContainerController
	events     chan ExecutorEvent
	logger     *slog.Logger
}

func NewActionExecutor(cfg ExecutorConfig, containers ContainerController, events chan ExecutorEvent, logger *slog.Logger) *ActionExecutor {
	if logger == nil {
		logger = slog.Default()
	}
	return &ActionExecutor{cfg: cfg, containers: containers, events: events, logger: logger}
}

// executorState is the per-Run mutable state of the executor: every target
// and timer lives here, owned exclusively by the Run goroutine.
type executorState struct {
	ctx      context.Context
	executor *ActionExecutor
	states   map[string]*executorTargetState
	timers   map[string]*time.Timer
}

func (e *ActionExecutor) Run(ctx context.Context) error {
	if err := e.cfg.validate(); err != nil {
		return err
	}
	run := &executorState{
		ctx:      ctx,
		executor: e,
		states:   make(map[string]*executorTargetState),
		timers:   make(map[string]*time.Timer),
	}
	defer run.stopAllTimers()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case ev, ok := <-e.events:
			if !ok {
				return nil
			}
			run.handleEvent(ev)
		}
	}
}

func (r *executorState) stopTimer(targetID string) {
	if timer, ok := r.timers[targetID]; ok {
		timer.Stop()
		delete(r.timers, targetID)
	}
}

func (r *executorState) stopAllTimers() {
	for targetID := range r.timers {
		r.stopTimer(targetID)
	}
}

func (r *executorState) handleEvent(ev ExecutorEvent) {
	st, ok := r.states[ev.TargetID]
	if !ok {
		if ev.Kind == GraceExpired || ev.Kind == BackoffExpired || ev.Kind == CooldownExpired {
			return
		}
		st = &executorTargetState{kind: ev.TargetKind}
		r.states[ev.TargetID] = st
	}

	switch ev.Kind {
	case RestartRequested:
		r.handleRestartRequested(ev, st)
	case RecoveryObserved:
		r.handleRecoveryObserved(ev, st)
	case GraceExpired:
		r.handleGraceExpired(ev, st)
	case BackoffExpired:
		r.handleBackoffExpired(ev, st)
	case CooldownExpired:
		r.handleCooldownExpired(ev, st)
	}
}

func (r *executorState) handleRestartRequested(ev ExecutorEvent, st *executorTargetState) {
	if ev.Generation < st.generation {
		r.executor.logger.Debug("executor dropping stale restart request", "target", ev.TargetID, "generation", ev.Generation)
		return
	}
	st.generation = ev.Generation
	if ev.Reason != "" {
		st.reason = ev.Reason
	}

	switch {
	case st.restarting:
		r.executor.logger.Debug("executor coalescing restart request during grace", "target", ev.TargetID)
	case st.attempts >= r.executor.cfg.MaxRestartAttempts:
		r.executor.logger.Debug("executor coalescing restart request during backoff", "target", ev.TargetID)
	case time.Now().Before(st.cooldownUntil):
		r.executor.logger.Debug("executor coalescing restart request during cooldown", "target", ev.TargetID)
		r.schedule(ev.TargetID, st, time.Until(st.cooldownUntil), CooldownExpired)
	default:
		r.restart(ev.TargetID, st)
	}
}

func (r *executorState) handleRecoveryObserved(ev ExecutorEvent, st *executorTargetState) {
	// A strictly-lower generation is stale. An equal generation is accepted: it
	// can only come from the same live process (a killed process cannot pong),
	// so the pending state is a false positive and any retry timer must be
	// cancelled.
	if ev.Generation < st.generation {
		r.executor.logger.Debug("executor ignoring recovery from superseded generation", "target", ev.TargetID, "generation", ev.Generation)
		return
	}
	st.generation = ev.Generation
	st.attempts = 0
	st.restarting = false
	r.stopTimer(ev.TargetID)
	r.executor.logger.Info("executor recovery confirmed", eventAttr, "WD_RESTART_CONFIRMED", "target", ev.TargetID, "generation", ev.Generation)
}

func (r *executorState) schedule(targetID string, st *executorTargetState, d time.Duration, kind ExecutorEventKind) {
	r.stopTimer(targetID)
	st.cycleID++
	cycleID := st.cycleID
	targetKind := st.kind

	f := func() {
		ev := ExecutorEvent{Kind: kind, TargetID: targetID, TargetKind: targetKind, CycleID: cycleID}
		chanutil.SendOrDone(r.ctx, r.executor.events, ev)
	}

	r.timers[targetID] = time.AfterFunc(d, f)
}

func (r *executorState) restart(targetID string, st *executorTargetState) {
	if r.ctx.Err() != nil {
		return
	}
	st.attempts++
	st.restarting = true
	st.cooldownUntil = time.Now().Add(r.executor.cfg.RestartCooldown)
	r.executor.logger.Info("executor restarting target", eventAttr, "WD_RESTART_EXECUTED", "target", targetID, "reason", st.reason, "attempt", st.attempts, "signal", restartSignal)
	if err := r.executor.containers.KillContainer(r.ctx, targetID, restartSignal); err != nil {
		if r.ctx.Err() != nil {
			r.executor.logger.Debug("executor aborting restart, term ending", "target", targetID, "error", err)
			return
		}
		r.executor.logger.Warn("executor kill failed, attempting start anyway", "target", targetID, "error", err)
	}
	startCtx, cancel := context.WithTimeout(context.WithoutCancel(r.ctx), startTimeout)
	defer cancel()
	if err := r.executor.containers.StartContainer(startCtx, targetID); err != nil {
		r.executor.logger.Warn("executor start failed", "target", targetID, "error", err)
	}
	r.schedule(targetID, st, r.executor.cfg.StartGrace, GraceExpired)
}

func (r *executorState) handleGraceExpired(ev ExecutorEvent, st *executorTargetState) {
	if ev.CycleID != st.cycleID || !st.restarting {
		return
	}
	if st.attempts >= r.executor.cfg.MaxRestartAttempts {
		st.restarting = false
		r.schedule(ev.TargetID, st, r.executor.cfg.FailBackoff, BackoffExpired)
		r.executor.logger.Warn("executor restart attempts exhausted, backing off", eventAttr, "WD_TARGET_BACKOFF", "target", ev.TargetID, "attempts", st.attempts)
		return
	}
	r.restart(ev.TargetID, st)
}

func (r *executorState) handleBackoffExpired(ev ExecutorEvent, st *executorTargetState) {
	if ev.CycleID != st.cycleID {
		return
	}
	st.attempts = 0
	r.executor.logger.Info("executor restart eligibility recovered", eventAttr, "WD_TARGET_ELIGIBLE", "target", ev.TargetID)
	r.restart(ev.TargetID, st)
}

// handleCooldownExpired retries a restart request that was coalesced during
// the cooldown window. Recovery cancels the pending timer, so reaching this
// handler means the target is still down or stalled.
func (r *executorState) handleCooldownExpired(ev ExecutorEvent, st *executorTargetState) {
	if ev.CycleID != st.cycleID || st.restarting {
		return
	}
	if st.attempts >= r.executor.cfg.MaxRestartAttempts {
		r.schedule(ev.TargetID, st, r.executor.cfg.FailBackoff, BackoffExpired)
		r.executor.logger.Warn("executor restart attempts exhausted, backing off", eventAttr, "WD_TARGET_BACKOFF", "target", ev.TargetID, "attempts", st.attempts)
		return
	}
	r.restart(ev.TargetID, st)
}
