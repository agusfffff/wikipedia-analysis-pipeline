package watchdog

import (
	"context"
	"log/slog"
	"time"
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
)

// ExecutorEvent drives the ActionExecutor. External producers send
// RestartRequested and RecoveryObserved; the executor reingests GraceExpired
// and BackoffExpired through the same channel, stamped with the CycleID of
// the timer that produced them.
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

// ContainerController restarts containers. It is satisfied by
// common/docker.Client in production and by fakes in tests.
type ContainerController interface {
	KillContainer(context.Context, string, string) error
	StartContainer(context.Context, string) error
}

// restartSignal is the only signal the executor uses to restart a container.
const restartSignal = "SIGKILL"

type executorTargetState struct {
	kind          TargetKind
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

func (e *ActionExecutor) Run(ctx context.Context) error {
	states := make(map[string]*executorTargetState)
	timers := make(map[string]*time.Timer)

	stopTimer := func(targetID string) {
		if timer, ok := timers[targetID]; ok {
			timer.Stop()
			delete(timers, targetID)
		}
	}
	stopAllTimers := func() {
		for targetID, timer := range timers {
			timer.Stop()
			delete(timers, targetID)
		}
	}

	schedule := func(targetID string, st *executorTargetState, d time.Duration, kind ExecutorEventKind) {
		stopTimer(targetID)
		st.cycleID++
		cycleID := st.cycleID
		targetKind := st.kind
		timers[targetID] = time.AfterFunc(d, func() {
			ev := ExecutorEvent{Kind: kind, TargetID: targetID, TargetKind: targetKind, CycleID: cycleID}
			select {
			case e.events <- ev:
			case <-ctx.Done():
			}
		})
	}

	restart := func(targetID string, st *executorTargetState) {
		if ctx.Err() != nil {
			return
		}
		st.attempts++
		st.restarting = true
		st.cooldownUntil = time.Now().Add(e.cfg.RestartCooldown)
		e.logger.Info("executor restarting target", "target", targetID, "attempt", st.attempts, "signal", restartSignal)
		if err := e.containers.KillContainer(ctx, targetID, restartSignal); err != nil {
			e.logger.Warn("executor kill failed, attempting start anyway", "target", targetID, "error", err)
		}
		startCtx := context.WithoutCancel(ctx)
		if err := e.containers.StartContainer(startCtx, targetID); err != nil {
			e.logger.Warn("executor start failed", "target", targetID, "error", err)
		}
		schedule(targetID, st, e.cfg.StartGrace, GraceExpired)
	}

	handle := func(ev ExecutorEvent) {
		st, ok := states[ev.TargetID]
		if !ok {
			if ev.Kind == GraceExpired || ev.Kind == BackoffExpired {
				return
			}
			st = &executorTargetState{kind: ev.TargetKind}
			states[ev.TargetID] = st
		}
		switch ev.Kind {
		case RestartRequested:
			if ev.Generation < st.generation {
				e.logger.Debug("executor dropping stale restart request", "target", ev.TargetID, "generation", ev.Generation)
				return
			}
			st.generation = ev.Generation
			switch {
			case st.restarting:
				e.logger.Debug("executor coalescing restart request during grace", "target", ev.TargetID)
			case time.Now().Before(st.cooldownUntil):
				e.logger.Debug("executor coalescing restart request during cooldown", "target", ev.TargetID)
			case st.attempts >= e.cfg.MaxRestartAttempts:
				e.logger.Debug("executor coalescing restart request during backoff", "target", ev.TargetID)
			default:
				restart(ev.TargetID, st)
			}
		case RecoveryObserved:
			if ev.Generation <= st.generation {
				e.logger.Debug("executor ignoring stale recovery", "target", ev.TargetID, "generation", ev.Generation)
				return
			}
			st.generation = ev.Generation
			st.attempts = 0
			st.restarting = false
			stopTimer(ev.TargetID)
			e.logger.Info("executor recovery confirmed", "target", ev.TargetID, "generation", ev.Generation)
		case GraceExpired:
			if ev.CycleID != st.cycleID || !st.restarting {
				return
			}
			if st.attempts >= e.cfg.MaxRestartAttempts {
				st.restarting = false
				schedule(ev.TargetID, st, e.cfg.FailBackoff, BackoffExpired)
				e.logger.Warn("executor restart attempts exhausted, backing off", "target", ev.TargetID, "attempts", st.attempts)
				return
			}
			restart(ev.TargetID, st)
		case BackoffExpired:
			if ev.CycleID != st.cycleID {
				return
			}
			st.attempts = 0
			e.logger.Info("executor restart eligibility recovered", "target", ev.TargetID)
		}
	}

	for {
		select {
		case <-ctx.Done():
			stopAllTimers()
			return ctx.Err()
		case ev, ok := <-e.events:
			if !ok {
				stopAllTimers()
				return nil
			}
			handle(ev)
		}
	}
}
