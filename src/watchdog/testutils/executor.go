package testutils

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"

	"tp-wikimedia/watchdog/executor"
	"tp-wikimedia/watchdog/internal/testutil"
)

// CancelBlockingController blocks KillContainer until the context is done and
// then returns ctx.Err(), mimicking a Docker client aborting an in-flight kill
// when the executor's term ends. StartContainer calls are counted.
type CancelBlockingController struct {
	KillSeen chan struct{}
	killOnce sync.Once
	Starts   int32
}

func NewCancelBlockingController() *CancelBlockingController {
	return &CancelBlockingController{KillSeen: make(chan struct{})}
}

func (c *CancelBlockingController) KillContainer(ctx context.Context, _, _ string) error {
	c.killOnce.Do(func() { close(c.KillSeen) })
	<-ctx.Done()
	return ctx.Err()
}

func (c *CancelBlockingController) StartContainer(_ context.Context, _ string) error {
	atomic.AddInt32(&c.Starts, 1)
	return nil
}

func StartExecutor(t *testing.T, cfg executor.ExecutorConfig, ctrl executor.ContainerController) (chan executor.ExecutorEvent, context.CancelFunc, chan error) {
	t.Helper()
	events := make(chan executor.ExecutorEvent, 64)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	exec := executor.NewActionExecutor(cfg, ctrl, events, logger)
	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- exec.Run(ctx) }()
	t.Cleanup(cancel)
	return events, cancel, errCh
}

func Restart(gen uint64) *executor.ExecutorEvent {
	return &executor.ExecutorEvent{Kind: executor.RestartRequested, TargetID: "parser_1", TargetKind: executor.TargetNode, Generation: gen}
}

func Recovery(gen uint64) *executor.ExecutorEvent {
	return &executor.ExecutorEvent{Kind: executor.RecoveryObserved, TargetID: "parser_1", TargetKind: executor.TargetNode, Generation: gen}
}

func TimerEvent(kind executor.ExecutorEventKind, cycleID uint64) *executor.ExecutorEvent {
	return &executor.ExecutorEvent{Kind: kind, TargetID: "parser_1", TargetKind: executor.TargetNode, CycleID: cycleID}
}

// AssertRestartPairs checks that calls form kill+start pairs for parser_1,
// killed with SIGKILL.
func AssertRestartPairs(t *testing.T, calls []testutil.ContainerCall) {
	t.Helper()
	if len(calls)%2 != 0 {
		t.Fatalf("odd call count %d: %v", len(calls), calls)
	}
	for i := 0; i < len(calls); i += 2 {
		kill, start := calls[i], calls[i+1]
		if kill.Kind != "kill" || kill.ID != "parser_1" || kill.Signal != "SIGKILL" {
			t.Fatalf("calls[%d] = %+v, want kill parser_1 with SIGKILL", i, kill)
		}
		if start.Kind != "start" || start.ID != "parser_1" {
			t.Fatalf("calls[%d] = %+v, want start parser_1", i+1, start)
		}
	}
}
