package executor

import (
	"context"
	"io"
	"log/slog"
	"testing"

	"tp-wikimedia/watchdog/internal/testutil"
)

func startExecutor(t *testing.T, cfg ExecutorConfig, ctrl ContainerController) (chan ExecutorEvent, context.CancelFunc, chan error) {
	t.Helper()
	events := make(chan ExecutorEvent, 64)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	exec := NewActionExecutor(cfg, ctrl, events, logger)
	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- exec.Run(ctx) }()
	t.Cleanup(cancel)
	return events, cancel, errCh
}

func restart(gen uint64) *ExecutorEvent {
	return &ExecutorEvent{Kind: RestartRequested, TargetID: "parser_1", TargetKind: TargetNode, Generation: gen}
}

func recovery(gen uint64) *ExecutorEvent {
	return &ExecutorEvent{Kind: RecoveryObserved, TargetID: "parser_1", TargetKind: TargetNode, Generation: gen}
}

func timerEvent(kind ExecutorEventKind, cycleID uint64) *ExecutorEvent {
	return &ExecutorEvent{Kind: kind, TargetID: "parser_1", TargetKind: TargetNode, CycleID: cycleID}
}

// assertRestartPairs checks that calls form kill+start pairs for parser_1,
// killed with SIGKILL.
func assertRestartPairs(t *testing.T, calls []testutil.ContainerCall) {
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
