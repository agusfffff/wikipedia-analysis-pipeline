package executor

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"tp-wikimedia/watchdog/internal/testutil"
)

// cancelBlockingController blocks KillContainer until the context is done and
// then returns ctx.Err(), mimicking a Docker client aborting an in-flight kill
// when the executor's term ends. StartContainer calls are counted.
type cancelBlockingController struct {
	killSeen chan struct{}
	killOnce sync.Once
	starts   int32
}

func newCancelBlockingController() *cancelBlockingController {
	return &cancelBlockingController{killSeen: make(chan struct{})}
}

func (c *cancelBlockingController) KillContainer(ctx context.Context, _, _ string) error {
	c.killOnce.Do(func() { close(c.killSeen) })
	<-ctx.Done()
	return ctx.Err()
}

func (c *cancelBlockingController) StartContainer(_ context.Context, _ string) error {
	atomic.AddInt32(&c.starts, 1)
	return nil
}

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

// restartGen1 sends the initial restart request and waits for the kill+start
// pair, returning all recorded calls.
func restartGen1(t *testing.T, events chan ExecutorEvent, ctrl *testutil.FakeContainerController) []testutil.ContainerCall {
	t.Helper()
	events <- ExecutorEvent{Kind: RestartRequested, TargetID: "parser_1", TargetKind: TargetNode, Generation: 1}
	return testutil.WaitForCalls(t, ctrl, 2, 2*time.Second)
}

// expectKillStart asserts that calls[from:] begins with a kill+start pair.
func expectKillStart(t *testing.T, calls []testutil.ContainerCall, from int) {
	t.Helper()
	if len(calls) < from+2 || calls[from].Kind != "kill" || calls[from+1].Kind != "start" {
		t.Fatalf("expected kill+start at calls[%d:], got %v", from, calls[from:])
	}
}

func TestExecutorRestartsAndConfirmsNewGeneration(t *testing.T) {
	cfg := ExecutorConfig{StartGrace: time.Hour, MaxRestartAttempts: 3}
	ctrl := &testutil.FakeContainerController{}
	events, _, _ := startExecutor(t, cfg, ctrl)

	events <- ExecutorEvent{Kind: RestartRequested, TargetID: "parser_1", TargetKind: TargetNode, Generation: 1}
	calls := testutil.WaitForCalls(t, ctrl, 2, 2*time.Second)
	if calls[0].Kind != "kill" || calls[0].ID != "parser_1" || calls[0].Signal != "SIGKILL" {
		t.Fatalf("expected kill parser_1 with SIGKILL, got %+v", calls[0])
	}
	if calls[1].Kind != "start" || calls[1].ID != "parser_1" {
		t.Fatalf("expected start parser_1, got %+v", calls[1])
	}

	events <- ExecutorEvent{Kind: RestartRequested, TargetID: "parser_1", TargetKind: TargetNode, Generation: 1}
	testutil.AssertNoExtraCalls(t, ctrl, 2, 100*time.Millisecond)

	events <- ExecutorEvent{Kind: RecoveryObserved, TargetID: "parser_1", Generation: 2}
	events <- ExecutorEvent{Kind: RestartRequested, TargetID: "parser_1", TargetKind: TargetNode, Generation: 3}
	calls = testutil.WaitForCalls(t, ctrl, 4, 2*time.Second)
	expectKillStart(t, calls, 2)
}

func TestExecutorCoalescedRequestAdvancesGeneration(t *testing.T) {
	cfg := ExecutorConfig{StartGrace: time.Hour, MaxRestartAttempts: 3}
	ctrl := &testutil.FakeContainerController{}
	events, _, _ := startExecutor(t, cfg, ctrl)

	restartGen1(t, events, ctrl)

	events <- ExecutorEvent{Kind: RestartRequested, TargetID: "parser_1", TargetKind: TargetNode, Generation: 5}
	events <- ExecutorEvent{Kind: RecoveryObserved, TargetID: "parser_1", TargetKind: TargetNode, Generation: 2}
	events <- ExecutorEvent{Kind: RestartRequested, TargetID: "parser_1", TargetKind: TargetNode, Generation: 6}
	testutil.AssertNoExtraCalls(t, ctrl, 2, 100*time.Millisecond)

	events <- ExecutorEvent{Kind: RecoveryObserved, TargetID: "parser_1", TargetKind: TargetNode, Generation: 7}
	events <- ExecutorEvent{Kind: RestartRequested, TargetID: "parser_1", TargetKind: TargetNode, Generation: 8}
	calls := testutil.WaitForCalls(t, ctrl, 4, 2*time.Second)
	expectKillStart(t, calls, 2)
}

func TestExecutorCoalescesRequestsDuringBackoff(t *testing.T) {
	cfg := ExecutorConfig{
		StartGrace:         20 * time.Millisecond,
		FailBackoff:        time.Hour,
		MaxRestartAttempts: 1,
	}
	ctrl := &testutil.FakeContainerController{}
	events, _, _ := startExecutor(t, cfg, ctrl)

	restartGen1(t, events, ctrl)

	events <- ExecutorEvent{Kind: RestartRequested, TargetID: "parser_1", TargetKind: TargetNode, Generation: 2}
	testutil.AssertNoExtraCalls(t, ctrl, 2, 150*time.Millisecond)

	events <- ExecutorEvent{Kind: BackoffExpired, TargetID: "parser_1", TargetKind: TargetNode, CycleID: 99}
	events <- ExecutorEvent{Kind: RestartRequested, TargetID: "parser_1", TargetKind: TargetNode, Generation: 3}
	testutil.AssertNoExtraCalls(t, ctrl, 2, 100*time.Millisecond)

	events <- ExecutorEvent{Kind: BackoffExpired, TargetID: "parser_1", TargetKind: TargetNode, CycleID: 2}
	events <- ExecutorEvent{Kind: RestartRequested, TargetID: "parser_1", TargetKind: TargetNode, Generation: 4}
	calls := testutil.WaitForCalls(t, ctrl, 4, 2*time.Second)
	expectKillStart(t, calls, 2)
}

func TestExecutorSkipsStaleRequestAfterRecovery(t *testing.T) {
	cfg := ExecutorConfig{StartGrace: time.Hour, MaxRestartAttempts: 3}
	ctrl := &testutil.FakeContainerController{}
	events, _, _ := startExecutor(t, cfg, ctrl)

	events <- ExecutorEvent{Kind: RecoveryObserved, TargetID: "parser_1", TargetKind: TargetNode, Generation: 5}
	events <- ExecutorEvent{Kind: RestartRequested, TargetID: "parser_1", TargetKind: TargetNode, Generation: 4}
	testutil.AssertNoExtraCalls(t, ctrl, 0, 100*time.Millisecond)
}

func TestExecutorCoalescesDuringCooldown(t *testing.T) {
	cfg := ExecutorConfig{StartGrace: time.Hour, RestartCooldown: 60 * time.Millisecond, MaxRestartAttempts: 3}
	ctrl := &testutil.FakeContainerController{}
	events, _, _ := startExecutor(t, cfg, ctrl)

	restartGen1(t, events, ctrl)

	events <- ExecutorEvent{Kind: RecoveryObserved, TargetID: "parser_1", Generation: 2}
	events <- ExecutorEvent{Kind: RestartRequested, TargetID: "parser_1", TargetKind: TargetNode, Generation: 3}
	testutil.AssertNoExtraCalls(t, ctrl, 2, 30*time.Millisecond)

	time.Sleep(100 * time.Millisecond)
	events <- ExecutorEvent{Kind: RestartRequested, TargetID: "parser_1", TargetKind: TargetNode, Generation: 4}
	calls := testutil.WaitForCalls(t, ctrl, 4, 2*time.Second)
	expectKillStart(t, calls, 2)
}

func TestExecutorRecoveryCancelsPendingCooldownRetry(t *testing.T) {
	cfg := ExecutorConfig{StartGrace: time.Hour, RestartCooldown: 200 * time.Millisecond, MaxRestartAttempts: 3}
	ctrl := &testutil.FakeContainerController{}
	events, _, _ := startExecutor(t, cfg, ctrl)

	restartGen1(t, events, ctrl)

	events <- ExecutorEvent{Kind: RecoveryObserved, TargetID: "parser_1", Generation: 2}
	events <- ExecutorEvent{Kind: RestartRequested, TargetID: "parser_1", TargetKind: TargetNode, Generation: 3}

	events <- ExecutorEvent{Kind: RecoveryObserved, TargetID: "parser_1", Generation: 4}
	testutil.AssertNoExtraCalls(t, ctrl, 2, 400*time.Millisecond)

	events <- ExecutorEvent{Kind: RestartRequested, TargetID: "parser_1", TargetKind: TargetNode, Generation: 5}
	calls := testutil.WaitForCalls(t, ctrl, 4, 2*time.Second)
	expectKillStart(t, calls, 2)
}

func TestExecutorSameGenerationRecoveryCancelsCooldownRetry(t *testing.T) {
	cfg := ExecutorConfig{StartGrace: time.Hour, RestartCooldown: 200 * time.Millisecond, MaxRestartAttempts: 3}
	ctrl := &testutil.FakeContainerController{}
	events, _, _ := startExecutor(t, cfg, ctrl)

	restartGen1(t, events, ctrl)

	events <- ExecutorEvent{Kind: RecoveryObserved, TargetID: "parser_1", TargetKind: TargetNode, Generation: 2}
	events <- ExecutorEvent{Kind: RestartRequested, TargetID: "parser_1", TargetKind: TargetNode, Generation: 3}

	events <- ExecutorEvent{Kind: RecoveryObserved, TargetID: "parser_1", TargetKind: TargetNode, Generation: 3}
	testutil.AssertNoExtraCalls(t, ctrl, 2, 400*time.Millisecond)
}

func TestExecutorGraceExpiryRetryUntilBackoff(t *testing.T) {
	cfg := ExecutorConfig{
		StartGrace:         20 * time.Millisecond,
		FailBackoff:        180 * time.Millisecond,
		MaxRestartAttempts: 2,
	}
	ctrl := &testutil.FakeContainerController{}
	events, _, _ := startExecutor(t, cfg, ctrl)

	restartGen1(t, events, ctrl)

	testutil.WaitForCalls(t, ctrl, 4, 2*time.Second)

	testutil.AssertNoExtraCalls(t, ctrl, 4, 100*time.Millisecond)

	testutil.WaitForCalls(t, ctrl, 6, 2*time.Second)
}

func TestExecutorStaleCycleIDNoop(t *testing.T) {
	cfg := ExecutorConfig{StartGrace: time.Hour, MaxRestartAttempts: 3}
	ctrl := &testutil.FakeContainerController{}
	events, _, _ := startExecutor(t, cfg, ctrl)

	restartGen1(t, events, ctrl)

	events <- ExecutorEvent{Kind: GraceExpired, TargetID: "parser_1", TargetKind: TargetNode, CycleID: 42}
	testutil.AssertNoExtraCalls(t, ctrl, 2, 100*time.Millisecond)

	events <- ExecutorEvent{Kind: GraceExpired, TargetID: "parser_1", TargetKind: TargetNode, CycleID: 1}
	testutil.WaitForCalls(t, ctrl, 4, 2*time.Second)
}

func TestExecutorIdempotentControllerResponses(t *testing.T) {
	cfg := ExecutorConfig{StartGrace: time.Hour, MaxRestartAttempts: 3}
	ctrl := &testutil.FakeContainerController{
		KillErr:  errors.New("container already stopped"),
		StartErr: errors.New("container already running"),
	}
	events, _, _ := startExecutor(t, cfg, ctrl)

	events <- ExecutorEvent{Kind: RestartRequested, TargetID: "parser_1", TargetKind: TargetNode, Generation: 1}
	calls := testutil.WaitForCalls(t, ctrl, 2, 2*time.Second)
	if calls[0].Kind != "kill" || calls[0].Signal != "SIGKILL" {
		t.Fatalf("expected kill with SIGKILL, got %+v", calls[0])
	}
	if calls[1].Kind != "start" {
		t.Fatalf("start must still be attempted after an idempotent kill response, got %+v", calls[1])
	}
}

func TestExecutorStartCompletesAfterCancellation(t *testing.T) {
	cfg := ExecutorConfig{StartGrace: time.Hour, MaxRestartAttempts: 3}
	ctrl := &testutil.FakeContainerController{}
	events, cancel, errCh := startExecutor(t, cfg, ctrl)
	ctrl.OnStart = cancel

	events <- ExecutorEvent{Kind: RestartRequested, TargetID: "parser_1", TargetKind: TargetNode, Generation: 1}
	calls := testutil.WaitForCalls(t, ctrl, 2, 2*time.Second)
	if calls[1].Kind != "start" {
		t.Fatalf("expected start after kill, got %+v", calls[1])
	}
	if calls[1].CtxErr != nil {
		t.Fatalf("start must run with a non-canceled completion context, got ctxErr=%v", calls[1].CtxErr)
	}

	select {
	case err := <-errCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled from Run, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return after cancellation")
	}
}

func TestExecutorAbortsStartWhenKillAbortedByContext(t *testing.T) {
	cfg := ExecutorConfig{StartGrace: time.Hour, MaxRestartAttempts: 3}
	ctrl := newCancelBlockingController()
	events, cancel, errCh := startExecutor(t, cfg, ctrl)

	events <- ExecutorEvent{Kind: RestartRequested, TargetID: "parser_1", TargetKind: TargetNode, Generation: 1}

	select {
	case <-ctrl.killSeen:
	case <-time.After(2 * time.Second):
		t.Fatal("kill was never invoked")
	}
	cancel()

	select {
	case err := <-errCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled from Run, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return after cancellation")
	}

	if n := atomic.LoadInt32(&ctrl.starts); n != 0 {
		t.Fatalf("StartContainer must not run after a context-cancelled kill, got %d starts", n)
	}
}

func TestExecutorNoNewRestartAfterCancellation(t *testing.T) {
	cfg := ExecutorConfig{StartGrace: 20 * time.Millisecond, MaxRestartAttempts: 5}
	ctrl := &testutil.FakeContainerController{}
	events, cancel, errCh := startExecutor(t, cfg, ctrl)
	ctrl.OnKill = cancel

	events <- ExecutorEvent{Kind: RestartRequested, TargetID: "parser_1", TargetKind: TargetNode, Generation: 1}
	testutil.WaitForCalls(t, ctrl, 2, 2*time.Second)

	testutil.AssertNoExtraCalls(t, ctrl, 2, 200*time.Millisecond)

	select {
	case err := <-errCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled from Run, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return after cancellation")
	}
}
