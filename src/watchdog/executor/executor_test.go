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

	// Coalesced while the grace window for generation 1 is still open.
	events <- ExecutorEvent{Kind: RestartRequested, TargetID: "parser_1", TargetKind: TargetNode, Generation: 1}
	testutil.AssertNoExtraCalls(t, ctrl, 2, 100*time.Millisecond)

	// A newer generation confirms the restart: state is cleared and a fresh
	// request restarts immediately.
	events <- ExecutorEvent{Kind: RecoveryObserved, TargetID: "parser_1", Generation: 2}
	events <- ExecutorEvent{Kind: RestartRequested, TargetID: "parser_1", TargetKind: TargetNode, Generation: 3}
	calls = testutil.WaitForCalls(t, ctrl, 4, 2*time.Second)
	if calls[2].Kind != "kill" || calls[3].Kind != "start" {
		t.Fatalf("expected kill+start after recovery, got %v", calls[2:])
	}
}

func TestExecutorCoalescedRequestAdvancesGeneration(t *testing.T) {
	cfg := ExecutorConfig{StartGrace: time.Hour, MaxRestartAttempts: 3}
	ctrl := &testutil.FakeContainerController{}
	events, _, _ := startExecutor(t, cfg, ctrl)

	events <- ExecutorEvent{Kind: RestartRequested, TargetID: "parser_1", TargetKind: TargetNode, Generation: 1}
	testutil.WaitForCalls(t, ctrl, 2, 2*time.Second)

	// Coalesced during grace, but Gen5 still becomes the last known
	// generation: a later RecoveryObserved Gen2 is stale and must not
	// confirm or cancel the in-flight cycle.
	events <- ExecutorEvent{Kind: RestartRequested, TargetID: "parser_1", TargetKind: TargetNode, Generation: 5}
	events <- ExecutorEvent{Kind: RecoveryObserved, TargetID: "parser_1", TargetKind: TargetNode, Generation: 2}
	events <- ExecutorEvent{Kind: RestartRequested, TargetID: "parser_1", TargetKind: TargetNode, Generation: 6}
	testutil.AssertNoExtraCalls(t, ctrl, 2, 100*time.Millisecond)

	// A generation newer than the last known one confirms the restart.
	events <- ExecutorEvent{Kind: RecoveryObserved, TargetID: "parser_1", TargetKind: TargetNode, Generation: 7}
	events <- ExecutorEvent{Kind: RestartRequested, TargetID: "parser_1", TargetKind: TargetNode, Generation: 8}
	calls := testutil.WaitForCalls(t, ctrl, 4, 2*time.Second)
	if calls[2].Kind != "kill" || calls[3].Kind != "start" {
		t.Fatalf("expected kill+start after confirmed recovery, got %v", calls[2:])
	}
}

func TestExecutorCoalescesRequestsDuringBackoff(t *testing.T) {
	cfg := ExecutorConfig{
		StartGrace:         20 * time.Millisecond,
		FailBackoff:        time.Hour,
		MaxRestartAttempts: 1,
	}
	ctrl := &testutil.FakeContainerController{}
	events, _, _ := startExecutor(t, cfg, ctrl)

	events <- ExecutorEvent{Kind: RestartRequested, TargetID: "parser_1", TargetKind: TargetNode, Generation: 1}
	testutil.WaitForCalls(t, ctrl, 2, 2*time.Second)

	// The grace expiry exhausts the single attempt and schedules backoff.
	// Until BackoffExpired arrives, external requests are coalesced and no
	// Docker call happens even though the cooldown has long expired.
	events <- ExecutorEvent{Kind: RestartRequested, TargetID: "parser_1", TargetKind: TargetNode, Generation: 2}
	testutil.AssertNoExtraCalls(t, ctrl, 2, 150*time.Millisecond)

	// Even a stale BackoffExpired does not restore eligibility.
	events <- ExecutorEvent{Kind: BackoffExpired, TargetID: "parser_1", TargetKind: TargetNode, CycleID: 99}
	events <- ExecutorEvent{Kind: RestartRequested, TargetID: "parser_1", TargetKind: TargetNode, Generation: 3}
	testutil.AssertNoExtraCalls(t, ctrl, 2, 100*time.Millisecond)

	// The live BackoffExpired (cycle 2: grace cycle 1, backoff cycle 2)
	// recovers eligibility.
	events <- ExecutorEvent{Kind: BackoffExpired, TargetID: "parser_1", TargetKind: TargetNode, CycleID: 2}
	events <- ExecutorEvent{Kind: RestartRequested, TargetID: "parser_1", TargetKind: TargetNode, Generation: 4}
	calls := testutil.WaitForCalls(t, ctrl, 4, 2*time.Second)
	if calls[2].Kind != "kill" || calls[3].Kind != "start" {
		t.Fatalf("expected kill+start after backoff expiry, got %v", calls[2:])
	}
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

	events <- ExecutorEvent{Kind: RestartRequested, TargetID: "parser_1", TargetKind: TargetNode, Generation: 1}
	testutil.WaitForCalls(t, ctrl, 2, 2*time.Second)

	// Recovery confirms generation 2, but the restart cooldown from attempt 1
	// is still active, so a new request is coalesced.
	events <- ExecutorEvent{Kind: RecoveryObserved, TargetID: "parser_1", Generation: 2}
	events <- ExecutorEvent{Kind: RestartRequested, TargetID: "parser_1", TargetKind: TargetNode, Generation: 3}
	testutil.AssertNoExtraCalls(t, ctrl, 2, 30*time.Millisecond)

	// Once the cooldown elapses the executor retries the coalesced request by
	// itself; the manual request below then coalesces into the new grace
	// window without producing extra Docker calls.
	time.Sleep(100 * time.Millisecond)
	events <- ExecutorEvent{Kind: RestartRequested, TargetID: "parser_1", TargetKind: TargetNode, Generation: 4}
	calls := testutil.WaitForCalls(t, ctrl, 4, 2*time.Second)
	if calls[2].Kind != "kill" || calls[3].Kind != "start" {
		t.Fatalf("expected kill+start after cooldown, got %v", calls[2:])
	}
}

func TestExecutorRetriesCoalescedRequestAfterCooldown(t *testing.T) {
	cfg := ExecutorConfig{StartGrace: time.Hour, RestartCooldown: 60 * time.Millisecond, MaxRestartAttempts: 3}
	ctrl := &testutil.FakeContainerController{}
	events, _, _ := startExecutor(t, cfg, ctrl)

	events <- ExecutorEvent{Kind: RestartRequested, TargetID: "parser_1", TargetKind: TargetNode, Generation: 1}
	testutil.WaitForCalls(t, ctrl, 2, 2*time.Second)

	// Recovery confirms generation 2, but the restart cooldown from attempt 1
	// is still active, so a new down request is coalesced.
	events <- ExecutorEvent{Kind: RecoveryObserved, TargetID: "parser_1", Generation: 2}
	events <- ExecutorEvent{Kind: RestartRequested, TargetID: "parser_1", TargetKind: TargetNode, Generation: 3}
	testutil.AssertNoExtraCalls(t, ctrl, 2, 30*time.Millisecond)

	// The monitor never re-emits RestartRequested for a node already marked
	// down, so the executor must retry the coalesced request by itself once
	// the cooldown elapses.
	calls := testutil.WaitForCalls(t, ctrl, 4, 2*time.Second)
	if calls[2].Kind != "kill" || calls[3].Kind != "start" {
		t.Fatalf("expected kill+start after cooldown elapsed, got %v", calls[2:])
	}
}

func TestExecutorRecoveryCancelsPendingCooldownRetry(t *testing.T) {
	cfg := ExecutorConfig{StartGrace: time.Hour, RestartCooldown: 200 * time.Millisecond, MaxRestartAttempts: 3}
	ctrl := &testutil.FakeContainerController{}
	events, _, _ := startExecutor(t, cfg, ctrl)

	events <- ExecutorEvent{Kind: RestartRequested, TargetID: "parser_1", TargetKind: TargetNode, Generation: 1}
	testutil.WaitForCalls(t, ctrl, 2, 2*time.Second)

	// Down again during cooldown: the request is coalesced but a retry is
	// scheduled at cooldown expiry.
	events <- ExecutorEvent{Kind: RecoveryObserved, TargetID: "parser_1", Generation: 2}
	events <- ExecutorEvent{Kind: RestartRequested, TargetID: "parser_1", TargetKind: TargetNode, Generation: 3}

	// The node recovers before the retry fires: no spurious kill may happen.
	events <- ExecutorEvent{Kind: RecoveryObserved, TargetID: "parser_1", Generation: 4}
	testutil.AssertNoExtraCalls(t, ctrl, 2, 400*time.Millisecond)

	// A later request after the cooldown restarts immediately.
	events <- ExecutorEvent{Kind: RestartRequested, TargetID: "parser_1", TargetKind: TargetNode, Generation: 5}
	calls := testutil.WaitForCalls(t, ctrl, 4, 2*time.Second)
	if calls[2].Kind != "kill" || calls[3].Kind != "start" {
		t.Fatalf("expected kill+start on new request after recovery, got %v", calls[2:])
	}
}

func TestExecutorSameGenerationRecoveryCancelsCooldownRetry(t *testing.T) {
	cfg := ExecutorConfig{StartGrace: time.Hour, RestartCooldown: 200 * time.Millisecond, MaxRestartAttempts: 3}
	ctrl := &testutil.FakeContainerController{}
	events, _, _ := startExecutor(t, cfg, ctrl)

	events <- ExecutorEvent{Kind: RestartRequested, TargetID: "parser_1", TargetKind: TargetNode, Generation: 1}
	testutil.WaitForCalls(t, ctrl, 2, 2*time.Second)

	// Restart executed (attempt 1). A recovery confirms generation 2 and
	// clears the in-flight grace window, so the next down request lands in
	// the still-active cooldown and is coalesced into a cooldown retry.
	events <- ExecutorEvent{Kind: RecoveryObserved, TargetID: "parser_1", TargetKind: TargetNode, Generation: 2}
	events <- ExecutorEvent{Kind: RestartRequested, TargetID: "parser_1", TargetKind: TargetNode, Generation: 3}

	// The node then answers again with the SAME generation (3, matching the
	// last known one): it never died, so the recovery must cancel the pending
	// cooldown retry, and no second kill may happen after the cooldown
	// elapses.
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

	events <- ExecutorEvent{Kind: RestartRequested, TargetID: "parser_1", TargetKind: TargetNode, Generation: 1}
	testutil.WaitForCalls(t, ctrl, 2, 2*time.Second)

	// No recovery: the grace expiry reingested through the events channel
	// drives the retry.
	testutil.WaitForCalls(t, ctrl, 4, 2*time.Second)

	// Attempts are exhausted: during backoff no restart happens.
	testutil.AssertNoExtraCalls(t, ctrl, 4, 100*time.Millisecond)

	// Once the backoff elapses without recovery, the executor automatically
	// retries the still-down target without waiting for a new RestartRequested.
	testutil.WaitForCalls(t, ctrl, 6, 2*time.Second)
}

func TestExecutorStaleCycleIDNoop(t *testing.T) {
	cfg := ExecutorConfig{StartGrace: time.Hour, MaxRestartAttempts: 3}
	ctrl := &testutil.FakeContainerController{}
	events, _, _ := startExecutor(t, cfg, ctrl)

	events <- ExecutorEvent{Kind: RestartRequested, TargetID: "parser_1", TargetKind: TargetNode, Generation: 1}
	testutil.WaitForCalls(t, ctrl, 2, 2*time.Second)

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

	// The kill is in flight, blocked on the run context; end the term mid-kill.
	select {
	case <-ctrl.killSeen:
	case <-time.After(2 * time.Second):
		t.Fatal("kill was never invoked")
	}
	cancel()

	// Run returns once the aborted kill unwinds; restart must not proceed to
	// StartContainer after the cancelled kill.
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

	// The grace expiry must not trigger a second kill once leadership (the
	// run context) is gone.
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
