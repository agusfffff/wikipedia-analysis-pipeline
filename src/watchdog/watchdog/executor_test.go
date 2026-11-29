package watchdog

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"
)

type containerCall struct {
	kind   string // "kill" or "start"
	id     string
	signal string
	ctxErr error
}

type fakeContainerController struct {
	mu       sync.Mutex
	calls    []containerCall
	killErr  error
	startErr error
	onKill   func()
	onStart  func()
}

func (f *fakeContainerController) KillContainer(ctx context.Context, id, signal string) error {
	f.mu.Lock()
	f.calls = append(f.calls, containerCall{kind: "kill", id: id, signal: signal, ctxErr: ctx.Err()})
	f.mu.Unlock()
	if f.onKill != nil {
		f.onKill()
	}
	return f.killErr
}

func (f *fakeContainerController) StartContainer(ctx context.Context, id string) error {
	f.mu.Lock()
	f.calls = append(f.calls, containerCall{kind: "start", id: id, ctxErr: ctx.Err()})
	f.mu.Unlock()
	if f.onStart != nil {
		f.onStart()
	}
	return f.startErr
}

func (f *fakeContainerController) snapshot() []containerCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]containerCall(nil), f.calls...)
}

func waitForCalls(t *testing.T, f *fakeContainerController, n int, timeout time.Duration) []containerCall {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if calls := f.snapshot(); len(calls) >= n {
			return calls
		}
		time.Sleep(2 * time.Millisecond)
	}
	calls := f.snapshot()
	t.Fatalf("timed out waiting for %d calls, got %d: %v", n, len(calls), calls)
	return nil
}

func assertNoExtraCalls(t *testing.T, f *fakeContainerController, n int, duration time.Duration) {
	t.Helper()
	time.Sleep(duration)
	if calls := f.snapshot(); len(calls) != n {
		t.Fatalf("expected exactly %d calls, got %d: %v", n, len(calls), calls)
	}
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
	ctrl := &fakeContainerController{}
	events, _, _ := startExecutor(t, cfg, ctrl)

	events <- ExecutorEvent{Kind: RestartRequested, TargetID: "parser_1", TargetKind: TargetNode, Generation: 1}
	calls := waitForCalls(t, ctrl, 2, 2*time.Second)
	if calls[0].kind != "kill" || calls[0].id != "parser_1" || calls[0].signal != "SIGKILL" {
		t.Fatalf("expected kill parser_1 with SIGKILL, got %+v", calls[0])
	}
	if calls[1].kind != "start" || calls[1].id != "parser_1" {
		t.Fatalf("expected start parser_1, got %+v", calls[1])
	}

	// Coalesced while the grace window for generation 1 is still open.
	events <- ExecutorEvent{Kind: RestartRequested, TargetID: "parser_1", TargetKind: TargetNode, Generation: 1}
	assertNoExtraCalls(t, ctrl, 2, 100*time.Millisecond)

	// A newer generation confirms the restart: state is cleared and a fresh
	// request restarts immediately.
	events <- ExecutorEvent{Kind: RecoveryObserved, TargetID: "parser_1", Generation: 2}
	events <- ExecutorEvent{Kind: RestartRequested, TargetID: "parser_1", TargetKind: TargetNode, Generation: 3}
	calls = waitForCalls(t, ctrl, 4, 2*time.Second)
	if calls[2].kind != "kill" || calls[3].kind != "start" {
		t.Fatalf("expected kill+start after recovery, got %v", calls[2:])
	}
}

func TestExecutorSkipsStaleRequestAfterRecovery(t *testing.T) {
	cfg := ExecutorConfig{StartGrace: time.Hour, MaxRestartAttempts: 3}
	ctrl := &fakeContainerController{}
	events, _, _ := startExecutor(t, cfg, ctrl)

	events <- ExecutorEvent{Kind: RecoveryObserved, TargetID: "parser_1", TargetKind: TargetNode, Generation: 5}
	events <- ExecutorEvent{Kind: RestartRequested, TargetID: "parser_1", TargetKind: TargetNode, Generation: 4}
	assertNoExtraCalls(t, ctrl, 0, 100*time.Millisecond)
}

func TestExecutorCoalescesDuringCooldown(t *testing.T) {
	cfg := ExecutorConfig{StartGrace: time.Hour, RestartCooldown: 60 * time.Millisecond, MaxRestartAttempts: 3}
	ctrl := &fakeContainerController{}
	events, _, _ := startExecutor(t, cfg, ctrl)

	events <- ExecutorEvent{Kind: RestartRequested, TargetID: "parser_1", TargetKind: TargetNode, Generation: 1}
	waitForCalls(t, ctrl, 2, 2*time.Second)

	// Recovery confirms generation 2, but the restart cooldown from attempt 1
	// is still active, so a new request is coalesced.
	events <- ExecutorEvent{Kind: RecoveryObserved, TargetID: "parser_1", Generation: 2}
	events <- ExecutorEvent{Kind: RestartRequested, TargetID: "parser_1", TargetKind: TargetNode, Generation: 3}
	assertNoExtraCalls(t, ctrl, 2, 30*time.Millisecond)

	// Once the cooldown elapses the same target is eligible again.
	time.Sleep(100 * time.Millisecond)
	events <- ExecutorEvent{Kind: RestartRequested, TargetID: "parser_1", TargetKind: TargetNode, Generation: 4}
	calls := waitForCalls(t, ctrl, 4, 2*time.Second)
	if calls[2].kind != "kill" || calls[3].kind != "start" {
		t.Fatalf("expected kill+start after cooldown, got %v", calls[2:])
	}
}

func TestExecutorGraceExpiryRetryUntilBackoff(t *testing.T) {
	cfg := ExecutorConfig{
		StartGrace:         20 * time.Millisecond,
		FailBackoff:        60 * time.Millisecond,
		MaxRestartAttempts: 2,
	}
	ctrl := &fakeContainerController{}
	events, _, _ := startExecutor(t, cfg, ctrl)

	events <- ExecutorEvent{Kind: RestartRequested, TargetID: "parser_1", TargetKind: TargetNode, Generation: 1}
	waitForCalls(t, ctrl, 2, 2*time.Second)

	// No recovery: the grace expiry reingested through the events channel
	// drives the retry.
	waitForCalls(t, ctrl, 4, 2*time.Second)

	// Attempts are exhausted: further grace expirations back off instead of
	// restarting.
	assertNoExtraCalls(t, ctrl, 4, 150*time.Millisecond)

	// After the backoff elapses, eligibility is recovered.
	events <- ExecutorEvent{Kind: RestartRequested, TargetID: "parser_1", TargetKind: TargetNode, Generation: 7}
	waitForCalls(t, ctrl, 6, 2*time.Second)
}

func TestExecutorStaleCycleIDNoop(t *testing.T) {
	cfg := ExecutorConfig{StartGrace: time.Hour, MaxRestartAttempts: 3}
	ctrl := &fakeContainerController{}
	events, _, _ := startExecutor(t, cfg, ctrl)

	events <- ExecutorEvent{Kind: RestartRequested, TargetID: "parser_1", TargetKind: TargetNode, Generation: 1}
	waitForCalls(t, ctrl, 2, 2*time.Second)

	events <- ExecutorEvent{Kind: GraceExpired, TargetID: "parser_1", TargetKind: TargetNode, CycleID: 42}
	assertNoExtraCalls(t, ctrl, 2, 100*time.Millisecond)

	events <- ExecutorEvent{Kind: GraceExpired, TargetID: "parser_1", TargetKind: TargetNode, CycleID: 1}
	waitForCalls(t, ctrl, 4, 2*time.Second)
}

func TestExecutorIdempotentControllerResponses(t *testing.T) {
	cfg := ExecutorConfig{StartGrace: time.Hour, MaxRestartAttempts: 3}
	ctrl := &fakeContainerController{
		killErr:  errors.New("container already stopped"),
		startErr: errors.New("container already running"),
	}
	events, _, _ := startExecutor(t, cfg, ctrl)

	events <- ExecutorEvent{Kind: RestartRequested, TargetID: "parser_1", TargetKind: TargetNode, Generation: 1}
	calls := waitForCalls(t, ctrl, 2, 2*time.Second)
	if calls[0].kind != "kill" || calls[0].signal != "SIGKILL" {
		t.Fatalf("expected kill with SIGKILL, got %+v", calls[0])
	}
	if calls[1].kind != "start" {
		t.Fatalf("start must still be attempted after an idempotent kill response, got %+v", calls[1])
	}
}

func TestExecutorStartCompletesAfterCancellation(t *testing.T) {
	cfg := ExecutorConfig{StartGrace: time.Hour, MaxRestartAttempts: 3}
	ctrl := &fakeContainerController{}
	events, cancel, errCh := startExecutor(t, cfg, ctrl)
	ctrl.onStart = cancel

	events <- ExecutorEvent{Kind: RestartRequested, TargetID: "parser_1", TargetKind: TargetNode, Generation: 1}
	calls := waitForCalls(t, ctrl, 2, 2*time.Second)
	if calls[1].kind != "start" {
		t.Fatalf("expected start after kill, got %+v", calls[1])
	}
	if calls[1].ctxErr != nil {
		t.Fatalf("start must run with a non-canceled completion context, got ctxErr=%v", calls[1].ctxErr)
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

func TestExecutorNoNewRestartAfterCancellation(t *testing.T) {
	cfg := ExecutorConfig{StartGrace: 20 * time.Millisecond, MaxRestartAttempts: 5}
	ctrl := &fakeContainerController{}
	events, cancel, errCh := startExecutor(t, cfg, ctrl)
	ctrl.onKill = cancel

	events <- ExecutorEvent{Kind: RestartRequested, TargetID: "parser_1", TargetKind: TargetNode, Generation: 1}
	waitForCalls(t, ctrl, 2, 2*time.Second)

	// The grace expiry must not trigger a second kill once leadership (the
	// run context) is gone.
	assertNoExtraCalls(t, ctrl, 2, 200*time.Millisecond)

	select {
	case err := <-errCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled from Run, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return after cancellation")
	}
}
