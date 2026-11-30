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

// TestExecutorEventScripts runs event scripts through one runner: each step
// optionally sleeps, sends one event, waits for the cumulative call count
// (asserting the new calls are restart pairs) and/or asserts the call count
// stays put for a quiet window.
func TestExecutorEventScripts(t *testing.T) {
	type step struct {
		send     *ExecutorEvent
		wait     int
		quietFor time.Duration
		sleep    time.Duration
	}
	cases := []struct {
		name     string
		cfg      ExecutorConfig
		killErr  error
		startErr error
		steps    []step
	}{
		{
			name: "restart coalesces during grace until a newer generation confirms",
			cfg:  ExecutorConfig{StartGrace: time.Hour, MaxRestartAttempts: 3},
			steps: []step{
				{send: restart(1)},
				{wait: 2},
				{send: restart(1), quietFor: 100 * time.Millisecond},
				{send: recovery(2)},
				{send: restart(3)},
				{wait: 4},
			},
		},
		{
			name: "coalesced request still advances the known generation",
			cfg:  ExecutorConfig{StartGrace: time.Hour, MaxRestartAttempts: 3},
			steps: []step{
				{send: restart(1)},
				{wait: 2},
				{send: restart(5)},
				{send: recovery(2)},
				{send: restart(6), quietFor: 100 * time.Millisecond},
				{send: recovery(7)},
				{send: restart(8)},
				{wait: 4},
			},
		},
		{
			name: "requests coalesce during backoff until the live cycle restores eligibility",
			cfg:  ExecutorConfig{StartGrace: 20 * time.Millisecond, FailBackoff: time.Hour, MaxRestartAttempts: 1},
			steps: []step{
				{send: restart(1)},
				{wait: 2},
				{send: restart(2), quietFor: 150 * time.Millisecond},
				{send: timerEvent(BackoffExpired, 99)},
				{send: restart(3), quietFor: 100 * time.Millisecond},
				{send: timerEvent(BackoffExpired, 2)},
				{send: restart(4)},
				{wait: 4},
			},
		},
		{
			name: "stale request from an older generation is dropped",
			cfg:  ExecutorConfig{StartGrace: time.Hour, MaxRestartAttempts: 3},
			steps: []step{
				{send: recovery(5)},
				{send: restart(4), quietFor: 100 * time.Millisecond},
			},
		},
		{
			name: "request during cooldown is retried automatically once it elapses",
			cfg:  ExecutorConfig{StartGrace: time.Hour, RestartCooldown: 60 * time.Millisecond, MaxRestartAttempts: 3},
			steps: []step{
				{send: restart(1)},
				{wait: 2},
				{send: recovery(2)},
				{send: restart(3), quietFor: 30 * time.Millisecond},
				{sleep: 100 * time.Millisecond},
				{send: restart(4)},
				{wait: 4},
			},
		},
		{
			name: "recovery cancels the pending cooldown retry",
			cfg:  ExecutorConfig{StartGrace: time.Hour, RestartCooldown: 200 * time.Millisecond, MaxRestartAttempts: 3},
			steps: []step{
				{send: restart(1)},
				{wait: 2},
				{send: recovery(2)},
				{send: restart(3)},
				{send: recovery(4), quietFor: 400 * time.Millisecond},
				{send: restart(5)},
				{wait: 4},
			},
		},
		{
			name: "same-generation recovery cancels the pending cooldown retry",
			cfg:  ExecutorConfig{StartGrace: time.Hour, RestartCooldown: 200 * time.Millisecond, MaxRestartAttempts: 3},
			steps: []step{
				{send: restart(1)},
				{wait: 2},
				{send: recovery(2)},
				{send: restart(3)},
				{send: recovery(3), quietFor: 400 * time.Millisecond},
			},
		},
		{
			name: "grace expiry retries until attempts are exhausted then backoff retries",
			cfg:  ExecutorConfig{StartGrace: 20 * time.Millisecond, FailBackoff: 180 * time.Millisecond, MaxRestartAttempts: 2},
			steps: []step{
				{send: restart(1)},
				{wait: 2},
				{wait: 4},
				{wait: 4, quietFor: 100 * time.Millisecond},
				{wait: 6},
			},
		},
		{
			name: "stale cycle id is a no-op",
			cfg:  ExecutorConfig{StartGrace: time.Hour, MaxRestartAttempts: 3},
			steps: []step{
				{send: restart(1)},
				{wait: 2},
				{send: timerEvent(GraceExpired, 42), quietFor: 100 * time.Millisecond},
				{send: timerEvent(GraceExpired, 1)},
				{wait: 4},
			},
		},
		{
			name:     "idempotent controller responses still attempt start",
			cfg:      ExecutorConfig{StartGrace: time.Hour, MaxRestartAttempts: 3},
			killErr:  errors.New("container already stopped"),
			startErr: errors.New("container already running"),
			steps: []step{
				{send: restart(1)},
				{wait: 2},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := &testutil.FakeContainerController{KillErr: tc.killErr, StartErr: tc.startErr}
			events, _, _ := startExecutor(t, tc.cfg, ctrl)
			callsSoFar := 0
			for _, step := range tc.steps {
				if step.sleep > 0 {
					time.Sleep(step.sleep)
				}
				if step.send != nil {
					events <- *step.send
				}
				if step.wait > 0 {
					calls := testutil.WaitForCalls(t, ctrl, step.wait, 2*time.Second)
					assertRestartPairs(t, calls[callsSoFar:step.wait])
					callsSoFar = step.wait
				}
				if step.quietFor > 0 {
					testutil.AssertNoExtraCalls(t, ctrl, callsSoFar, step.quietFor)
				}
			}
		})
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
