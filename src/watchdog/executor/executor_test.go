package executor_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"tp-wikimedia/watchdog/executor"
	"tp-wikimedia/watchdog/internal/testutil"
	"tp-wikimedia/watchdog/testutils"
)

// TestExecutorEventScripts runs event scripts through one runner: each step
// optionally sleeps, sends one event, waits for the cumulative call count
// (asserting the new calls are restart pairs) and/or asserts the call count
// stays put for a quiet window.
func TestExecutorEventScripts(t *testing.T) {
	type step struct {
		send     *executor.ExecutorEvent
		wait     int
		quietFor time.Duration
		sleep    time.Duration
	}
	cases := []struct {
		name     string
		cfg      executor.ExecutorConfig
		killErr  error
		startErr error
		steps    []step
	}{
		{
			name: "restart coalesces during grace until a newer generation confirms",
			cfg:  executor.ExecutorConfig{StartGrace: time.Hour, MaxRestartAttempts: 3},
			steps: []step{
				{send: testutils.Restart(1)},
				{wait: 2},
				{send: testutils.Restart(1), quietFor: 100 * time.Millisecond},
				{send: testutils.Recovery(2)},
				{send: testutils.Restart(3)},
				{wait: 4},
			},
		},
		{
			name: "coalesced request still advances the known generation",
			cfg:  executor.ExecutorConfig{StartGrace: time.Hour, MaxRestartAttempts: 3},
			steps: []step{
				{send: testutils.Restart(1)},
				{wait: 2},
				{send: testutils.Restart(5)},
				{send: testutils.Recovery(2)},
				{send: testutils.Restart(6), quietFor: 100 * time.Millisecond},
				{send: testutils.Recovery(7)},
				{send: testutils.Restart(8)},
				{wait: 4},
			},
		},
		{
			name: "requests coalesce during backoff until the live cycle restores eligibility",
			cfg:  executor.ExecutorConfig{StartGrace: 20 * time.Millisecond, FailBackoff: time.Hour, MaxRestartAttempts: 1},
			steps: []step{
				{send: testutils.Restart(1)},
				{wait: 2},
				{send: testutils.Restart(2), quietFor: 150 * time.Millisecond},
				{send: testutils.TimerEvent(executor.BackoffExpired, 99)},
				{send: testutils.Restart(3), quietFor: 100 * time.Millisecond},
				{send: testutils.TimerEvent(executor.BackoffExpired, 2)},
				{send: testutils.Restart(4)},
				{wait: 4},
			},
		},
		{
			name: "stale request from an older generation is dropped",
			cfg:  executor.ExecutorConfig{StartGrace: time.Hour, MaxRestartAttempts: 3},
			steps: []step{
				{send: testutils.Recovery(5)},
				{send: testutils.Restart(4), quietFor: 100 * time.Millisecond},
			},
		},
		{
			name: "request during cooldown is retried automatically once it elapses",
			cfg:  executor.ExecutorConfig{StartGrace: time.Hour, RestartCooldown: 60 * time.Millisecond, MaxRestartAttempts: 3},
			steps: []step{
				{send: testutils.Restart(1)},
				{wait: 2},
				{send: testutils.Recovery(2)},
				{send: testutils.Restart(3), quietFor: 30 * time.Millisecond},
				{sleep: 100 * time.Millisecond},
				{send: testutils.Restart(4)},
				{wait: 4},
			},
		},
		{
			name: "recovery cancels the pending cooldown retry",
			cfg:  executor.ExecutorConfig{StartGrace: time.Hour, RestartCooldown: 200 * time.Millisecond, MaxRestartAttempts: 3},
			steps: []step{
				{send: testutils.Restart(1)},
				{wait: 2},
				{send: testutils.Recovery(2)},
				{send: testutils.Restart(3)},
				{send: testutils.Recovery(4), quietFor: 400 * time.Millisecond},
				{send: testutils.Restart(5)},
				{wait: 4},
			},
		},
		{
			name: "same-generation recovery cancels the pending cooldown retry",
			cfg:  executor.ExecutorConfig{StartGrace: time.Hour, RestartCooldown: 200 * time.Millisecond, MaxRestartAttempts: 3},
			steps: []step{
				{send: testutils.Restart(1)},
				{wait: 2},
				{send: testutils.Recovery(2)},
				{send: testutils.Restart(3)},
				{send: testutils.Recovery(3), quietFor: 400 * time.Millisecond},
			},
		},
		{
			name: "grace expiry retries until attempts are exhausted then backoff retries",
			cfg:  executor.ExecutorConfig{StartGrace: 20 * time.Millisecond, FailBackoff: 180 * time.Millisecond, MaxRestartAttempts: 2},
			steps: []step{
				{send: testutils.Restart(1)},
				{wait: 2},
				{wait: 4},
				{wait: 4, quietFor: 100 * time.Millisecond},
				{wait: 6},
			},
		},
		{
			name: "stale cycle id is a no-op",
			cfg:  executor.ExecutorConfig{StartGrace: time.Hour, MaxRestartAttempts: 3},
			steps: []step{
				{send: testutils.Restart(1)},
				{wait: 2},
				{send: testutils.TimerEvent(executor.GraceExpired, 42), quietFor: 100 * time.Millisecond},
				{send: testutils.TimerEvent(executor.GraceExpired, 1)},
				{wait: 4},
			},
		},
		{
			name:     "idempotent controller responses still attempt start",
			cfg:      executor.ExecutorConfig{StartGrace: time.Hour, MaxRestartAttempts: 3},
			killErr:  errors.New("container already stopped"),
			startErr: errors.New("container already running"),
			steps: []step{
				{send: testutils.Restart(1)},
				{wait: 2},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := &testutil.FakeContainerController{KillErr: tc.killErr, StartErr: tc.startErr}
			events, _, _ := testutils.StartExecutor(t, tc.cfg, ctrl)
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
					testutils.AssertRestartPairs(t, calls[callsSoFar:step.wait])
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
	cfg := executor.ExecutorConfig{StartGrace: time.Hour, MaxRestartAttempts: 3}
	ctrl := &testutil.FakeContainerController{}
	events, cancel, errCh := testutils.StartExecutor(t, cfg, ctrl)
	ctrl.OnStart = cancel

	events <- executor.ExecutorEvent{Kind: executor.RestartRequested, TargetID: "parser_1", TargetKind: executor.TargetNode, Generation: 1}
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
	cfg := executor.ExecutorConfig{StartGrace: time.Hour, MaxRestartAttempts: 3}
	ctrl := testutils.NewCancelBlockingController()
	events, cancel, errCh := testutils.StartExecutor(t, cfg, ctrl)

	events <- executor.ExecutorEvent{Kind: executor.RestartRequested, TargetID: "parser_1", TargetKind: executor.TargetNode, Generation: 1}

	select {
	case <-ctrl.KillSeen:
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

	if n := atomic.LoadInt32(&ctrl.Starts); n != 0 {
		t.Fatalf("StartContainer must not run after a context-cancelled kill, got %d starts", n)
	}
}

func TestExecutorNoNewRestartAfterCancellation(t *testing.T) {
	cfg := executor.ExecutorConfig{StartGrace: 20 * time.Millisecond, MaxRestartAttempts: 5}
	ctrl := &testutil.FakeContainerController{}
	events, cancel, errCh := testutils.StartExecutor(t, cfg, ctrl)
	ctrl.OnKill = cancel

	events <- executor.ExecutorEvent{Kind: executor.RestartRequested, TargetID: "parser_1", TargetKind: executor.TargetNode, Generation: 1}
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
