package testutil

import (
	"context"
	"sync"
	"testing"
	"time"
)

// ContainerCall records one invocation of the fake container controller.
type ContainerCall struct {
	Kind   string // "kill" or "start"
	ID     string
	Signal string
	CtxErr error
}

// FakeContainerController implements the executor's ContainerController,
// recording every call and optionally failing or invoking a hook.
type FakeContainerController struct {
	mu       sync.Mutex
	calls    []ContainerCall
	KillErr  error
	StartErr error
	OnKill   func()
	OnStart  func()
}

func (f *FakeContainerController) KillContainer(ctx context.Context, id, signal string) error {
	f.mu.Lock()
	f.calls = append(f.calls, ContainerCall{Kind: "kill", ID: id, Signal: signal, CtxErr: ctx.Err()})
	f.mu.Unlock()
	if f.OnKill != nil {
		f.OnKill()
	}
	return f.KillErr
}

func (f *FakeContainerController) StartContainer(ctx context.Context, id string) error {
	f.mu.Lock()
	f.calls = append(f.calls, ContainerCall{Kind: "start", ID: id, CtxErr: ctx.Err()})
	f.mu.Unlock()
	if f.OnStart != nil {
		f.OnStart()
	}
	return f.StartErr
}

func (f *FakeContainerController) Snapshot() []ContainerCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]ContainerCall(nil), f.calls...)
}

// WaitForCalls polls the fake until at least n calls are recorded.
func WaitForCalls(t *testing.T, f *FakeContainerController, n int, timeout time.Duration) []ContainerCall {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if calls := f.Snapshot(); len(calls) >= n {
			return calls
		}
		time.Sleep(2 * time.Millisecond)
	}
	calls := f.Snapshot()
	t.Fatalf("timed out waiting for %d calls, got %d: %v", n, len(calls), calls)
	return nil
}

// AssertNoExtraCalls fails when the fake records anything beyond the first n
// calls within the given window.
func AssertNoExtraCalls(t *testing.T, f *FakeContainerController, n int, duration time.Duration) {
	t.Helper()
	time.Sleep(duration)
	if calls := f.Snapshot(); len(calls) != n {
		t.Fatalf("expected exactly %d calls, got %d: %v", n, len(calls), calls)
	}
}
