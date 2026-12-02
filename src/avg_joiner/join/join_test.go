package join

import (
	"os"
	"path/filepath"
	"sync"
	"testing"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/middleware/middlewaretest"
)

func q5Partial(t *testing.T, clientId string, sumReplica int, sum, n int64) middleware.Message {
	t.Helper()
	msg, err := inner.SerializeSumQ5Partial(clientId, sumReplica, sum, n)
	if err != nil {
		t.Fatal(err)
	}
	return *msg
}

func TestJoinReceivesPartialSsFromNSums(t *testing.T) {
	input := middlewaretest.New()
	filters := middlewaretest.New()
	join := newJoin(t, 3, input, filters)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		join.Run()
	}()

	t.Cleanup(func() {
		input.StopConsuming()
		filters.StopConsuming()
		wg.Wait()
	})

	input.Deliver(q5Partial(t, "c1", 1, 10, 2))
	input.Deliver(q5Partial(t, "c2", 1, 5, 1))
	input.Deliver(q5Partial(t, "c1", 2, 20, 3))
	input.Deliver(q5Partial(t, "c2", 2, 7, 2))
	input.Deliver(q5Partial(t, "c1", 3, 6, 1))
	input.Deliver(q5Partial(t, "c2", 3, 3, 1))

	middlewaretest.WaitForSent(t, filters, 2)

	expected := []struct {
		clientId string
		average  float64
	}{
		{"c1", 6},
		{"c2", 3.75},
	}

	sent := filters.GetSent()
	for i, want := range expected {
		clientId, average, err := inner.DeserializeAverageBroadcast(&sent[i].Msg)
		if err != nil {
			t.Fatalf("sent[%d]: %v", i, err)
		}
		if clientId != want.clientId || average != want.average {
			t.Errorf("sent[%d]: expected %s=%v, got %s=%v", i, want.clientId, want.average, clientId, average)
		}
	}

}

func TestJoinIgnoresDuplicatedPartialFromSameSum(t *testing.T) {
	input := middlewaretest.New()
	filters := middlewaretest.New()
	join := newJoin(t, 2, input, filters)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		join.Run()
	}()

	t.Cleanup(func() {
		input.StopConsuming()
		filters.StopConsuming()
		wg.Wait()
	})

	input.Deliver(q5Partial(t, "c1", 1, 10, 2))
	input.Deliver(q5Partial(t, "c1", 1, 10, 2))
	input.Deliver(q5Partial(t, "c1", 2, 20, 3))

	middlewaretest.WaitForSent(t, filters, 1)

	sent := filters.GetSent()
	clientId, average, err := inner.DeserializeAverageBroadcast(&sent[0].Msg)
	if err != nil {
		t.Fatal(err)
	}
	if clientId != "c1" || average != 6 {
		t.Errorf("expected c1=6, got %s=%v", clientId, average)
	}
}

func TestJoinRequeuesPartialWhenSendFailsAndSendsAverageOnce(t *testing.T) {
	input := middlewaretest.New()
	filters := middlewaretest.New()
	filters.FailSends(1)
	join := newJoin(t, 2, input, filters)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		join.Run()
	}()

	t.Cleanup(func() {
		input.StopConsuming()
		wg.Wait()
	})

	input.Deliver(q5Partial(t, "c1", 1, 10, 2))
	input.Deliver(q5Partial(t, "c1", 2, 20, 3))

	sent := middlewaretest.WaitForSent(t, filters, 1)
	clientId, average, err := inner.DeserializeAverageBroadcast(&sent[0].Msg)
	if err != nil {
		t.Fatal(err)
	}
	if clientId != "c1" || average != 6 {
		t.Errorf("expected c1=6, got %s=%v", clientId, average)
	}
}

// processes msgs one by one, as the consumer does
func handle(t *testing.T, join *Join, msgs ...middleware.Message) {
	t.Helper()
	for _, msg := range msgs {
		nacked := false
		join.handleMessage(msg, func() {}, func() { nacked = true })
		if nacked {
			t.Fatalf("message nacked")
		}
	}
}

func newJoin(t *testing.T, sumQuantity int, input, filters middleware.Middleware) *Join {
	t.Helper()
	join, err := NewJoin(JoinConfig{Id: 1, JoinPrefix: "agg", PromedioExchange: "promedio", SumQuantity: sumQuantity}, input, filters)
	if err != nil {
		t.Fatal(err)
	}
	return join
}

// a sum_q5 replica that died after sending its partial sends it again: the
// client already got its average, so nothing is kept for it
func TestJoinIgnoresAPartialAfterSendingTheAverage(t *testing.T) {
	t.Setenv("STATE_DIR", t.TempDir())
	filters := middlewaretest.New()
	join := newJoin(t, 2, middlewaretest.New(), filters)

	handle(t, join, q5Partial(t, "c1", 1, 10, 2), q5Partial(t, "c1", 2, 20, 3), q5Partial(t, "c1", 1, 10, 2))

	if sent := filters.GetSent(); len(sent) != 1 {
		t.Errorf("sent %d averages, want 1", len(sent))
	}
	if _, ok := join.clientPartials["c1"]; ok {
		t.Error("c1 kept in memory after its average")
	}
	if saved, _ := join.partialsStore.LoadAll(); len(saved) != 0 {
		t.Errorf("saved partials = %v, want none", saved)
	}
}

// with one sum_q5 replica the repeated partial would complete the client again
func TestJoinSendsTheAverageOnceWithOneSum(t *testing.T) {
	t.Setenv("STATE_DIR", t.TempDir())
	filters := middlewaretest.New()
	join := newJoin(t, 1, middlewaretest.New(), filters)

	handle(t, join, q5Partial(t, "c1", 1, 10, 2), q5Partial(t, "c1", 1, 10, 2))

	if sent := filters.GetSent(); len(sent) != 1 {
		t.Errorf("sent %d averages, want 1", len(sent))
	}
}

// the finished clients survive a restart
func TestJoinIgnoresAPartialOfAFinishedClientAfterARestart(t *testing.T) {
	t.Setenv("STATE_DIR", t.TempDir())
	handle(t, newJoin(t, 2, middlewaretest.New(), middlewaretest.New()), q5Partial(t, "c1", 1, 10, 2), q5Partial(t, "c1", 2, 20, 3))

	filters := middlewaretest.New()
	join := newJoin(t, 2, middlewaretest.New(), filters)
	handle(t, join, q5Partial(t, "c1", 1, 10, 2))

	if sent := filters.GetSent(); len(sent) != 0 {
		t.Errorf("sent %d averages after the restart, want 0", len(sent))
	}
	if saved, _ := join.partialsStore.LoadAll(); len(saved) != 0 {
		t.Errorf("saved partials = %v, want none", saved)
	}
}

func abort(t *testing.T, clientId string) middleware.Message {
	t.Helper()
	msg, err := inner.SerializeClientAbort(clientId)
	if err != nil {
		t.Fatal(err)
	}
	return *msg
}

// filter_q5 gets the abort straight from count_words: here it only drops the
// client, and a partial that comes after is not kept
func TestJoinAbortDropsTheClientWithoutForwardingIt(t *testing.T) {
	t.Setenv("STATE_DIR", t.TempDir())
	filters := middlewaretest.New()
	join := newJoin(t, 2, middlewaretest.New(), filters)

	handle(t, join, q5Partial(t, "c1", 1, 10, 2), abort(t, "c1"), q5Partial(t, "c1", 2, 20, 3))

	if sent := filters.GetSent(); len(sent) != 0 {
		t.Errorf("sent %d messages to the filters, want 0", len(sent))
	}
	if saved, _ := join.partialsStore.LoadAll(); len(saved) != 0 {
		t.Errorf("saved partials = %v, want none", saved)
	}
}

// died after the tombstone but before dropping the partials: the next start
// drops them instead of keeping them forever
func TestJoinDropsThePartialsLeftByAFinishedClientOnStart(t *testing.T) {
	t.Setenv("STATE_DIR", t.TempDir())
	first := newJoin(t, 2, middlewaretest.New(), middlewaretest.New())
	handle(t, first, q5Partial(t, "c1", 1, 10, 2))
	if err := first.finished.AddPersisted("c1"); err != nil {
		t.Fatal(err)
	}

	join := newJoin(t, 2, middlewaretest.New(), middlewaretest.New())

	if _, ok := join.clientPartials["c1"]; ok {
		t.Error("c1 loaded although it is finished")
	}
	if saved, _ := join.partialsStore.LoadAll(); len(saved) != 0 {
		t.Errorf("saved partials = %v, want none", saved)
	}
}

// a partial that could not be saved is requeued, and saved when it comes again
func TestJoinRequeuesAPartialItCouldNotSave(t *testing.T) {
	base := t.TempDir()
	t.Setenv("STATE_DIR", base)
	join := newJoin(t, 2, middlewaretest.New(), middlewaretest.New())
	// a file where the partials dir goes: saving fails
	blocker := filepath.Join(base, "avg_joiner_1", "partials")
	if err := os.MkdirAll(filepath.Dir(blocker), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(blocker, nil, 0o644); err != nil {
		t.Fatal(err)
	}

	acked, nacked := false, false
	join.handleMessage(q5Partial(t, "c1", 1, 10, 2), func() { acked = true }, func() { nacked = true })
	if acked || !nacked {
		t.Fatalf("acked = %v, nacked = %v; want requeued", acked, nacked)
	}

	if err := os.Remove(blocker); err != nil {
		t.Fatal(err)
	}
	handle(t, join, q5Partial(t, "c1", 1, 10, 2))

	saved, _ := join.partialsStore.LoadAll()
	if p, ok := saved["c1"]; !ok || !p.Replicas[1] || p.Sum != 10 || p.N != 2 {
		t.Errorf("saved partials = %v, want c1 with replica 1, sum 10 and n 2", saved)
	}
}

// a node that cannot read its state does not start, instead of forgetting its clients
func TestNewJoinFailsWhenItCannotReadItsState(t *testing.T) {
	for _, file := range []string{"finished_clients.bin", filepath.Join("partials", "state_6331.bin")} {
		t.Run(file, func(t *testing.T) {
			base := t.TempDir()
			t.Setenv("STATE_DIR", base)
			path := filepath.Join(base, "avg_joiner_1", file)
			if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, []byte{1}, 0o644); err != nil {
				t.Fatal(err)
			}

			if _, err := NewJoin(JoinConfig{Id: 1, SumQuantity: 2}, middlewaretest.New(), middlewaretest.New()); err == nil {
				t.Error("NewJoin started with a corrupt state file")
			}
		})
	}
}
