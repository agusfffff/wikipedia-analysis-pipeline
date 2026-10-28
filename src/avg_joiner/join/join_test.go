package join

import (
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
	join := NewJoin(JoinConfig{
		Id:               1,
		JoinPrefix:       "agg",
		PromedioExchange: "promedio",
		SumAmount:        3,
	}, input, filters)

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
	join := NewJoin(JoinConfig{
		Id:               1,
		JoinPrefix:       "agg",
		PromedioExchange: "promedio",
		SumAmount:        2,
	}, input, filters)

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
	join := NewJoin(JoinConfig{
		Id:               1,
		JoinPrefix:       "agg",
		PromedioExchange: "promedio",
		SumAmount:        2,
	}, input, filters)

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
