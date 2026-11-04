package sum

import (
	"fmt"
	"sync"
	"testing"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/middleware/middlewaretest"
)

func countWordsBatch(t *testing.T, clientId, sourceID string, wordCounts ...uint32) middleware.Message {
	t.Helper()
	items := make([]inner.CountWordsPair, len(wordCounts))
	for i, count := range wordCounts {
		items[i] = inner.CountWordsPair{URL: fmt.Sprintf("url_%d", i), WordCount: count}
	}
	msg, err := inner.SerializeCountWordsBatch(clientId, "2020", items, false, 0, sourceID)
	if err != nil {
		t.Fatal(err)
	}
	return *msg
}

func countWordsEOF(t *testing.T, clientId, sourceID string, expected uint32) middleware.Message {
	t.Helper()
	msg, err := inner.SerializeCountWordsBatch(clientId, "2020", nil, true, expected, sourceID)
	if err != nil {
		t.Fatal(err)
	}
	return *msg
}

func createSum(t *testing.T, id int, joinQuantity int, countWordsQuantity int, join *middlewaretest.FakeMiddleware) (*Sum, *middlewaretest.FakeMiddleware, *middlewaretest.FakeMiddleware) {
	t.Helper()
	input := middlewaretest.New()
	control := middlewaretest.New()
	sum := NewSum(SumConfig{
		Id:                 id,
		SumPrefix:          "sum",
		JoinQuantity:       joinQuantity,
		JoinPrefix:         "agg",
		CountWordsQuantity: countWordsQuantity,
	}, input, control, join)
	return sum, input, control
}

func Test2SumsReceiveBatchesAndSendToJoin(t *testing.T) {
	join := middlewaretest.New()

	sum, input, control := createSum(t, 1, 1, 1, join)

	sum2, input2, control2 := createSum(t, 2, 1, 1, join)
	control.Subscribe(control2)
	control.Subscribe(control)
	control2.Subscribe(control)
	control2.Subscribe(control2)

	var wg sync.WaitGroup
	for _, s := range []*Sum{sum, sum2} {
		wg.Add(1)
		go func(s *Sum) {
			defer wg.Done()
			if err := s.Run(); err != nil {
				t.Errorf("run: %v", err)
			}
		}(s)
	}

	t.Cleanup(func() {
		input.StopConsuming()
		input2.StopConsuming()
		wg.Wait()
	})

	input.Deliver(countWordsBatch(t, "c1", "cw1", 3, 5, 2))
	input2.Deliver(countWordsBatch(t, "c1", "cw1", 3, 4))

	input.Deliver(countWordsEOF(t, "c1", "cw1", 2))
	middlewaretest.WaitForSent(t, control, 1)
	middlewaretest.WaitForSent(t, control2, 1)

	middlewaretest.WaitForSent(t, join, 2)
	expected := []struct {
		clientId string
		sum      int
		n        int
	}{
		{"c1", 17, 5},
	}

	join_sent := join.GetSent()
	sumTotal := 0
	nTotal := 0
	clientId := ""
	for i := range join_sent {
		sent := join_sent[i]

		Id, _, sum, n, err := inner.DeserializeSumQ5Partial(&sent.Msg)
		if err != nil {
			t.Fatalf("sent[%d]: %v", i, err)
		}
		sumTotal += int(sum)
		nTotal += int(n)
		clientId = Id
	}

	if sumTotal != expected[0].sum || nTotal != expected[0].n || clientId != expected[0].clientId {
		t.Fatalf("Expected sum %d and n %d, got sum %d and n %d", expected[0].sum, expected[0].n, sumTotal, nTotal)
	}
}

type clientTotal struct {
	sum      int64
	n        int64
	replicas map[int]bool
}

func Test3SumsInterleaveClientEOFsAcross2Joins(t *testing.T) {
	join := middlewaretest.New()

	var sums []*Sum
	var inputs, controls []*middlewaretest.FakeMiddleware
	for id := 1; id <= 3; id++ {
		sum, input, control := createSum(t, id, 2, 2, join)
		sums = append(sums, sum)
		inputs = append(inputs, input)
		controls = append(controls, control)
	}
	for _, control := range controls {
		for _, other := range controls {
			control.Subscribe(other)
		}
	}

	var wg sync.WaitGroup
	for _, s := range sums {
		wg.Add(1)
		go func(s *Sum) {
			defer wg.Done()
			if err := s.Run(); err != nil {
				t.Errorf("run: %v", err)
			}
		}(s)
	}

	t.Cleanup(func() {
		for _, input := range inputs {
			input.StopConsuming()
		}
		wg.Wait()
	})

	// c1: A sends 2 batches and B sends 1 -> sum 13, n 4
	// c2: A sends 1 batch and B sends 2 -> sum 21, n 6
	inputs[0].Deliver(countWordsBatch(t, "c1", "cwA", 3, 5))
	inputs[1].Deliver(countWordsEOF(t, "c1", "cwA", 2))
	inputs[2].Deliver(countWordsBatch(t, "c2", "cwA", 6, 1, 3))
	inputs[0].Deliver(countWordsEOF(t, "c2", "cwA", 1))
	inputs[1].Deliver(countWordsBatch(t, "c2", "cwB", 2, 2))
	inputs[2].Deliver(countWordsEOF(t, "c1", "cwB", 1))
	inputs[0].Deliver(countWordsBatch(t, "c2", "cwA", 7))
	inputs[1].Deliver(countWordsBatch(t, "c1", "cwB", 4))
	inputs[2].Deliver(countWordsBatch(t, "c1", "cwA", 1))
	inputs[1].Deliver(countWordsEOF(t, "c2", "cwB", 2))

	sent := middlewaretest.WaitForSent(t, join, 6)
	if len(sent) != 6 {
		t.Fatalf("expected 6 partials sent to joins, got %d", len(sent))
	}

	// routing by hash: c1 goes to agg_2 and c2 to agg_1
	expectedKeys := map[string]string{"c1": "agg_2", "c2": "agg_1"}
	totals := map[string]*clientTotal{}
	for i, s := range sent {
		clientId, replicaId, sum, n, err := inner.DeserializeSumQ5Partial(&s.Msg)
		if err != nil {
			t.Fatalf("sent[%d]: %v", i, err)
		}
		if s.Key != expectedKeys[clientId] {
			t.Errorf("%s: expected key %s, got %s", clientId, expectedKeys[clientId], s.Key)
		}

		total, ok := totals[clientId]
		if !ok {
			total = &clientTotal{replicas: map[int]bool{}}
			totals[clientId] = total
		}
		total.sum += sum
		total.n += n
		total.replicas[replicaId] = true
	}

	expected := map[string]clientTotal{
		"c1": {sum: 13, n: 4},
		"c2": {sum: 21, n: 6},
	}
	for clientId, want := range expected {
		got, ok := totals[clientId]
		if !ok {
			t.Fatalf("%s: no partials sent", clientId)
		}
		if len(got.replicas) != 3 {
			t.Errorf("%s: expected one partial from each of the 3 sums, got %v", clientId, got.replicas)
		}
		if got.sum != want.sum || got.n != want.n {
			t.Errorf("%s: expected sum %d and n %d, got sum %d and n %d", clientId, want.sum, want.n, got.sum, got.n)
		}
	}
}

func TestSumRequeuesEOFWhenReportFailsAndCountsItOnce(t *testing.T) {
	join := middlewaretest.New()
	sum, input, control := createSum(t, 1, 1, 1, join)
	control.Subscribe(control)
	control.FailSends(1)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := sum.Run(); err != nil {
			t.Errorf("run: %v", err)
		}
	}()

	t.Cleanup(func() {
		input.StopConsuming()
		wg.Wait()
	})

	input.Deliver(countWordsBatch(t, "c1", "cw1", 3, 5))
	input.Deliver(countWordsEOF(t, "c1", "cw1", 1))

	sent := middlewaretest.WaitForSent(t, join, 1)
	_, _, total, n, err := inner.DeserializeSumQ5Partial(&sent[0].Msg)
	if err != nil {
		t.Fatal(err)
	}
	if total != 8 || n != 2 {
		t.Errorf("expected sum 8 and n 2, got sum %d and n %d", total, n)
	}
}
