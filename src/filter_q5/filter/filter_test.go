package filter

import (
	"sync"
	"testing"
	"time"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/middleware/middlewaretest"
)

func pair(url string, wordCount uint32) inner.CountWordsPair {
	return inner.CountWordsPair{URL: url, WordCount: wordCount}
}

func countWordsBatch(t *testing.T, clientId string, items ...inner.CountWordsPair) middleware.Message {
	t.Helper()
	msg, err := inner.SerializeCountWordsBatch(clientId, 1, "2021", items, false, 0)
	if err != nil {
		t.Fatal(err)
	}
	return *msg
}

func countWordsEOF(t *testing.T, clientId string, origin int, expected uint32) middleware.Message {
	t.Helper()
	msg, err := inner.SerializeCountWordsBatch(clientId, origin, "2021", nil, true, expected)
	if err != nil {
		t.Fatal(err)
	}
	return *msg
}

func average(t *testing.T, clientId string, avg float64) middleware.Message {
	t.Helper()
	msg, err := inner.SerializeAverageBroadcast(clientId, avg)
	if err != nil {
		t.Fatal(err)
	}
	return *msg
}

func createFilter(t *testing.T, id int, countWordsAmount int, queues2021 *middlewaretest.FakeQueues, results *middlewaretest.FakeMiddleware) (*AvgFilter, *middlewaretest.FakeMiddleware, *middlewaretest.FakeMiddleware) {
	t.Helper()
	promedio := middlewaretest.New()
	control := middlewaretest.New()
	filter := NewFilter(FilterConfig{
		Id:               id,
		CountWordsAmount: countWordsAmount,
	}, queues2021.Create, promedio, control, results)
	return filter, promedio, control
}

// URL -> word count of every article sent to results_q5
func resultsQ5(t *testing.T, sent []middlewaretest.Sent) map[string]uint32 {
	t.Helper()
	got := map[string]uint32{}
	for i := range sent {
		_, _, _, items, isEOF, _, err := inner.DeserializeCountWordsBatch(&sent[i].Msg)
		if err != nil {
			t.Fatalf("sent[%d]: %v", i, err)
		}
		if isEOF {
			continue
		}
		for _, item := range items {
			got[item.URL] = item.WordCount
		}
	}
	return got
}

// filter id -> batches announced in every EOF sent to results_q5
func eofsQ5(t *testing.T, sent []middlewaretest.Sent) map[int][]uint32 {
	t.Helper()
	got := map[int][]uint32{}
	for i := range sent {
		_, origin, _, _, isEOF, expected, err := inner.DeserializeCountWordsBatch(&sent[i].Msg)
		if err != nil {
			t.Fatalf("sent[%d]: %v", i, err)
		}
		if isEOF {
			got[origin] = append(got[origin], expected)
		}
	}
	return got
}

func waitForDeleted(t *testing.T, f *middlewaretest.FakeMiddleware) {
	t.Helper()
	timeout := time.Now().Add(2 * time.Second)
	for !f.IsDeleted() {
		if time.Now().After(timeout) {
			t.Fatal("timeout waiting for queue to be deleted")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func runFilters(t *testing.T, filters []*AvgFilter, promedios []*middlewaretest.FakeMiddleware) {
	t.Helper()
	var wg sync.WaitGroup
	for _, f := range filters {
		wg.Add(1)
		go func(f *AvgFilter) {
			defer wg.Done()
			if err := f.Run(); err != nil {
				t.Errorf("run: %v", err)
			}
		}(f)
	}

	t.Cleanup(func() {
		for _, p := range promedios {
			p.StopConsuming()
		}
		wg.Wait()
	})
}

func TestFilterConsumesQueueOnlyAfterAverage(t *testing.T) {
	queues2021 := middlewaretest.NewQueues()
	results := middlewaretest.New()
	filter, promedio, control := createFilter(t, 1, 1, queues2021, results)
	control.Subscribe(control)
	runFilters(t, []*AvgFilter{filter}, []*middlewaretest.FakeMiddleware{promedio})

	// the batches arrive before the average, they must be filtered with 10 and not with 0
	queue := queues2021.Get("c1")
	queue.Deliver(countWordsBatch(t, "c1", pair("a", 5), pair("b", 15), pair("c", 10)))
	queue.Deliver(countWordsBatch(t, "c1", pair("d", 30)))
	queue.Deliver(countWordsEOF(t, "c1", 1, 2))
	promedio.Deliver(average(t, "c1", 10))

	waitForDeleted(t, queue)

	got := resultsQ5(t, results.GetSent())
	if len(got) != 2 || got["b"] != 15 || got["d"] != 30 {
		t.Errorf("expected only b and d above the average, got %v", got)
	}
}

func Test2FiltersFinishWhenBatchAndEOFGoToDifferentReplicas(t *testing.T) {
	// each replica gets its own queues to choose which one receives each message
	queues2021 := middlewaretest.NewQueues()
	queues2021b := middlewaretest.NewQueues()
	results := middlewaretest.New()

	filter, promedio, control := createFilter(t, 1, 1, queues2021, results)
	filter2, promedio2, control2 := createFilter(t, 2, 1, queues2021b, results)
	control.Subscribe(control)
	control.Subscribe(control2)
	control2.Subscribe(control)
	control2.Subscribe(control2)
	runFilters(t, []*AvgFilter{filter, filter2}, []*middlewaretest.FakeMiddleware{promedio, promedio2})

	promedio.Deliver(average(t, "c1", 10))
	promedio2.Deliver(average(t, "c1", 10))
	queues2021.Get("c1").Deliver(countWordsBatch(t, "c1", pair("a", 20)))
	queues2021b.Get("c1").Deliver(countWordsEOF(t, "c1", 1, 1))

	waitForDeleted(t, queues2021.Get("c1"))
	waitForDeleted(t, queues2021b.Get("c1"))

	got := resultsQ5(t, results.GetSent())
	if len(got) != 1 || got["a"] != 20 {
		t.Errorf("expected only a, got %v", got)
	}
}

func TestFilterDoesNotFinishUntilAllBatchesArrive(t *testing.T) {
	queues2021 := middlewaretest.NewQueues()
	results := middlewaretest.New()
	filter, promedio, control := createFilter(t, 1, 2, queues2021, results)
	control.Subscribe(control)
	runFilters(t, []*AvgFilter{filter}, []*middlewaretest.FakeMiddleware{promedio})

	// both count words sent their EOF but one of the 2 batches is still missing
	queue := queues2021.Get("c1")
	promedio.Deliver(average(t, "c1", 10))
	queue.Deliver(countWordsBatch(t, "c1", pair("a", 20)))
	queue.Deliver(countWordsEOF(t, "c1", 1, 1))
	queue.Deliver(countWordsEOF(t, "c1", 2, 1))

	middlewaretest.WaitForSent(t, control, 2)
	if queue.IsDeleted() {
		t.Fatal("expected the queue not to be deleted before the missing batch arrives")
	}

	queue.Deliver(countWordsBatch(t, "c1", pair("b", 30)))
	waitForDeleted(t, queue)

	got := resultsQ5(t, results.GetSent())
	if len(got) != 2 || got["a"] != 20 || got["b"] != 30 {
		t.Errorf("expected a and b, got %v", got)
	}
}

func Test2FiltersEachSendTheirEOFWithTheBatchesSent(t *testing.T) {
	queues2021 := middlewaretest.NewQueues()
	queues2021b := middlewaretest.NewQueues()
	results := middlewaretest.New()

	filter, promedio, control := createFilter(t, 1, 1, queues2021, results)
	filter2, promedio2, control2 := createFilter(t, 2, 1, queues2021b, results)
	control.Subscribe(control)
	control.Subscribe(control2)
	control2.Subscribe(control)
	control2.Subscribe(control2)
	runFilters(t, []*AvgFilter{filter, filter2}, []*middlewaretest.FakeMiddleware{promedio, promedio2})

	promedio.Deliver(average(t, "c1", 10))
	promedio2.Deliver(average(t, "c1", 10))
	queues2021.Get("c1").Deliver(countWordsBatch(t, "c1", pair("a", 20)))
	queues2021b.Get("c1").Deliver(countWordsEOF(t, "c1", 1, 1))

	waitForDeleted(t, queues2021.Get("c1"))
	waitForDeleted(t, queues2021b.Get("c1"))

	eofs := eofsQ5(t, results.GetSent())
	if len(eofs) != 2 || len(eofs[1]) != 1 || eofs[1][0] != 1 || len(eofs[2]) != 1 || eofs[2][0] != 0 {
		t.Errorf("expected one EOF per filter, 1 batch from filter 1 and 0 from filter 2, got %v", eofs)
	}
}

func TestFilterRetriesEOFWhenSendFails(t *testing.T) {
	queues2021 := middlewaretest.NewQueues()
	results := middlewaretest.New()
	filter, promedio, control := createFilter(t, 1, 1, queues2021, results)
	control.Subscribe(control)
	runFilters(t, []*AvgFilter{filter}, []*middlewaretest.FakeMiddleware{promedio})

	// no article is above the average, so the only send to results is the EOF
	results.FailSends(1)
	queue := queues2021.Get("c1")
	promedio.Deliver(average(t, "c1", 10))
	queue.Deliver(countWordsBatch(t, "c1", pair("a", 5)))
	queue.Deliver(countWordsEOF(t, "c1", 1, 1))

	waitForDeleted(t, queue)

	eofs := eofsQ5(t, results.GetSent())
	if len(eofs[1]) != 1 || eofs[1][0] != 0 {
		t.Errorf("expected one EOF with 0 batches after the failure, got %v", eofs)
	}
}
