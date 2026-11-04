package filter

import (
	"strings"
	"sync"
	"testing"
	"time"
	"tp-wikimedia/common/messageprotocol/external"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/middleware/middlewaretest"
	"tp-wikimedia/common/model"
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

// URL -> word count of every Q5 result sent
func resultsQ5(t *testing.T, sent []middlewaretest.Sent) map[string]uint32 {
	t.Helper()
	got := map[string]uint32{}
	for i := range sent {
		_, _, _, payload, err := inner.DeserializeQueryResult(&sent[i].Msg)
		if err != nil {
			t.Fatalf("sent[%d]: %v", i, err)
		}
		reader := strings.NewReader(payload)
		for reader.Len() > 0 {
			if _, err := external.ReadMsgType(reader); err != nil {
				t.Fatalf("sent[%d]: %v", i, err)
			}
			res, err := external.ReadResultQ5(reader)
			if err != nil {
				t.Fatalf("sent[%d]: %v", i, err)
			}
			got[res.URL] = res.WordCount
		}
	}
	return got
}

// keys of every end of Q5 sent
func endsQ5(t *testing.T, sent []middlewaretest.Sent) []string {
	t.Helper()
	var keys []string
	for i := range sent {
		_, queryId, isEnd, _, err := inner.DeserializeQueryResult(&sent[i].Msg)
		if err != nil {
			t.Fatalf("sent[%d]: %v", i, err)
		}
		if isEnd && queryId == model.Query5 {
			keys = append(keys, sent[i].Key)
		}
	}
	return keys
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

	sent := results.GetSent()
	for i := range sent {
		if sent[i].Key != "c1" {
			t.Errorf("sent[%d]: expected key c1, got %s", i, sent[i].Key)
		}
	}
	got := resultsQ5(t, sent)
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

func Test2FiltersSendOnlyOneEnd(t *testing.T) {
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

	ends := endsQ5(t, results.GetSent())
	if len(ends) != 1 || ends[0] != "c1" {
		t.Errorf("expected one end of Q5 to c1, got %v", ends)
	}
}

func TestFilterRetriesEndWhenSendFails(t *testing.T) {
	queues2021 := middlewaretest.NewQueues()
	results := middlewaretest.New()
	filter, promedio, control := createFilter(t, 1, 1, queues2021, results)
	control.Subscribe(control)
	runFilters(t, []*AvgFilter{filter}, []*middlewaretest.FakeMiddleware{promedio})

	// no article is above the average, so the only send to results is the end
	results.FailSends(1)
	queue := queues2021.Get("c1")
	promedio.Deliver(average(t, "c1", 10))
	queue.Deliver(countWordsBatch(t, "c1", pair("a", 5)))
	queue.Deliver(countWordsEOF(t, "c1", 1, 1))

	waitForDeleted(t, queue)

	ends := endsQ5(t, results.GetSent())
	if len(ends) != 1 {
		t.Errorf("expected the end of Q5 to be sent after the failure, got %v", ends)
	}
}
