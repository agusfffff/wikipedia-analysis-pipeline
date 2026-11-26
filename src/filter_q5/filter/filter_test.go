package filter

import (
	"path/filepath"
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

func createFilter(t *testing.T, id int, countWordsAmount int, results *middlewaretest.FakeMiddleware) (*AvgFilter, *middlewaretest.FakeMiddleware, *middlewaretest.FakeMiddleware, *middlewaretest.FakeMiddleware) {
	t.Helper()
	input := middlewaretest.New()
	promedio := middlewaretest.New()
	control := middlewaretest.New()
	filter := NewFilter(FilterConfig{
		Id:               id,
		CountWordsAmount: countWordsAmount,
	}, input, promedio, control, results)
	return filter, input, promedio, control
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

func waitForEOFs(t *testing.T, results *middlewaretest.FakeMiddleware, count int) []middlewaretest.Sent {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		sent := results.GetSent()
		if len(eofsQ5(t, sent)) >= count {
			return sent
		}
		if time.Now().After(deadline) {
			t.Fatalf("timeout waiting for %d EOFs in results_q5, got %v", count, eofsQ5(t, sent))
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func runFilters(t *testing.T, filters []*AvgFilter, inputs []*middlewaretest.FakeMiddleware) {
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
		for _, in := range inputs {
			in.StopConsuming()
		}
		wg.Wait()
	})
}

func TestFilterBuffersUntilAverageArrives(t *testing.T) {
	results := middlewaretest.New()
	filter, input, promedio, control := createFilter(t, 1, 1, results)
	control.Subscribe(control)
	runFilters(t, []*AvgFilter{filter}, []*middlewaretest.FakeMiddleware{input})

	// the batches and EOF arrive before the average; they must be buffered and filtered with 10 once it arrives
	input.Deliver(countWordsBatch(t, "c1", pair("a", 5), pair("b", 15), pair("c", 10)))
	input.Deliver(countWordsBatch(t, "c1", pair("d", 30)))
	input.Deliver(countWordsEOF(t, "c1", 1, 2))
	time.Sleep(30 * time.Millisecond)
	if len(results.GetSent()) != 0 {
		t.Fatalf("expected no results before average arrives, got %d", len(results.GetSent()))
	}

	promedio.Deliver(average(t, "c1", 10))

	sent := waitForEOFs(t, results, 1)
	got := resultsQ5(t, sent)
	if len(got) != 2 || got["b"] != 15 || got["d"] != 30 {
		t.Errorf("expected only b and d above the average, got %v", got)
	}
}

func Test2FiltersFinishWhenBatchAndEOFGoToDifferentReplicas(t *testing.T) {
	results := middlewaretest.New()

	filter, input, promedio, control := createFilter(t, 1, 1, results)
	filter2, input2, promedio2, control2 := createFilter(t, 2, 1, results)
	control.Subscribe(control)
	control.Subscribe(control2)
	control2.Subscribe(control)
	control2.Subscribe(control2)
	runFilters(t, []*AvgFilter{filter, filter2}, []*middlewaretest.FakeMiddleware{input, input2})

	promedio.Deliver(average(t, "c1", 10))
	promedio2.Deliver(average(t, "c1", 10))
	time.Sleep(20 * time.Millisecond)
	input.Deliver(countWordsBatch(t, "c1", pair("a", 20)))
	input2.Deliver(countWordsEOF(t, "c1", 1, 1))

	sent := waitForEOFs(t, results, 2)
	got := resultsQ5(t, sent)
	if len(got) != 1 || got["a"] != 20 {
		t.Errorf("expected only a, got %v", got)
	}
}

func TestFilterDoesNotFinishUntilAllBatchesArrive(t *testing.T) {
	results := middlewaretest.New()
	filter, input, promedio, control := createFilter(t, 1, 2, results)
	control.Subscribe(control)
	runFilters(t, []*AvgFilter{filter}, []*middlewaretest.FakeMiddleware{input})

	// both count words sent their EOF but one of the 2 batches is still missing
	promedio.Deliver(average(t, "c1", 10))
	time.Sleep(20 * time.Millisecond)
	input.Deliver(countWordsBatch(t, "c1", pair("a", 20)))
	input.Deliver(countWordsEOF(t, "c1", 1, 1))
	input.Deliver(countWordsEOF(t, "c1", 2, 1))

	middlewaretest.WaitForSent(t, control, 2)
	if len(eofsQ5(t, results.GetSent())) != 0 {
		t.Fatal("expected no EOF before the missing batch arrives")
	}

	input.Deliver(countWordsBatch(t, "c1", pair("b", 30)))
	sent := waitForEOFs(t, results, 1)

	got := resultsQ5(t, sent)
	if len(got) != 2 || got["a"] != 20 || got["b"] != 30 {
		t.Errorf("expected a and b, got %v", got)
	}
}

func Test2FiltersEachSendTheirEOFWithTheBatchesSent(t *testing.T) {
	results := middlewaretest.New()

	filter, input, promedio, control := createFilter(t, 1, 1, results)
	filter2, input2, promedio2, control2 := createFilter(t, 2, 1, results)
	control.Subscribe(control)
	control.Subscribe(control2)
	control2.Subscribe(control)
	control2.Subscribe(control2)
	runFilters(t, []*AvgFilter{filter, filter2}, []*middlewaretest.FakeMiddleware{input, input2})

	promedio.Deliver(average(t, "c1", 10))
	promedio2.Deliver(average(t, "c1", 10))
	time.Sleep(20 * time.Millisecond)
	input.Deliver(countWordsBatch(t, "c1", pair("a", 20)))
	input2.Deliver(countWordsEOF(t, "c1", 1, 1))

	sent := waitForEOFs(t, results, 2)
	eofs := eofsQ5(t, sent)
	if len(eofs) != 2 || len(eofs[1]) != 1 || eofs[1][0] != 1 || len(eofs[2]) != 1 || eofs[2][0] != 0 {
		t.Errorf("expected one EOF per filter, 1 batch from filter 1 and 0 from filter 2, got %v", eofs)
	}
}

func TestFilterRetriesEOFWhenSendFails(t *testing.T) {
	results := middlewaretest.New()
	filter, input, promedio, control := createFilter(t, 1, 1, results)
	control.Subscribe(control)
	runFilters(t, []*AvgFilter{filter}, []*middlewaretest.FakeMiddleware{input})

	// no article is above the average, so the only send to results is the EOF
	results.FailSends(1)
	promedio.Deliver(average(t, "c1", 10))
	time.Sleep(20 * time.Millisecond)
	input.Deliver(countWordsBatch(t, "c1", pair("a", 5)))
	input.Deliver(countWordsEOF(t, "c1", 1, 1))

	sent := waitForEOFs(t, results, 1)
	eofs := eofsQ5(t, sent)
	if len(eofs[1]) != 1 || eofs[1][0] != 0 {
		t.Errorf("expected one EOF with 0 batches after the failure, got %v", eofs)
	}
}

func TestFilterAbortBeforeAverageDropsPendingAndPropagates(t *testing.T) {
	stateDir := t.TempDir()
	t.Setenv("STATE_DIR", stateDir)

	results := middlewaretest.New()
	filter, input, promedio, control := createFilter(t, 1, 1, results)
	control.Subscribe(control)
	runFilters(t, []*AvgFilter{filter}, []*middlewaretest.FakeMiddleware{input})

	// Buffered 2021 batch before average arrives
	input.Deliver(countWordsBatch(t, "c_abort", pair("a", 20)))
	time.Sleep(40 * time.Millisecond)

	// Abort arrives via promedioExchange
	abortMsg, _ := inner.SerializeClientAbort("c_abort")
	promedio.Deliver(*abortMsg)

	sent := middlewaretest.WaitForSent(t, results, 1)
	cid, err := inner.DeserializeClientAbort(&sent[0].Msg)
	if err != nil || cid != "c_abort" {
		t.Fatalf("expected ClientAbort forwarded to results_q5, got cid=%q err=%v", cid, err)
	}

	// Late average or batch must be discarded without recreating files
	promedio.Deliver(average(t, "c_abort", 10))
	input.Deliver(countWordsBatch(t, "c_abort", pair("b", 30)))
	time.Sleep(50 * time.Millisecond)

	if len(results.GetSent()) != 1 {
		t.Fatalf("expected no results emitted after abort, got %d", len(results.GetSent()))
	}
	pendingFiles, _ := filepath.Glob(filepath.Join(stateDir, "filter_q5_1", "pending", "*"))
	stateFiles, _ := filepath.Glob(filepath.Join(stateDir, "filter_q5_1", "*", "state_*.bin"))
	if len(pendingFiles) != 0 || len(stateFiles) != 0 {
		t.Fatalf("expected 0 pending/state files after abort, got pending=%v state=%v", pendingFiles, stateFiles)
	}
}
