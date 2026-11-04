package sum

import (
	"sync"
	"testing"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/middleware/middlewaretest"
)

func article(url string, words ...string) inner.TokenizedArticle {
	return inner.TokenizedArticle{URL: url, DateModified: "2020-01-01", Words: words}
}

func wordsBatch(t *testing.T, clientId string, items ...inner.TokenizedArticle) middleware.Message {
	t.Helper()
	msg, err := inner.SerializeWordsBatch(clientId, 1, items, false, 0)
	if err != nil {
		t.Fatal(err)
	}
	return *msg
}

func wordsEOF(t *testing.T, clientId string, expected uint32) middleware.Message {
	t.Helper()
	msg, err := inner.SerializeWordsBatch(clientId, 1, nil, true, expected)
	if err != nil {
		t.Fatal(err)
	}
	return *msg
}

func createSum(t *testing.T, id int, tokenizerAmount int, top20Amount int, top20 *middlewaretest.FakeMiddleware) (*Sum, *middlewaretest.FakeMiddleware, *middlewaretest.FakeMiddleware) {
	t.Helper()
	input := middlewaretest.New()
	control := middlewaretest.New()
	sum := NewSum(SumConfig{
		Id:              id,
		TokenizerAmount: tokenizerAmount,
		Top20Amount:     top20Amount,
		Top20Prefix:     "top20",
	}, input, control, top20)
	return sum, input, control
}

func runSums(t *testing.T, sums []*Sum, inputs []*middlewaretest.FakeMiddleware) {
	t.Helper()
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
}

// word -> count of every data message sent, adding up all partitions
func wordCounts(t *testing.T, sent []middlewaretest.Sent) map[string]uint32 {
	t.Helper()
	counts := map[string]uint32{}
	for i := range sent {
		_, _, items, isEOF, _, err := inner.DeserializeSumQ4Batch(&sent[i].Msg)
		if err != nil {
			t.Fatalf("sent[%d]: %v", i, err)
		}
		if isEOF {
			continue
		}
		for _, item := range items {
			counts[item.Word] += item.Count
		}
	}
	return counts
}

// partition key -> replica id -> expected of the EOF that replica sent to that partition
func eofs(t *testing.T, sent []middlewaretest.Sent) map[string]map[int]uint32 {
	t.Helper()
	got := map[string]map[int]uint32{}
	for i := range sent {
		_, origin, _, isEOF, expected, err := inner.DeserializeSumQ4Batch(&sent[i].Msg)
		if err != nil {
			t.Fatalf("sent[%d]: %v", i, err)
		}
		if !isEOF {
			continue
		}
		if got[sent[i].Key] == nil {
			got[sent[i].Key] = map[int]uint32{}
		}
		got[sent[i].Key][origin] = expected
	}
	return got
}

func TestSumCountsInHowManyArticlesEachWordIs(t *testing.T) {
	top20 := middlewaretest.New()
	sum, input, control := createSum(t, 1, 1, 1, top20)
	control.Subscribe(control)
	runSums(t, []*Sum{sum}, []*middlewaretest.FakeMiddleware{input})

	input.Deliver(wordsBatch(t, "c1", article("a", "x", "y"), article("b", "x")))
	input.Deliver(wordsEOF(t, "c1", 1))

	// 1 data message + the EOF to the only partition
	sent := middlewaretest.WaitForSent(t, top20, 2)
	got := wordCounts(t, sent)
	if len(got) != 2 || got["x"] != 2 || got["y"] != 1 {
		t.Errorf("expected x in 2 articles and y in 1, got %v", got)
	}
	if sent[0].Key != "top20_1" {
		t.Errorf("expected key top20_1, got %s", sent[0].Key)
	}
}

func TestSumSendsEOFToPartitionsWithoutWords(t *testing.T) {
	top20 := middlewaretest.New()
	sum, input, control := createSum(t, 1, 1, 3, top20)
	control.Subscribe(control)
	runSums(t, []*Sum{sum}, []*middlewaretest.FakeMiddleware{input})

	// a single word goes to a single partition
	input.Deliver(wordsBatch(t, "c1", article("a", "x")))
	input.Deliver(wordsEOF(t, "c1", 1))

	// 1 data message + one EOF per partition
	sent := middlewaretest.WaitForSent(t, top20, 4)
	got := eofs(t, sent)
	if len(got) != 3 {
		t.Fatalf("expected an EOF in each of the 3 partitions, got %v", got)
	}
	var total uint32
	for _, byReplica := range got {
		total += byReplica[1]
	}
	if total != 1 {
		t.Errorf("expected the EOFs to add up to the 1 batch sent, got %v", got)
	}
}

func TestSumCountsBatchWithoutWords(t *testing.T) {
	top20 := middlewaretest.New()
	sum, input, control := createSum(t, 1, 1, 1, top20)
	control.Subscribe(control)
	runSums(t, []*Sum{sum}, []*middlewaretest.FakeMiddleware{input})

	input.Deliver(wordsBatch(t, "c1", article("a")))
	input.Deliver(wordsEOF(t, "c1", 1))

	sent := middlewaretest.WaitForSent(t, top20, 1)
	got := eofs(t, sent)
	if len(got) != 1 || got["top20_1"][1] != 0 {
		t.Errorf("expected the EOF with expected 0 once the empty batch was counted, got %v", got)
	}
}

func Test2SumsFinishWhenBatchAndEOFGoToDifferentReplicas(t *testing.T) {
	top20 := middlewaretest.New()
	sum, input, control := createSum(t, 1, 1, 1, top20)
	sum2, input2, control2 := createSum(t, 2, 1, 1, top20)
	control.Subscribe(control)
	control.Subscribe(control2)
	control2.Subscribe(control)
	control2.Subscribe(control2)
	runSums(t, []*Sum{sum, sum2}, []*middlewaretest.FakeMiddleware{input, input2})

	input.Deliver(wordsBatch(t, "c1", article("a", "x")))
	input2.Deliver(wordsEOF(t, "c1", 1))

	// 1 data message + the EOF of each replica
	sent := middlewaretest.WaitForSent(t, top20, 3)
	got := eofs(t, sent)["top20_1"]
	if len(got) != 2 || got[1] != 1 || got[2] != 0 {
		t.Errorf("expected EOF of replica 1 with expected 1 and of replica 2 with expected 0, got %v", got)
	}
}
