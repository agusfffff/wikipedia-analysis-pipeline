package split_words

import (
	"sync"
	"testing"

	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/middleware/middlewaretest"
)

func tokenizedArticle(url, lang string, words ...string) inner.TokenizedArticle {
	return inner.TokenizedArticle{
		URL:          url,
		Language:     lang,
		DateModified: "2020-01-01",
		Words:        words,
	}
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

func createSplitWords(t *testing.T, id int, tokenizerAmount int, partitionsR int, splitExchange *middlewaretest.FakeMiddleware) (*SplitWords, *middlewaretest.FakeMiddleware, *middlewaretest.FakeMiddleware) {
	t.Helper()
	input := middlewaretest.New()
	control := middlewaretest.New()
	sw := NewSplitWords(SplitWordsConfig{
		Id:                 id,
		TokenizerAmount:    tokenizerAmount,
		PartitionsR:        partitionsR,
		SplitWordsPrefix:   "q3",
		SplitWordsExchange: "split_words",
	}, input, control, splitExchange)
	return sw, input, control
}

func runSplitWords(t *testing.T, nodes []*SplitWords, inputs []*middlewaretest.FakeMiddleware) {
	t.Helper()
	var wg sync.WaitGroup
	for _, n := range nodes {
		wg.Add(1)
		go func(s *SplitWords) {
			defer wg.Done()
			if err := s.Run(); err != nil {
				t.Errorf("run: %v", err)
			}
		}(n)
	}

	t.Cleanup(func() {
		for _, input := range inputs {
			input.StopConsuming()
		}
		wg.Wait()
	})
}

// wordPairs extracts all WordLanguagesPairs sent across all partitions
func wordPairs(t *testing.T, sent []middlewaretest.Sent) map[string][]string {
	t.Helper()
	result := make(map[string][]string)
	for i := range sent {
		_, _, pairs, isEOF, _, err := inner.DeserializeSplitWordsBatch(&sent[i].Msg)
		if err != nil {
			t.Fatalf("sent[%d]: %v", i, err)
		}
		if isEOF {
			continue
		}
		for _, pair := range pairs {
			result[pair.Word] = pair.Languages
		}
	}
	return result
}

// eofs extracts the EOF messages sent to each partition: partition key -> replica id -> expected
func eofs(t *testing.T, sent []middlewaretest.Sent) map[string]map[int]uint32 {
	t.Helper()
	got := make(map[string]map[int]uint32)
	for i := range sent {
		_, origin, _, isEOF, expected, err := inner.DeserializeSplitWordsBatch(&sent[i].Msg)
		if err != nil {
			t.Fatalf("sent[%d]: %v", i, err)
		}
		if !isEOF {
			continue
		}
		if got[sent[i].Key] == nil {
			got[sent[i].Key] = make(map[int]uint32)
		}
		got[sent[i].Key][origin] = expected
	}
	return got
}

func TestSplitWordsGroupsLanguagesByWord(t *testing.T) {
	splitExchange := middlewaretest.New()
	sw, input, control := createSplitWords(t, 1, 1, 1, splitExchange)
	control.Subscribe(control)
	runSplitWords(t, []*SplitWords{sw}, []*middlewaretest.FakeMiddleware{input})

	// Article 1 is in English with "paris" and "cloud"
	// Article 2 is in French with "paris" and "soleil"
	input.Deliver(wordsBatch(t, "c1",
		tokenizedArticle("a1", "en", "paris", "cloud"),
		tokenizedArticle("a2", "fr", "paris", "soleil"),
	))
	input.Deliver(wordsEOF(t, "c1", 1))

	// 1 data message + 1 EOF (single partition q3_0)
	sent := middlewaretest.WaitForSent(t, splitExchange, 2)
	pairs := wordPairs(t, sent)

	if len(pairs) != 3 {
		t.Fatalf("expected 3 words, got %d: %v", len(pairs), pairs)
	}

	// "paris" should have both "en" and "fr"
	parisLangs := pairs["paris"]
	if len(parisLangs) != 2 || parisLangs[0] != "en" || parisLangs[1] != "fr" {
		t.Errorf("expected paris to have [en, fr], got %v", parisLangs)
	}

	// "cloud" should have only "en"
	cloudLangs := pairs["cloud"]
	if len(cloudLangs) != 1 || cloudLangs[0] != "en" {
		t.Errorf("expected cloud to have [en], got %v", cloudLangs)
	}

	// "soleil" should have only "fr"
	soleilLangs := pairs["soleil"]
	if len(soleilLangs) != 1 || soleilLangs[0] != "fr" {
		t.Errorf("expected soleil to have [fr], got %v", soleilLangs)
	}

	if sent[0].Key != "q3_0" {
		t.Errorf("expected routing key q3_0, got %s", sent[0].Key)
	}
}

func TestSplitWordsSendsEOFToAllPartitions(t *testing.T) {
	splitExchange := middlewaretest.New()
	// 3 partitions (q3_0, q3_1, q3_2)
	sw, input, control := createSplitWords(t, 1, 1, 3, splitExchange)
	control.Subscribe(control)
	runSplitWords(t, []*SplitWords{sw}, []*middlewaretest.FakeMiddleware{input})

	// Send a word
	input.Deliver(wordsBatch(t, "c1", tokenizedArticle("a1", "en", "hello")))
	input.Deliver(wordsEOF(t, "c1", 1))

	// 1 data message to one partition + 3 EOFs (one per partition) = 4 messages
	sent := middlewaretest.WaitForSent(t, splitExchange, 4)
	gotEOFs := eofs(t, sent)

	if len(gotEOFs) != 3 {
		t.Fatalf("expected an EOF in each of the 3 partitions, got %v", gotEOFs)
	}

	var totalBatchesSent uint32
	for _, byReplica := range gotEOFs {
		totalBatchesSent += byReplica[1]
	}
	if totalBatchesSent != 1 {
		t.Errorf("expected total EOF expected count to be 1, got %d", totalBatchesSent)
	}
}

func TestSplitWordsEmptyBatchCounts(t *testing.T) {
	splitExchange := middlewaretest.New()
	sw, input, control := createSplitWords(t, 1, 1, 1, splitExchange)
	control.Subscribe(control)
	runSplitWords(t, []*SplitWords{sw}, []*middlewaretest.FakeMiddleware{input})

	// Article with no words
	input.Deliver(wordsBatch(t, "c1", tokenizedArticle("a1", "en")))
	input.Deliver(wordsEOF(t, "c1", 1))

	// Only 1 EOF message should be sent, with expected = 0
	sent := middlewaretest.WaitForSent(t, splitExchange, 1)
	gotEOFs := eofs(t, sent)

	if len(gotEOFs) != 1 || gotEOFs["q3_0"][1] != 0 {
		t.Errorf("expected EOF with expected=0 for empty batch, got %v", gotEOFs)
	}
}

func Test2SplitWordsFinishWhenBatchAndEOFGoToDifferentReplicas(t *testing.T) {
	splitExchange := middlewaretest.New()
	sw1, input1, control1 := createSplitWords(t, 1, 1, 1, splitExchange)
	sw2, input2, control2 := createSplitWords(t, 2, 1, 1, splitExchange)

	// Cross-subscribe control exchanges
	control1.Subscribe(control1)
	control1.Subscribe(control2)
	control2.Subscribe(control1)
	control2.Subscribe(control2)

	runSplitWords(t, []*SplitWords{sw1, sw2}, []*middlewaretest.FakeMiddleware{input1, input2})

	// Batch arrives at replica 1, EOF arrives at replica 2
	input1.Deliver(wordsBatch(t, "c1", tokenizedArticle("a1", "en", "data")))
	input2.Deliver(wordsEOF(t, "c1", 1))

	// 1 data message + 2 EOFs (one per replica) = 3 messages
	sent := middlewaretest.WaitForSent(t, splitExchange, 3)
	gotEOFs := eofs(t, sent)["q3_0"]

	if len(gotEOFs) != 2 || gotEOFs[1] != 1 || gotEOFs[2] != 0 {
		t.Errorf("expected replica 1 with expected=1 and replica 2 with expected=0, got %v", gotEOFs)
	}
}

