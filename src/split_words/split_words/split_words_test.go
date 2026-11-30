package split_words

import (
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

func createSplitWords(partitionsR int) (*SplitWords, *middlewaretest.FakeMiddleware) {
	splitExchange := middlewaretest.New()
	sw := NewSplitWords(SplitWordsConfig{
		Id:                 1,
		PartitionsR:        partitionsR,
		SplitWordsPrefix:   "q3",
		SplitWordsExchange: "split_words",
	}, middlewaretest.New(), splitExchange)
	return sw, splitExchange
}

// delivers msg and fails unless it was acked
func handle(t *testing.T, sw *SplitWords, msg middleware.Message) {
	t.Helper()
	acked, nacked := false, false
	sw.handleMessage(msg, func() { acked = true }, func() { nacked = true })
	if !acked || nacked {
		t.Fatalf("ack = %v, nack = %v, want ack only", acked, nacked)
	}
}

// pairsByPartition decodes every sent batch: partition key -> pairs
func pairsByPartition(t *testing.T, sent []middlewaretest.Sent) map[string][]inner.WordLanguagesPair {
	t.Helper()
	result := make(map[string][]inner.WordLanguagesPair)
	for i := range sent {
		_, _, pairs, _, _, err := inner.DeserializeSplitWordsBatch(&sent[i].Msg)
		if err != nil {
			t.Fatalf("sent[%d]: %v", i, err)
		}
		if _, repeated := result[sent[i].Key]; repeated {
			t.Fatalf("partition %s received more than one batch", sent[i].Key)
		}
		result[sent[i].Key] = pairs
	}
	return result
}

func TestSplitWordsGroupsLanguagesByWord(t *testing.T) {
	sw, splitExchange := createSplitWords(1)

	handle(t, sw, wordsBatch(t, "c1",
		tokenizedArticle("a1", "en", "paris", "cloud"),
		tokenizedArticle("a2", "fr", "paris", "soleil"),
	))

	pairs := pairsByPartition(t, splitExchange.GetSent())["q3_0"]
	want := []inner.WordLanguagesPair{
		{Word: "cloud", Languages: []string{"en"}},
		{Word: "paris", Languages: []string{"en", "fr"}},
		{Word: "soleil", Languages: []string{"fr"}},
	}
	if len(pairs) != len(want) {
		t.Fatalf("pairs = %v, want %v", pairs, want)
	}
	for i := range want {
		if pairs[i].Word != want[i].Word || len(pairs[i].Languages) != len(want[i].Languages) {
			t.Fatalf("pairs = %v, want %v", pairs, want)
		}
		for j := range want[i].Languages {
			if pairs[i].Languages[j] != want[i].Languages[j] {
				t.Fatalf("pairs = %v, want %v", pairs, want)
			}
		}
	}
}

func TestSplitWordsPublishesOneBatchToEveryPartition(t *testing.T) {
	sw, splitExchange := createSplitWords(3)

	handle(t, sw, wordsBatch(t, "c1", tokenizedArticle("a1", "en", "hello")))

	byPartition := pairsByPartition(t, splitExchange.GetSent())
	if len(byPartition) != 3 {
		t.Fatalf("batches sent to %d partitions, want 3: %v", len(byPartition), byPartition)
	}
	total := 0
	for _, key := range []string{"q3_0", "q3_1", "q3_2"} {
		pairs, ok := byPartition[key]
		if !ok {
			t.Fatalf("partition %s received no batch", key)
		}
		total += len(pairs)
	}
	if total != 1 {
		t.Errorf("total pairs = %d, want 1 (only hello)", total)
	}
}

func TestSplitWordsPublishesEmptyBatchesWhenInputHasNoWords(t *testing.T) {
	sw, splitExchange := createSplitWords(2)

	handle(t, sw, wordsBatch(t, "c1", tokenizedArticle("a1", "en"), tokenizedArticle("a2", "de", "hallo")))

	byPartition := pairsByPartition(t, splitExchange.GetSent())
	if len(byPartition) != 2 {
		t.Fatalf("batches sent to %d partitions, want 2: %v", len(byPartition), byPartition)
	}
	for key, pairs := range byPartition {
		if len(pairs) != 0 {
			t.Errorf("partition %s got %v, want an empty batch", key, pairs)
		}
	}
}

func TestSplitWordsDropsEOF(t *testing.T) {
	sw, splitExchange := createSplitWords(2)
	eof, err := inner.SerializeWordsBatch("c1", 1, nil, true, 1)
	if err != nil {
		t.Fatal(err)
	}

	handle(t, sw, *eof)

	if got := len(splitExchange.GetSent()); got != 0 {
		t.Errorf("%d messages were sent, want 0", got)
	}
}

func TestSplitWordsForwardsAbortToEveryPartition(t *testing.T) {
	sw, splitExchange := createSplitWords(2)
	abort, err := inner.SerializeClientAbort("c1")
	if err != nil {
		t.Fatal(err)
	}

	handle(t, sw, *abort)

	sent := splitExchange.GetSent()
	if len(sent) != 2 || sent[0].Key != "q3_0" || sent[1].Key != "q3_1" {
		t.Fatalf("sent = %v, want the abort to q3_0 and q3_1", sent)
	}
	if inner.MessageType(&sent[0].Msg) != inner.MsgClientAbort {
		t.Errorf("forwarded message type = %v, want ClientAbort", inner.MessageType(&sent[0].Msg))
	}
}
