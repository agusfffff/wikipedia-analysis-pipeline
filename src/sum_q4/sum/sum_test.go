package sum

import (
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

func createSum(top20Amount int) (*Sum, *middlewaretest.FakeMiddleware) {
	top20 := middlewaretest.New()
	sum := NewSum(SumConfig{
		Id:          1,
		Top20Amount: top20Amount,
		Top20Prefix: "top20",
	}, middlewaretest.New(), top20)
	return sum, top20
}

// handle delivers msg and fails unless it was acked
func handle(t *testing.T, sum *Sum, msg middleware.Message) {
	t.Helper()
	acked, nacked := false, false
	sum.handleMessage(msg, func() { acked = true }, func() { nacked = true })
	if !acked || nacked {
		t.Fatalf("ack = %v, nack = %v, want ack only", acked, nacked)
	}
}

// countsByPartition decodes every sent batch: partition key -> word -> count
func countsByPartition(t *testing.T, sent []middlewaretest.Sent) map[string]map[string]uint32 {
	t.Helper()
	result := make(map[string]map[string]uint32)
	for i := range sent {
		_, _, items, _, _, err := inner.DeserializeSumQ4Batch(&sent[i].Msg)
		if err != nil {
			t.Fatalf("sent[%d]: %v", i, err)
		}
		if _, repeated := result[sent[i].Key]; repeated {
			t.Fatalf("partition %s received more than one batch", sent[i].Key)
		}
		counts := make(map[string]uint32)
		for _, item := range items {
			counts[item.Word] += item.Count
		}
		result[sent[i].Key] = counts
	}
	return result
}

func TestSumCountsInHowManyArticlesEachWordIs(t *testing.T) {
	sum, top20 := createSum(1)

	handle(t, sum, wordsBatch(t, "c1", article("a", "x", "y"), article("b", "x")))

	got := countsByPartition(t, top20.GetSent())["top20_1"]
	if len(got) != 2 || got["x"] != 2 || got["y"] != 1 {
		t.Errorf("expected x in 2 articles and y in 1, got %v", got)
	}
}

func TestSumPublishesOneBatchToEveryPartition(t *testing.T) {
	sum, top20 := createSum(3)

	handle(t, sum, wordsBatch(t, "c1", article("a", "x")))

	byPartition := countsByPartition(t, top20.GetSent())
	if len(byPartition) != 3 {
		t.Fatalf("batches sent to %d partitions, want 3: %v", len(byPartition), byPartition)
	}
	total := 0
	for _, key := range []string{"top20_1", "top20_2", "top20_3"} {
		counts, ok := byPartition[key]
		if !ok {
			t.Fatalf("partition %s received no batch", key)
		}
		total += len(counts)
	}
	if total != 1 {
		t.Errorf("total words = %d, want 1 (only x)", total)
	}
}

func TestSumPublishesEmptyBatchesWhenInputHasNoWords(t *testing.T) {
	sum, top20 := createSum(2)

	handle(t, sum, wordsBatch(t, "c1", article("a")))

	byPartition := countsByPartition(t, top20.GetSent())
	if len(byPartition) != 2 {
		t.Fatalf("batches sent to %d partitions, want 2: %v", len(byPartition), byPartition)
	}
	for key, counts := range byPartition {
		if len(counts) != 0 {
			t.Errorf("partition %s got %v, want an empty batch", key, counts)
		}
	}
}

func TestSumDropsEOF(t *testing.T) {
	sum, top20 := createSum(2)
	eof, err := inner.SerializeWordsBatch("c1", 1, nil, true, 1)
	if err != nil {
		t.Fatal(err)
	}

	handle(t, sum, *eof)

	if got := len(top20.GetSent()); got != 0 {
		t.Errorf("%d messages were sent, want 0", got)
	}
}

func TestSumForwardsAbortToEveryPartition(t *testing.T) {
	sum, top20 := createSum(2)
	abort, err := inner.SerializeClientAbort("c1")
	if err != nil {
		t.Fatal(err)
	}

	handle(t, sum, *abort)

	sent := top20.GetSent()
	if len(sent) != 2 || sent[0].Key != "top20_1" || sent[1].Key != "top20_2" {
		t.Fatalf("sent = %v, want the abort to top20_1 and top20_2", sent)
	}
	if inner.MessageType(&sent[0].Msg) != inner.MsgClientAbort {
		t.Errorf("forwarded message type = %v, want ClientAbort", inner.MessageType(&sent[0].Msg))
	}
}
