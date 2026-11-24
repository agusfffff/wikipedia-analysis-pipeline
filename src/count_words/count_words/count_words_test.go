package count_words

import (
	"testing"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/middleware/middlewaretest"
)

func article(url string, date string, words ...string) inner.TokenizedArticle {
	return inner.TokenizedArticle{URL: url, DateModified: date, Words: words}
}

func wordsBatch(t *testing.T, clientId string, items ...inner.TokenizedArticle) middleware.Message {
	t.Helper()
	msg, err := inner.SerializeWordsBatch(clientId, 1, items, false, 0)
	if err != nil {
		t.Fatal(err)
	}
	return *msg
}

func createCountWords(t *testing.T, id int, queue2020 *middlewaretest.FakeMiddleware, queues2021 *middlewaretest.FakeQueues) *CountWords {
	t.Helper()
	createQueue := func(clientId string) (middleware.Middleware, error) {
		return queues2021.Get(clientId), nil
	}
	return NewCountWords(CountWordsConfig{Id: id}, createQueue, middlewaretest.New(), queue2020)
}

// handle delivers msg and fails unless it was acked
func handle(t *testing.T, countWords *CountWords, msg middleware.Message) {
	t.Helper()
	acked, nacked := false, false
	countWords.handleMessage(msg, func() { acked = true }, func() { nacked = true })
	if !acked || nacked {
		t.Fatalf("ack = %v, nack = %v, want ack only", acked, nacked)
	}
}

// sums2020 decodes every message sent to the 2020 queue as (sum, count)
func sums2020(t *testing.T, queue *middlewaretest.FakeMiddleware) [][2]int64 {
	t.Helper()
	var sums [][2]int64
	for i, sent := range queue.GetSent() {
		_, _, sum, count, _, _, err := inner.DeserializeCountWordsSum(&sent.Msg)
		if err != nil {
			t.Fatalf("2020 sent[%d]: %v", i, err)
		}
		sums = append(sums, [2]int64{sum, count})
	}
	return sums
}

// batches2021 decodes every message sent to a client's 2021 queue
func batches2021(t *testing.T, queue *middlewaretest.FakeMiddleware) [][]inner.CountWordsPair {
	t.Helper()
	var batches [][]inner.CountWordsPair
	for i, sent := range queue.GetSent() {
		_, _, _, pairs, _, _, err := inner.DeserializeCountWordsBatch(&sent.Msg)
		if err != nil {
			t.Fatalf("2021 sent[%d]: %v", i, err)
		}
		batches = append(batches, pairs)
	}
	return batches
}

func TestCountWordsSplitsBatchByYear(t *testing.T) {
	queue2020 := middlewaretest.New()
	queues2021 := middlewaretest.NewQueues()
	countWords := createCountWords(t, 1, queue2020, queues2021)

	handle(t, countWords, wordsBatch(t, "c1",
		article("a", "2019-05-01", "x", "y"),
		article("b", "2020-12-31", "z"),
		article("c", "2021-01-01", "p", "q", "r"),
	))

	sums := sums2020(t, queue2020)
	if len(sums) != 1 || sums[0] != [2]int64{3, 2} {
		t.Errorf("2020 messages = %v, want one with sum 3 and count 2", sums)
	}
	batches := batches2021(t, queues2021.Get("c1"))
	if len(batches) != 1 || len(batches[0]) != 1 || batches[0][0].URL != "c" || batches[0][0].WordCount != 3 {
		t.Errorf("2021 messages = %v, want one with (c, 3)", batches)
	}
}

func TestCountWordsPublishesToBothQueuesEvenWhenOneIsEmpty(t *testing.T) {
	queue2020 := middlewaretest.New()
	queues2021 := middlewaretest.NewQueues()
	countWords := createCountWords(t, 1, queue2020, queues2021)

	handle(t, countWords, wordsBatch(t, "c1", article("a", "2019-05-01", "x")))

	sums := sums2020(t, queue2020)
	if len(sums) != 1 || sums[0] != [2]int64{1, 1} {
		t.Errorf("2020 messages = %v, want one with sum 1 and count 1", sums)
	}
	batches := batches2021(t, queues2021.Get("c1"))
	if len(batches) != 1 || len(batches[0]) != 0 {
		t.Errorf("2021 messages = %v, want one empty batch", batches)
	}
}

func TestCountWordsSkipsArticlesWithInvalidDate(t *testing.T) {
	queue2020 := middlewaretest.New()
	queues2021 := middlewaretest.NewQueues()
	countWords := createCountWords(t, 1, queue2020, queues2021)

	handle(t, countWords, wordsBatch(t, "c1", article("a", "not a date", "x", "y")))

	sums := sums2020(t, queue2020)
	if len(sums) != 1 || sums[0] != [2]int64{0, 0} {
		t.Errorf("2020 messages = %v, want one with sum 0 and count 0", sums)
	}
	batches := batches2021(t, queues2021.Get("c1"))
	if len(batches) != 1 || len(batches[0]) != 0 {
		t.Errorf("2021 messages = %v, want one empty batch", batches)
	}
}

func TestCountWordsDropsEOF(t *testing.T) {
	queue2020 := middlewaretest.New()
	queues2021 := middlewaretest.NewQueues()
	countWords := createCountWords(t, 1, queue2020, queues2021)
	eof, err := inner.SerializeWordsBatch("c1", 1, nil, true, 1)
	if err != nil {
		t.Fatal(err)
	}

	handle(t, countWords, *eof)

	if got := len(queue2020.GetSent()) + len(queues2021.Get("c1").GetSent()); got != 0 {
		t.Errorf("%d messages were sent, want 0", got)
	}
}
