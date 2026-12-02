package count_words

import (
	"slices"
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
	return wordsBatchWithSeq(t, clientId, 0, items...)
}

func wordsBatchWithSeq(t *testing.T, clientId string, seqNum uint32, items ...inner.TokenizedArticle) middleware.Message {
	t.Helper()
	msg, err := inner.SerializeWordsBatchWithSeq(clientId, 1, seqNum, items, false, 0)
	if err != nil {
		t.Fatal(err)
	}
	return *msg
}

func createCountWords(t *testing.T, config CountWordsConfig, queue2020, queue2021 *middlewaretest.FakeMiddleware) *CountWords {
	t.Helper()
	return NewCountWords(config, middlewaretest.New(), queue2020, queue2021)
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

// batches2021 decodes every message sent to the 2021 queue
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

func keys(queue *middlewaretest.FakeMiddleware) []string {
	var got []string
	for _, sent := range queue.GetSent() {
		got = append(got, sent.Key)
	}
	return got
}

func TestCountWordsSplitsBatchByYear(t *testing.T) {
	queue2020, queue2021 := middlewaretest.New(), middlewaretest.New()
	countWords := createCountWords(t, CountWordsConfig{Id: 1}, queue2020, queue2021)

	handle(t, countWords, wordsBatch(t, "c1",
		article("a", "2019-05-01", "x", "y"),
		article("b", "2020-12-31", "z"),
		article("c", "2021-01-01", "p", "q", "r"),
	))

	sums := sums2020(t, queue2020)
	if len(sums) != 1 || sums[0] != [2]int64{3, 2} {
		t.Errorf("2020 messages = %v, want one with sum 3 and count 2", sums)
	}
	batches := batches2021(t, queue2021)
	if len(batches) != 1 || len(batches[0]) != 1 || batches[0][0].URL != "c" || batches[0][0].WordCount != 3 {
		t.Errorf("2021 messages = %v, want one with (c, 3)", batches)
	}
}

func TestCountWordsPublishesToBothQueuesEvenWhenOneIsEmpty(t *testing.T) {
	queue2020, queue2021 := middlewaretest.New(), middlewaretest.New()
	countWords := createCountWords(t, CountWordsConfig{Id: 1}, queue2020, queue2021)

	handle(t, countWords, wordsBatch(t, "c1", article("a", "2019-05-01", "x")))

	sums := sums2020(t, queue2020)
	if len(sums) != 1 || sums[0] != [2]int64{1, 1} {
		t.Errorf("2020 messages = %v, want one with sum 1 and count 1", sums)
	}
	batches := batches2021(t, queue2021)
	if len(batches) != 1 || len(batches[0]) != 0 {
		t.Errorf("2021 messages = %v, want one empty batch", batches)
	}
}

func TestCountWordsSkipsArticlesWithInvalidDate(t *testing.T) {
	queue2020, queue2021 := middlewaretest.New(), middlewaretest.New()
	countWords := createCountWords(t, CountWordsConfig{Id: 1}, queue2020, queue2021)

	handle(t, countWords, wordsBatch(t, "c1", article("a", "not a date", "x", "y")))

	sums := sums2020(t, queue2020)
	if len(sums) != 1 || sums[0] != [2]int64{0, 0} {
		t.Errorf("2020 messages = %v, want one with sum 0 and count 0", sums)
	}
	batches := batches2021(t, queue2021)
	if len(batches) != 1 || len(batches[0]) != 0 {
		t.Errorf("2021 messages = %v, want one empty batch", batches)
	}
}

func TestCountWordsRoutesBatchBySeqNum(t *testing.T) {
	queue2020, queue2021 := middlewaretest.New(), middlewaretest.New()
	countWords := createCountWords(t, CountWordsConfig{Id: 1, SumQ5Quantity: 2, FilterQ5Quantity: 3}, queue2020, queue2021)

	for seq := uint32(1); seq <= 4; seq++ {
		handle(t, countWords, wordsBatchWithSeq(t, "c1", seq, article("a", "2019-05-01", "x")))
	}

	if got, want := keys(queue2020), []string{"1", "2", "1", "2"}; !slices.Equal(got, want) {
		t.Errorf("2020 keys = %v, want %v", got, want)
	}
	if got, want := keys(queue2021), []string{"1", "2", "3", "1"}; !slices.Equal(got, want) {
		t.Errorf("2021 keys = %v, want %v", got, want)
	}
}

func TestCountWordsForwardsAbortToEverySumQ5AndFilterQ5Replica(t *testing.T) {
	queue2020, queue2021 := middlewaretest.New(), middlewaretest.New()
	countWords := createCountWords(t, CountWordsConfig{Id: 1, SumQ5Quantity: 2, FilterQ5Quantity: 3}, queue2020, queue2021)
	abort, err := inner.SerializeClientAbort("c1")
	if err != nil {
		t.Fatal(err)
	}

	handle(t, countWords, *abort)

	if got, want := keys(queue2020), []string{"1", "2"}; !slices.Equal(got, want) {
		t.Errorf("2020 keys = %v, want %v", got, want)
	}
	if got, want := keys(queue2021), []string{"1", "2", "3"}; !slices.Equal(got, want) {
		t.Errorf("2021 keys = %v, want %v", got, want)
	}
}

func TestCountWordsDropsEOF(t *testing.T) {
	queue2020, queue2021 := middlewaretest.New(), middlewaretest.New()
	countWords := createCountWords(t, CountWordsConfig{Id: 1}, queue2020, queue2021)
	eof, err := inner.SerializeWordsBatch("c1", 1, nil, true, 1)
	if err != nil {
		t.Fatal(err)
	}

	handle(t, countWords, *eof)

	if got := len(queue2020.GetSent()) + len(queue2021.GetSent()); got != 0 {
		t.Errorf("%d messages were sent, want 0", got)
	}
}
