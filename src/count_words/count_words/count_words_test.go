package count_words

import (
	"sync"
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

func wordsEOF(t *testing.T, clientId string, expected uint32) middleware.Message {
	t.Helper()
	msg, err := inner.SerializeWordsBatch(clientId, 1, nil, true, expected)
	if err != nil {
		t.Fatal(err)
	}
	return *msg
}

func createCountWords(t *testing.T, id int, tokenizerAmount int, queue2020 *middlewaretest.FakeMiddleware, queues2021 *middlewaretest.FakeQueues) (*CountWords, *middlewaretest.FakeMiddleware, *middlewaretest.FakeMiddleware) {
	t.Helper()
	createQueue := func(clientId string) (middleware.Middleware, error) {
		return queues2021.Get(clientId), nil
	}
	input := middlewaretest.New()
	control := middlewaretest.New()
	countWords := NewCountWords(CountWordsConfig{
		Id:              id,
		TokenizerAmount: tokenizerAmount,
	}, createQueue, input, control, queue2020)
	return countWords, input, control
}

// expected of the EOF that each replica sent to the 2020 queue by replica id
func eofs2020(t *testing.T, sent []middlewaretest.Sent) map[int]uint32 {
	t.Helper()
	eofs := map[int]uint32{}
	for i := range sent {
		_, origin, _, _, isEOF, expected, err := inner.DeserializeCountWordsSum(&sent[i].Msg)
		if err != nil {
			t.Fatalf("sent[%d]: %v", i, err)
		}
		if isEOF {
			eofs[origin] = expected
		}
	}
	return eofs
}

// expected of the EOF that each replica sent to the 2021 queue by replica id
func eofs2021(t *testing.T, sent []middlewaretest.Sent) map[int]uint32 {
	t.Helper()
	eofs := map[int]uint32{}
	for i := range sent {
		_, origin, _, _, isEOF, expected, err := inner.DeserializeCountWordsBatch(&sent[i].Msg)
		if err != nil {
			t.Fatalf("sent[%d]: %v", i, err)
		}
		if isEOF {
			eofs[origin] = expected
		}
	}
	return eofs
}

func Test2CountWordsSendEOFWhenOneRecvIt(t *testing.T) {
	queue2020 := middlewaretest.New()
	queues2021 := middlewaretest.NewQueues()

	countWords, input, control := createCountWords(t, 1, 1, queue2020, queues2021)
	countWords2, input2, control2 := createCountWords(t, 2, 1, queue2020, queues2021)
	control.Subscribe(control)
	control.Subscribe(control2)
	control2.Subscribe(control)
	control2.Subscribe(control2)

	var wg sync.WaitGroup
	for _, c := range []*CountWords{countWords, countWords2} {
		wg.Add(1)
		go func(c *CountWords) {
			defer wg.Done()
			if err := c.Run(); err != nil {
				t.Errorf("run: %v", err)
			}
		}(c)
	}

	t.Cleanup(func() {
		input.StopConsuming()
		input2.StopConsuming()
		wg.Wait()
	})

	input.Deliver(wordsBatch(t, "c1", article("a", "2019-01-01", "x", "y"), article("b", "2022-05-01", "x")))
	input2.Deliver(wordsBatch(t, "c1", article("c", "2020-12-31", "x", "y", "z")))
	input.Deliver(wordsEOF(t, "c1", 2))

	// 2 batches + EOF per replica in 2020, 1 batch + EOF per replica in 2021
	sent2020 := middlewaretest.WaitForSent(t, queue2020, 4)
	sent2021 := middlewaretest.WaitForSent(t, queues2021.Get("c1"), 3)

	got2020 := eofs2020(t, sent2020)
	if len(got2020) != 2 || got2020[1] != 1 || got2020[2] != 1 {
		t.Errorf("2020: expected one EOF per replica with expected 1, got %v", got2020)
	}

	got2021 := eofs2021(t, sent2021)
	if len(got2021) != 2 || got2021[1] != 1 || got2021[2] != 0 {
		t.Errorf("2021: expected EOF of replica 1 with expected 1 and of replica 2 with expected 0, got %v", got2021)
	}
}

func TestCountWordsWaitsAfterEOF(t *testing.T) {
	queue2020 := middlewaretest.New()
	queues2021 := middlewaretest.NewQueues()

	countWords, input, control := createCountWords(t, 1, 1, queue2020, queues2021)
	countWords2, input2, control2 := createCountWords(t, 2, 1, queue2020, queues2021)
	control.Subscribe(control)
	control.Subscribe(control2)
	control2.Subscribe(control)
	control2.Subscribe(control2)

	var wg sync.WaitGroup
	for _, c := range []*CountWords{countWords, countWords2} {
		wg.Add(1)
		go func(c *CountWords) {
			defer wg.Done()
			if err := c.Run(); err != nil {
				t.Errorf("run: %v", err)
			}
		}(c)
	}

	t.Cleanup(func() {
		input.StopConsuming()
		input2.StopConsuming()
		wg.Wait()
	})

	input.Deliver(wordsEOF(t, "c1", 1))
	middlewaretest.WaitForSent(t, control2, 1)
	if sent := queue2020.GetSent(); len(sent) != 0 {
		t.Fatalf("expected no EOF before the batch arrives, got %d messages", len(sent))
	}

	input2.Deliver(wordsBatch(t, "c1", article("a", "2018-03-03", "x", "y")))

	sent2020 := middlewaretest.WaitForSent(t, queue2020, 3)
	got := eofs2020(t, sent2020)
	if len(got) != 2 || got[1] != 0 || got[2] != 1 {
		t.Errorf("expected EOF of replica 1 with expected 0 and of replica 2 with expected 1, got %v", got)
	}
}

func TestCountWordsRequeueEOFCountedOnce(t *testing.T) {
	queue2020 := middlewaretest.New()
	queues2021 := middlewaretest.NewQueues()
	countWords, input, control := createCountWords(t, 1, 1, queue2020, queues2021)
	control.Subscribe(control)
	control.FailSends(1)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := countWords.Run(); err != nil {
			t.Errorf("run: %v", err)
		}
	}()

	t.Cleanup(func() {
		input.StopConsuming()
		wg.Wait()
	})

	input.Deliver(wordsBatch(t, "c1", article("a", "2018-03-03", "x")))
	input.Deliver(wordsEOF(t, "c1", 1))

	sent2020 := middlewaretest.WaitForSent(t, queue2020, 2)
	got := eofs2020(t, sent2020)
	if len(got) != 1 || got[1] != 1 {
		t.Errorf("expected one EOF of replica 1 with expected 1, got %v", got)
	}
}
