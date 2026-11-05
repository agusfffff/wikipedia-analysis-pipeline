package tokenizer

import (
	"testing"

	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/middleware/middlewaretest"
	"tp-wikimedia/common/model"
)

func parsedArticlesBatchMessage(t *testing.T, clientID string, articles ...model.Article) middleware.Message {
	t.Helper()
	msg, err := inner.SerializeParsedArticlesBatch(clientID, articles, false)
	if err != nil {
		t.Fatalf("serialize parsed articles batch: %v", err)
	}
	return *msg
}

func TestPublishesOneWordsBatchPerInputBatch(t *testing.T) {
	input := middlewaretest.New()
	output := middlewaretest.New()
	tk := New(1, input, output)

	articles := []model.Article{
		{URL: "http://example.com/a", DateModified: "2023-01-01", Language: "en", Abstract: "The cat sits with the cat"},
		{URL: "http://example.com/b", DateModified: "2023-01-02", Language: "en", Abstract: "cat dog"},
	}
	msg := parsedArticlesBatchMessage(t, "client-1", articles...)

	acked, nacked := false, false
	tk.handleMessage(msg, func() { acked = true }, func() { nacked = true })

	if !acked || nacked {
		t.Fatalf("ack = %v, nack = %v, want ack only", acked, nacked)
	}

	sent := middlewaretest.WaitForSent(t, output, 1)

	gotClient, _, items, isEOF, _, err := inner.DeserializeWordsBatch(&sent[0].Msg)
	if err != nil {
		t.Fatalf("deserialize words batch: %v", err)
	}
	if gotClient != "client-1" || isEOF {
		t.Errorf("client = %q, isEOF = %v, want client-1, false", gotClient, isEOF)
	}
	if len(items) != 2 {
		t.Fatalf("items = %d, want 2", len(items))
	}
	for i, item := range items {
		if item.URL != articles[i].URL || item.Language != "en" || item.DateModified != articles[i].DateModified {
			t.Errorf("tokenized article[%d] lost context: %+v", i, item)
		}
	}
	wantWords := [][]string{{"cat", "sits"}, {"cat", "dog"}}
	for i, want := range wantWords {
		if len(items[i].Words) != len(want) {
			t.Fatalf("words[%d] = %v, want %v", i, items[i].Words, want)
		}
		for j, w := range want {
			if items[i].Words[j] != w {
				t.Errorf("words[%d][%d] = %q, want %q (all: %v)", i, j, items[i].Words[j], w, items[i].Words)
			}
		}
	}
}

func TestPropagatesEOFBatch(t *testing.T) {
	input := middlewaretest.New()
	output := middlewaretest.New()
	tk := New(1, input, output)

	article := model.Article{URL: "http://example.com/a", Language: "en", Abstract: "cat"}
	msg, err := inner.SerializeParsedArticlesBatch("client-1", []model.Article{article}, true)
	if err != nil {
		t.Fatalf("serialize parsed articles batch: %v", err)
	}

	acked, nacked := false, false
	tk.handleMessage(*msg, func() { acked = true }, func() { nacked = true })

	if !acked || nacked {
		t.Fatalf("ack = %v, nack = %v, want ack only", acked, nacked)
	}

	sent := middlewaretest.WaitForSent(t, output, 1)
	_, _, items, isEOF, _, err := inner.DeserializeWordsBatch(&sent[0].Msg)
	if err != nil {
		t.Fatalf("deserialize words batch: %v", err)
	}
	if !isEOF || len(items) != 1 {
		t.Errorf("isEOF = %v, items = %d, want true, 1", isEOF, len(items))
	}
}

func TestNacksWhenPublishingFails(t *testing.T) {
	input := middlewaretest.New()
	output := middlewaretest.New()
	output.FailSends(1)
	tk := New(1, input, output)

	article := model.Article{
		URL:          "http://example.com/a",
		DateModified: "2023-01-01",
		Language:     "en",
		Abstract:     "cat dog",
	}
	msg := parsedArticlesBatchMessage(t, "client-1", article)

	acked, nacked := false, false
	tk.handleMessage(msg, func() { acked = true }, func() { nacked = true })

	if acked || !nacked {
		t.Fatalf("ack = %v, nack = %v, want nack only", acked, nacked)
	}
	if got := len(output.GetSent()); got != 0 {
		t.Errorf("%d messages were sent, want 0", got)
	}
}

func TestAcksAndDropsUndecodableMessage(t *testing.T) {
	input := middlewaretest.New()
	output := middlewaretest.New()
	tk := New(1, input, output)

	acked := false
	tk.handleMessage(middleware.Message{Body: "not a valid batch"}, func() { acked = true }, func() { t.Fatal("nack on garbage") })

	if !acked {
		t.Fatal("garbage message was not acked")
	}
	if got := len(output.GetSent()); got != 0 {
		t.Errorf("%d messages were sent, want 0", got)
	}
}

func TestForwardsParsedEOFWithParserIDAndCount(t *testing.T) {
	input := middlewaretest.New()
	output := middlewaretest.New()
	tk := New(1, input, output)

	msg, err := inner.SerializeParsedEOF("client-1", 3, 0, 0, 7) // parser 3 sent 7 abstract batches
	if err != nil {
		t.Fatalf("serialize ParsedEOF: %v", err)
	}
	tk.handleMessage(*msg, func() {}, func() { t.Fatal("nack") })

	sent := middlewaretest.WaitForSent(t, output, 1)
	_, origin, _, isEOF, expected, err := inner.DeserializeWordsBatch(&sent[0].Msg)
	if err != nil {
		t.Fatalf("deserialize words batch: %v", err)
	}
	if !isEOF || origin != 3 || expected != 7 {
		t.Errorf("EOF = (isEOF %v, origin %d, expected %d), want (true, 3, 7)", isEOF, origin, expected)
	}
}
