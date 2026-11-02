package tokenizer

import (
	"testing"

	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/middleware/middlewaretest"
	"tp-wikimedia/common/model"
)

func parsedArticleMessage(t *testing.T, clientID string, article model.Article) middleware.Message {
	t.Helper()
	msg, err := inner.SerializeParsedArticle(clientID, article)
	if err != nil {
		t.Fatalf("serialize parsed article: %v", err)
	}
	return *msg
}

func TestPublishesOneWordsBatchPerArticle(t *testing.T) {
	input := middlewaretest.New()
	output := middlewaretest.New()
	tk := New(input, output)

	article := model.Article{
		URL:          "http://example.com/a",
		DateModified: "2023-01-01",
		Language:     "en",
		Abstract:     "The cat sits with the cat",
	}
	msg := parsedArticleMessage(t, "client-1", article)

	acked, nacked := false, false
	tk.handleMessage(msg, func() { acked = true }, func() { nacked = true })

	if !acked || nacked {
		t.Fatalf("ack = %v, nack = %v, want ack only", acked, nacked)
	}

	sent := middlewaretest.WaitForSent(t, output, 1)

	gotClient, items, isEOF, err := inner.DeserializeWordsBatch(&sent[0].Msg)
	if err != nil {
		t.Fatalf("deserialize words batch: %v", err)
	}
	if gotClient != "client-1" || isEOF {
		t.Errorf("client = %q, isEOF = %v, want client-1, false", gotClient, isEOF)
	}
	if len(items) != 1 {
		t.Fatalf("items = %d, want 1", len(items))
	}
	item := items[0]
	if item.URL != article.URL || item.Language != "en" || item.DateModified != article.DateModified {
		t.Errorf("tokenized article lost context: %+v", item)
	}
	wantWords := []string{"cat", "sits"}
	if len(item.Words) != len(wantWords) {
		t.Fatalf("words = %v, want %v", item.Words, wantWords)
	}
	for i, want := range wantWords {
		if item.Words[i] != want {
			t.Errorf("words[%d] = %q, want %q (all: %v)", i, item.Words[i], want, item.Words)
		}
	}
}

func TestPublishesOneBatchPerArticleAcrossClients(t *testing.T) {
	input := middlewaretest.New()
	output := middlewaretest.New()
	tk := New(input, output)

	article := func(url string) model.Article {
		return model.Article{URL: url, Language: "en", Abstract: "cat"}
	}

	tk.handleMessage(parsedArticleMessage(t, "client-1", article("http://example.com/a")),
		func() {}, func() { t.Fatal("nack on first article") })
	tk.handleMessage(parsedArticleMessage(t, "client-1", article("http://example.com/b")),
		func() {}, func() { t.Fatal("nack on second article") })
	tk.handleMessage(parsedArticleMessage(t, "client-2", article("http://example.com/c")),
		func() {}, func() { t.Fatal("nack on other client article") })

	sent := middlewaretest.WaitForSent(t, output, 3)
	for i, s := range sent {
		_, items, _, err := inner.DeserializeWordsBatch(&s.Msg)
		if err != nil {
			t.Fatalf("deserialize sent[%d]: %v", i, err)
		}
		if len(items) != 1 {
			t.Errorf("sent[%d] items = %d, want 1", i, len(items))
		}
	}
}

func TestNacksWhenPublishingFails(t *testing.T) {
	input := middlewaretest.New()
	output := middlewaretest.New()
	output.FailSends(1)
	tk := New(input, output)

	article := model.Article{
		URL:          "http://example.com/a",
		DateModified: "2023-01-01",
		Language:     "en",
		Abstract:     "cat dog",
	}
	msg := parsedArticleMessage(t, "client-1", article)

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
	tk := New(input, output)

	acked := false
	tk.handleMessage(middleware.Message{Body: "not a valid batch"}, func() { acked = true }, func() { t.Fatal("nack on garbage") })

	if !acked {
		t.Fatal("garbage message was not acked")
	}
	if got := len(output.GetSent()); got != 0 {
		t.Errorf("%d messages were sent, want 0", got)
	}
}
