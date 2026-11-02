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

func TestPublishesOneMessagePerWordWithNumbering(t *testing.T) {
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

	sent := middlewaretest.WaitForSent(t, output, 2)
	first := sent[0].Msg
	second := sent[1].Msg

	_, word1, err := inner.DeserializeWordItem(&first)
	if err != nil {
		t.Fatalf("deserialize first word item: %v", err)
	}
	_, word2, err := inner.DeserializeWordItem(&second)
	if err != nil {
		t.Fatalf("deserialize second word item: %v", err)
	}

	if word1.Word != "cat" || word2.Word != "sits" {
		t.Errorf("words = (%q, %q), want (cat, sits)", word1.Word, word2.Word)
	}
	if word1.WordNumber != 1 || word1.TotalWords != 2 || word2.WordNumber != 2 {
		t.Errorf("numbering = (%d/%d, %d), want (1/2, 2)", word1.WordNumber, word1.TotalWords, word2.WordNumber)
	}
	for _, w := range []inner.WordItem{word1, word2} {
		if w.URL != article.URL || w.ArticleNumber != 1 || w.TotalArticles != 0 {
			t.Errorf("word item lost article context: %+v", w)
		}
	}
}

func TestAssignsLocalArticleNumbersPerClient(t *testing.T) {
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
	_, first, err := inner.DeserializeWordItem(&sent[0].Msg)
	if err != nil {
		t.Fatalf("deserialize first: %v", err)
	}
	_, second, err := inner.DeserializeWordItem(&sent[1].Msg)
	if err != nil {
		t.Fatalf("deserialize second: %v", err)
	}
	_, other, err := inner.DeserializeWordItem(&sent[2].Msg)
	if err != nil {
		t.Fatalf("deserialize other client: %v", err)
	}

	if first.ArticleNumber != 1 || second.ArticleNumber != 2 {
		t.Errorf("client-1 article numbers = (%d, %d), want (1, 2)", first.ArticleNumber, second.ArticleNumber)
	}
	if other.ArticleNumber != 1 {
		t.Errorf("client-2 article number = %d, want 1", other.ArticleNumber)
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
