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

func TestPropagatesParsedEOF(t *testing.T) {
	input := middlewaretest.New()
	output := middlewaretest.New()
	tk := New(1, input, output)

	msg, err := inner.SerializeParsedEOF("client-1", 7, 3, 2, 42)
	if err != nil {
		t.Fatalf("serialize parsed EOF: %v", err)
	}

	acked, nacked := false, false
	tk.handleMessage(*msg, func() { acked = true }, func() { nacked = true })

	if !acked || nacked {
		t.Fatalf("ack = %v, nack = %v, want ack only", acked, nacked)
	}

	sent := middlewaretest.WaitForSent(t, output, 1)
	clientID, origin, items, isEOF, expected, err := inner.DeserializeWordsBatch(&sent[0].Msg)
	if err != nil {
		t.Fatalf("deserialize words batch: %v", err)
	}
	if clientID != "client-1" || !isEOF {
		t.Errorf("client = %q, isEOF = %v, want client-1, true", clientID, isEOF)
	}
	if origin != 7 {
		t.Errorf("origin = %d, want 7 (the parser replica id)", origin)
	}
	if expected != 42 {
		t.Errorf("expected = %d, want 42 (the parser's abstract batch count)", expected)
	}
	if len(items) != 0 {
		t.Errorf("items = %d, want 0", len(items))
	}
}

func TestIgnoresLegacyBatchEOF(t *testing.T) {
	input := middlewaretest.New()
	output := middlewaretest.New()
	tk := New(1, input, output)

	msg, err := inner.SerializeParsedArticlesBatch("client-1", nil, true)
	if err != nil {
		t.Fatalf("serialize parsed articles batch: %v", err)
	}

	acked, nacked := false, false
	tk.handleMessage(*msg, func() { acked = true }, func() { nacked = true })

	if !acked || nacked {
		t.Fatalf("ack = %v, nack = %v, want ack only", acked, nacked)
	}
	if got := len(output.GetSent()); got != 0 {
		t.Errorf("%d messages were sent, want 0", got)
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

func TestAcksAndDropsUndecodableParsedEOF(t *testing.T) {
	input := middlewaretest.New()
	output := middlewaretest.New()
	tk := New(1, input, output)

	truncated := middleware.Message{Body: string([]byte{inner.MsgParsedEOF, 0xff})}
	acked := false
	tk.handleMessage(truncated, func() { acked = true }, func() { t.Fatal("nack on undecodable ParsedEOF") })

	if !acked {
		t.Fatal("undecodable ParsedEOF was not acked")
	}
	if got := len(output.GetSent()); got != 0 {
		t.Errorf("%d messages were sent, want 0", got)
	}
}

func TestPropagatesParserOriginAndSeqNum(t *testing.T) {
	input := middlewaretest.New()
	output := middlewaretest.New()
	tk := New(7, input, output)

	inMsg, err := inner.SerializeParsedArticlesBatchWithSeq("c1", 2, 91, []model.Article{
		{URL: "https://en.wikipedia.org/wiki/Go", Language: "en", Abstract: "Go is fast"},
	}, false)
	if err != nil {
		t.Fatalf("SerializeParsedArticlesBatchWithSeq failed: %v", err)
	}

	acked := false
	tk.handleMessage(*inMsg, func() { acked = true }, func() { t.Fatal("unexpected nack") })
	if !acked {
		t.Fatal("expected ack")
	}

	sent := output.GetSent()
	if len(sent) != 1 {
		t.Fatalf("sent = %d, want 1", len(sent))
	}
	cid, origin, seqNum, items, isEOF, _, err := inner.DeserializeWordsBatchWithSeq(&sent[0].Msg)
	if err != nil || cid != "c1" || origin != 2 || seqNum != 91 || isEOF || len(items) != 1 {
		t.Fatalf("got (%q, origin=%d, seq=%d, eof=%v, items=%d, err=%v)", cid, origin, seqNum, isEOF, len(items), err)
	}
}
