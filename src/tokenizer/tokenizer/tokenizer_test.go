package tokenizer

import (
	"testing"

	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/middleware/middlewaretest"
)

func abstractItemMessage(t *testing.T, clientID string, item inner.AbstractItem) middleware.Message {
	t.Helper()
	msg, err := inner.SerializeAbstractItem(clientID, item)
	if err != nil {
		t.Fatalf("serialize abstract item: %v", err)
	}
	return *msg
}

func TestPublishesOneMessagePerWordWithNumbering(t *testing.T) {
	input := middlewaretest.New()
	output := middlewaretest.New()
	tk := New(input, output)

	item := inner.AbstractItem{
		URL:           "http://example.com/a",
		Language:      "en",
		DateModified:  "2023-01-01",
		Abstract:      "The cat sits with the cat",
		ArticleNumber: 1,
		TotalArticles: 2,
	}
	msg := abstractItemMessage(t, "client-1", item)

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
		if w.URL != item.URL || w.ArticleNumber != 1 || w.TotalArticles != 2 {
			t.Errorf("word item lost article context: %+v", w)
		}
	}
}

func TestForwardsEOFDownstream(t *testing.T) {
	input := middlewaretest.New()
	output := middlewaretest.New()
	tk := New(input, output)

	msg, err := inner.SerializeAbstractEOF("client-1", 7)
	if err != nil {
		t.Fatalf("serialize eof: %v", err)
	}

	acked := false
	tk.handleMessage(*msg, func() { acked = true }, func() { t.Fatal("nack on EOF") })

	if !acked {
		t.Fatal("EOF was not acked")
	}

	sent := middlewaretest.WaitForSent(t, output, 1)
	clientID, items, isEOF, err := inner.DeserializeWordsBatch(&sent[0].Msg)
	if err != nil {
		t.Fatalf("deserialize forwarded EOF: %v", err)
	}
	if clientID != "client-1" || !isEOF || len(items) != 0 {
		t.Errorf("forwarded message = (%q, %v, %d items), want (client-1, true, 0 items)", clientID, isEOF, len(items))
	}
}

func TestNacksWhenPublishingFails(t *testing.T) {
	input := middlewaretest.New()
	output := middlewaretest.New()
	output.FailSends(1)
	tk := New(input, output)

	item := inner.AbstractItem{
		URL:           "http://example.com/a",
		Language:      "en",
		DateModified:  "2023-01-01",
		Abstract:      "cat dog",
		ArticleNumber: 1,
		TotalArticles: 1,
	}
	msg := abstractItemMessage(t, "client-1", item)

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
