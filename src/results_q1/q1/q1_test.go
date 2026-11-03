package q1

import (
	"strings"
	"testing"

	"tp-wikimedia/common/messageprotocol/external"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/middleware/middlewaretest"
	"tp-wikimedia/common/model"
)

func startAccumulator(t *testing.T, input middleware.Middleware, output middleware.Middleware) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		_ = New(input, output).Run()
		close(done)
	}()
	t.Cleanup(func() {
		_ = input.StopConsuming()
		<-done
	})
}

func deliverBatch(t *testing.T, input *middlewaretest.FakeMiddleware, clientID string, articles []model.Article) {
	t.Helper()
	msg, err := inner.SerializeParsedArticlesBatch(clientID, articles, false)
	if err != nil {
		t.Fatalf("serializing batch: %v", err)
	}
	input.Deliver(*msg)
}

func deliverEOF(t *testing.T, input *middlewaretest.FakeMiddleware, clientID string) {
	t.Helper()
	msg, err := inner.SerializeParsedArticlesBatch(clientID, nil, true)
	if err != nil {
		t.Fatalf("serializing EOF: %v", err)
	}
	input.Deliver(*msg)
}

type decodedResult struct {
	clientID string
	queryID  model.QueryID
	isEnd    bool
	payload  string
}

func decodeQueryResults(t *testing.T, sent []middlewaretest.Sent) []decodedResult {
	t.Helper()
	results := make([]decodedResult, 0, len(sent))
	for _, s := range sent {
		clientID, queryID, isEnd, payload, err := inner.DeserializeQueryResult(&s.Msg)
		if err != nil {
			t.Fatalf("deserializing query result: %v", err)
		}
		results = append(results, decodedResult{clientID, queryID, isEnd, payload})
	}
	return results
}

func decodeQ1Payload(t *testing.T, payload string) *model.Q1Result {
	t.Helper()
	sr := strings.NewReader(payload)
	mt, err := external.ReadMsgType(sr)
	if err != nil {
		t.Fatalf("reading payload msg type: %v", err)
	}
	if mt != external.MsgResultQ1 {
		t.Fatalf("payload msg type = %v, want MsgResultQ1", mt)
	}
	got, err := external.ReadResultQ1(sr)
	if err != nil {
		t.Fatalf("decoding Q1 payload: %v", err)
	}
	return got
}

func TestBindingKeysFilterEnglishPre2021AndEOF(t *testing.T) {
	if len(BindingKeys) != 2 || BindingKeys[0] != "true.en.*.*" || BindingKeys[1] != "eof" {
		t.Errorf("BindingKeys = %v, want [true.en.*.* eof]", BindingKeys)
	}
}

func TestFlushesAccumulatedResultsOnEOF(t *testing.T) {
	input := middlewaretest.New()
	output := middlewaretest.New()
	startAccumulator(t, input, output)

	articles := []model.Article{
		{URL: "https://en.wikipedia.org/wiki/A", DateModified: "2020-01-01"},
		{URL: "https://en.wikipedia.org/wiki/B", DateModified: "2020-06-15"},
	}
	deliverBatch(t, input, "c1", articles)
	deliverEOF(t, input, "c1")

	sent := middlewaretest.WaitForSent(t, output, 3)
	results := decodeQueryResults(t, sent)

	for i, article := range articles {
		r := results[i]
		if r.clientID != "c1" || r.queryID != model.Query1 || r.isEnd {
			t.Errorf("result[%d] = (client %q, query %d, isEnd %v), want (c1, Query1, false)", i, r.clientID, r.queryID, r.isEnd)
		}
		got := decodeQ1Payload(t, r.payload)
		if got.URL != article.URL || got.DateModified != article.DateModified {
			t.Errorf("payload[%d] = %+v, want %+v", i, got, model.Q1Result{URL: article.URL, DateModified: article.DateModified})
		}
	}

	last := results[2]
	if !last.isEnd || last.payload != "" {
		t.Errorf("final message = (isEnd %v, payload %q), want (true, empty)", last.isEnd, last.payload)
	}
}

func TestKeepsStateSeparatePerClient(t *testing.T) {
	input := middlewaretest.New()
	output := middlewaretest.New()
	startAccumulator(t, input, output)

	deliverBatch(t, input, "c1", []model.Article{{URL: "https://wiki/A", DateModified: "2020-01-01"}})
	deliverBatch(t, input, "c2", []model.Article{{URL: "https://wiki/B", DateModified: "2020-02-02"}})
	deliverEOF(t, input, "c1")

	sent := middlewaretest.WaitForSent(t, output, 2)
	results := decodeQueryResults(t, sent)
	if results[0].clientID != "c1" || results[0].isEnd {
		t.Errorf("first flush message = (client %q, isEnd %v), want (c1, false)", results[0].clientID, results[0].isEnd)
	}
	got := decodeQ1Payload(t, results[0].payload)
	if got.URL != "https://wiki/A" {
		t.Errorf("flushed payload = %+v, want only c1's article", got)
	}

	deliverEOF(t, input, "c2")
	sent = middlewaretest.WaitForSent(t, output, 3)
	results = decodeQueryResults(t, sent[2:])
	if results[0].clientID != "c2" || results[0].isEnd {
		t.Errorf("second flush message = (client %q, isEnd %v), want (c2, false)", results[0].clientID, results[0].isEnd)
	}
	got = decodeQ1Payload(t, results[0].payload)
	if got.URL != "https://wiki/B" {
		t.Errorf("flushed payload = %+v, want only c2's article", got)
	}
}

func TestClearsStateAfterFlush(t *testing.T) {
	input := middlewaretest.New()
	output := middlewaretest.New()
	startAccumulator(t, input, output)

	deliverBatch(t, input, "c1", []model.Article{{URL: "https://wiki/A", DateModified: "2020-01-01"}})
	deliverEOF(t, input, "c1")
	middlewaretest.WaitForSent(t, output, 2)

	deliverEOF(t, input, "c1")
	sent := middlewaretest.WaitForSent(t, output, 3)
	results := decodeQueryResults(t, sent[2:])
	if !results[0].isEnd {
		t.Error("repeated EOF flushed an extra payload, want only the end marker")
	}
}

func TestFlushReturnsErrorWhenPublishFails(t *testing.T) {
	input := middlewaretest.New()
	output := middlewaretest.New()
	acc := New(input, output)

	deliverEOF(t, input, "c1")
	eofMsg, err := inner.SerializeParsedArticlesBatch("c1", nil, true)
	if err != nil {
		t.Fatalf("serializing EOF: %v", err)
	}

	output.FailSends(1)
	if err := acc.process(*eofMsg); err == nil {
		t.Fatal("process succeeded, want error when publishing fails")
	}
}
