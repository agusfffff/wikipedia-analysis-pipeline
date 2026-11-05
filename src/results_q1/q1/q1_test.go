package q1

import (
	"strings"
	"testing"
	"time"

	"tp-wikimedia/common/messageprotocol/external"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/middleware/middlewaretest"
	"tp-wikimedia/common/model"
)

// startAccumulator runs a single-replica results_q1 with its control exchange
// subscribed to itself, so published reports are echoed back like a real fanout.
func startAccumulator(t *testing.T, input middleware.Middleware, output middleware.Middleware, control *middlewaretest.FakeMiddleware) {
	t.Helper()
	control.Subscribe(control)
	done := make(chan struct{})
	go func() {
		_ = New(input, output, control, 1, 1, 1).Run()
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

// deliverParsedEOF delivers the closure report a parser replica publishes for
// the client, announcing q1 batches published towards this stage.
func deliverParsedEOF(t *testing.T, input *middlewaretest.FakeMiddleware, clientID string, replicaID int, q1 uint32) {
	t.Helper()
	msg, err := inner.SerializeParsedEOF(clientID, replicaID, q1, 0, 0)
	if err != nil {
		t.Fatalf("serializing ParsedEOF: %v", err)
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

func decodeQ1Payloads(t *testing.T, payload string) []model.Q1Result {
	t.Helper()
	sr := strings.NewReader(payload)
	var list []model.Q1Result
	for sr.Len() > 0 {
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
		list = append(list, *got)
	}
	return list
}

func decodeQ1Payload(t *testing.T, payload string) *model.Q1Result {
	t.Helper()
	list := decodeQ1Payloads(t, payload)
	if len(list) == 0 {
		t.Fatal("empty payload")
	}
	return &list[0]
}

func TestFlushesAccumulatedResultsOnEOF(t *testing.T) {
	input := middlewaretest.New()
	output := middlewaretest.New()
	control := middlewaretest.New()
	startAccumulator(t, input, output, control)

	articles := []model.Article{
		{URL: "https://en.wikipedia.org/wiki/A", DateModified: "2020-01-01"},
		{URL: "https://en.wikipedia.org/wiki/B", DateModified: "2020-06-15"},
	}
	deliverBatch(t, input, "c1", articles)
	deliverParsedEOF(t, input, "c1", 1, 1)

	sent := middlewaretest.WaitForSent(t, output, 2)
	results := decodeQueryResults(t, sent)

	r := results[0]
	if r.clientID != "c1" || r.queryID != model.Query1 || r.isEnd {
		t.Errorf("result[0] = (client %q, query %d, isEnd %v), want (c1, Query1, false)", r.clientID, r.queryID, r.isEnd)
	}
	got := decodeQ1Payloads(t, r.payload)
	if len(got) != len(articles) {
		t.Fatalf("got %d articles in batch, want %d", len(got), len(articles))
	}
	for i, article := range articles {
		if got[i].URL != article.URL || got[i].DateModified != article.DateModified {
			t.Errorf("payload[%d] = %+v, want %+v", i, got[i], model.Q1Result{URL: article.URL, DateModified: article.DateModified})
		}
	}

	last := results[1]
	if !last.isEnd || last.payload != "" {
		t.Errorf("final message = (isEnd %v, payload %q), want (true, empty)", last.isEnd, last.payload)
	}
}

func TestKeepsStateSeparatePerClient(t *testing.T) {
	input := middlewaretest.New()
	output := middlewaretest.New()
	control := middlewaretest.New()
	startAccumulator(t, input, output, control)

	deliverBatch(t, input, "c1", []model.Article{{URL: "https://wiki/A", DateModified: "2020-01-01"}})
	deliverBatch(t, input, "c2", []model.Article{{URL: "https://wiki/B", DateModified: "2020-02-02"}})
	deliverParsedEOF(t, input, "c1", 1, 1)

	sent := middlewaretest.WaitForSent(t, output, 2)
	results := decodeQueryResults(t, sent)
	if results[0].clientID != "c1" || results[0].isEnd {
		t.Errorf("first flush message = (client %q, isEnd %v), want (c1, false)", results[0].clientID, results[0].isEnd)
	}
	got := decodeQ1Payload(t, results[0].payload)
	if got.URL != "https://wiki/A" {
		t.Errorf("flushed payload = %+v, want only c1's article", got)
	}

	deliverParsedEOF(t, input, "c2", 1, 1)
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

func TestDuplicateParsedEOFFlushesOnce(t *testing.T) {
	input := middlewaretest.New()
	output := middlewaretest.New()
	control := middlewaretest.New()
	startAccumulator(t, input, output, control)

	deliverBatch(t, input, "c1", []model.Article{{URL: "https://wiki/A", DateModified: "2020-01-01"}})
	deliverParsedEOF(t, input, "c1", 1, 1)
	middlewaretest.WaitForSent(t, output, 2)

	// a redelivered ParsedEOF must not flush again
	deliverParsedEOF(t, input, "c1", 1, 1)
	time.Sleep(100 * time.Millisecond)
	if sent := output.GetSent(); len(sent) != 2 {
		t.Errorf("duplicate ParsedEOF published %d messages, want still 2", len(sent))
	}
}

func TestDoesNotFlushBeforeEveryParserEOF(t *testing.T) {
	// with two parser replicas, the client's results are split across both;
	// flushing must wait for both closure reports
	input := middlewaretest.New()
	output := middlewaretest.New()
	control := middlewaretest.New()
	control.Subscribe(control)
	done := make(chan struct{})
	go func() {
		_ = New(input, output, control, 1, 2, 1).Run()
		close(done)
	}()
	t.Cleanup(func() {
		_ = input.StopConsuming()
		<-done
	})

	deliverBatch(t, input, "c1", []model.Article{{URL: "https://wiki/A", DateModified: "2020-01-01"}})
	deliverParsedEOF(t, input, "c1", 1, 1)
	time.Sleep(100 * time.Millisecond)
	if sent := output.GetSent(); len(sent) != 0 {
		t.Fatalf("flushed with 1 of 2 parser EOFs, want no output")
	}

	deliverParsedEOF(t, input, "c1", 2, 0)
	sent := middlewaretest.WaitForSent(t, output, 2)
	results := decodeQueryResults(t, sent)
	if results[0].isEnd || len(results) != 2 {
		t.Errorf("flush = %+v, want the accumulated result plus the end marker", results)
	}
}

func TestFlushReturnsErrorWhenPublishFails(t *testing.T) {
	input := middlewaretest.New()
	output := middlewaretest.New()
	control := middlewaretest.New()
	acc := New(input, output, control, 1, 1, 1)

	batchMsg, err := inner.SerializeParsedArticlesBatch("c1", []model.Article{{URL: "https://wiki/A", DateModified: "2020-01-01"}}, false)
	if err != nil {
		t.Fatalf("serializing batch: %v", err)
	}
	if err := acc.process(*batchMsg); err != nil {
		t.Fatalf("processing batch: %v", err)
	}

	eofMsg, err := inner.SerializeParsedEOF("c1", 1, 1, 0, 0)
	if err != nil {
		t.Fatalf("serializing ParsedEOF: %v", err)
	}
	if err := acc.process(*eofMsg); err != nil {
		t.Fatalf("processing ParsedEOF: %v", err)
	}

	// the fanout echoes the report back, completing the totals
	reports := control.GetSent()
	if len(reports) != 1 {
		t.Fatalf("replica published %d reports, want 1", len(reports))
	}
	output.FailSends(1)
	if err := acc.process(reports[0].Msg); err == nil {
		t.Fatal("process succeeded, want error when the flush publish fails")
	}
}

func TestFlushRoutesResultsToTheOwningGateway(t *testing.T) {
	input := middlewaretest.New()
	output := middlewaretest.New()
	control := middlewaretest.New()
	startAccumulator(t, input, output, control)

	deliverBatch(t, input, "gateway_9:c7", []model.Article{{URL: "https://wiki/A", DateModified: "2020-01-01"}})
	deliverParsedEOF(t, input, "gateway_9:c7", 1, 1)

	sent := middlewaretest.WaitForSent(t, output, 2)
	for i, s := range sent {
		if s.Key != "gateway_9" {
			t.Errorf("result[%d] published with key %q, want the owning gateway gateway_9", i, s.Key)
		}
	}
}
