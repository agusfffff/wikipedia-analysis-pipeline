package q2

import (
	"bytes"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"tp-wikimedia/common/messageprotocol/external"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/middleware/middlewaretest"
	"tp-wikimedia/common/model"
)

// startAccumulator runs a single-replica results_q2 with its control exchange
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

// deliverResult delivers a results message like the downloader publishes for
// each processed batch.
func deliverResult(t *testing.T, input *middlewaretest.FakeMiddleware, clientID string, results ...model.Q2Result) {
	t.Helper()
	var payload bytes.Buffer
	for i := range results {
		if err := external.WriteResultQ2(&payload, &results[i]); err != nil {
			t.Fatalf("serializing Q2 result: %v", err)
		}
	}
	msg, err := inner.SerializeQueryResult(clientID, model.Query2, false, payload.String())
	if err != nil {
		t.Fatalf("serializing query result: %v", err)
	}
	input.Deliver(*msg)
}

// deliverParsedEOF delivers the parser closure report a downloader replica
// forwards for the client, announcing how many Q2 batches the parser sent.
func deliverParsedEOF(t *testing.T, input *middlewaretest.FakeMiddleware, clientID string, parserID int, bio uint32) {
	t.Helper()
	msg, err := inner.SerializeParsedEOF(clientID, parserID, 0, bio, 0)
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

func decodeQ2Payload(t *testing.T, payload string) *model.Q2Result {
	t.Helper()
	sr := strings.NewReader(payload)
	mt, err := external.ReadMsgType(sr)
	if err != nil {
		t.Fatalf("reading payload msg type: %v", err)
	}
	if mt != external.MsgResultQ2 {
		t.Fatalf("payload msg type = %v, want MsgResultQ2", mt)
	}
	got, err := external.ReadResultQ2(sr)
	if err != nil {
		t.Fatalf("decoding Q2 payload: %v", err)
	}
	return got
}

func TestFlushesAccumulatedResultsOnEOF(t *testing.T) {
	input := middlewaretest.New()
	output := middlewaretest.New()
	control := middlewaretest.New()
	startAccumulator(t, input, output, control)

	q2Results := []model.Q2Result{
		{Name: "A", URL: "https://en.wikipedia.org/wiki/A", ImageBytes: []byte("image-a")},
		{Name: "B", URL: "https://en.wikipedia.org/wiki/B", ImageBytes: []byte("image-b")},
	}
	// the downloader publishes one results message per processed batch
	deliverResult(t, input, "c1", q2Results[0])
	deliverResult(t, input, "c1", q2Results[1])
	deliverParsedEOF(t, input, "c1", 1, 2)

	sent := middlewaretest.WaitForSent(t, output, 3)
	results := decodeQueryResults(t, sent)

	for i, want := range q2Results {
		r := results[i]
		if r.clientID != "c1" || r.queryID != model.Query2 || r.isEnd {
			t.Errorf("result[%d] = (client %q, query %d, isEnd %v), want (c1, Query2, false)", i, r.clientID, r.queryID, r.isEnd)
		}
		got := decodeQ2Payload(t, r.payload)
		if got.Name != want.Name || got.URL != want.URL || string(got.ImageBytes) != string(want.ImageBytes) {
			t.Errorf("payload[%d] = %+v, want %+v", i, got, want)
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
	control := middlewaretest.New()
	startAccumulator(t, input, output, control)

	deliverResult(t, input, "c1", model.Q2Result{Name: "A", URL: "https://wiki/A", ImageBytes: []byte("a")})
	deliverResult(t, input, "c2", model.Q2Result{Name: "B", URL: "https://wiki/B", ImageBytes: []byte("b")})
	deliverParsedEOF(t, input, "c1", 1, 1)

	sent := middlewaretest.WaitForSent(t, output, 2)
	results := decodeQueryResults(t, sent)
	if results[0].clientID != "c1" || results[0].isEnd {
		t.Errorf("first flush message = (client %q, isEnd %v), want (c1, false)", results[0].clientID, results[0].isEnd)
	}
	got := decodeQ2Payload(t, results[0].payload)
	if got.Name != "A" {
		t.Errorf("flushed payload = %+v, want only c1's result", got)
	}

	deliverParsedEOF(t, input, "c2", 1, 1)
	sent = middlewaretest.WaitForSent(t, output, 3)
	results = decodeQueryResults(t, sent[2:])
	if results[0].clientID != "c2" || results[0].isEnd {
		t.Errorf("second flush message = (client %q, isEnd %v), want (c2, false)", results[0].clientID, results[0].isEnd)
	}
	got = decodeQ2Payload(t, results[0].payload)
	if got.Name != "B" {
		t.Errorf("flushed payload = %+v, want only c2's result", got)
	}
}

func TestDuplicateParsedEOFFlushesOnce(t *testing.T) {
	input := middlewaretest.New()
	output := middlewaretest.New()
	control := middlewaretest.New()
	startAccumulator(t, input, output, control)

	deliverResult(t, input, "c1", model.Q2Result{Name: "A", URL: "https://wiki/A", ImageBytes: []byte("a")})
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
	// with two parser replicas, the client's batches are split across both;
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

	deliverResult(t, input, "c1", model.Q2Result{Name: "A", URL: "https://wiki/A", ImageBytes: []byte("a")})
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

func TestDoesNotFlushWhileCountsDoNotMatch(t *testing.T) {
	// the parser announced 2 batches but only 1 results message arrived:
	// no flush until the missing message is counted
	input := middlewaretest.New()
	output := middlewaretest.New()
	control := middlewaretest.New()
	startAccumulator(t, input, output, control)

	deliverParsedEOF(t, input, "c1", 1, 2)
	time.Sleep(100 * time.Millisecond)
	if sent := output.GetSent(); len(sent) != 0 {
		t.Fatalf("flushed with 0 of 2 announced messages, want no output")
	}

	deliverResult(t, input, "c1", model.Q2Result{Name: "A", URL: "https://wiki/A", ImageBytes: []byte("a")})
	deliverResult(t, input, "c1", model.Q2Result{Name: "B", URL: "https://wiki/B", ImageBytes: []byte("b")})
	sent := middlewaretest.WaitForSent(t, output, 3)
	results := decodeQueryResults(t, sent)
	if len(results) != 3 || !results[2].isEnd {
		t.Errorf("flush = %+v, want both results plus the end marker", results)
	}
}

func TestFlushReturnsErrorWhenPublishFails(t *testing.T) {
	input := middlewaretest.New()
	output := middlewaretest.New()
	control := middlewaretest.New()
	acc := New(input, output, control, 1, 1, 1)

	resultMsg, err := inner.SerializeQueryResult("c1", model.Query2, false, func() string {
		var payload bytes.Buffer
		if err := external.WriteResultQ2(&payload, &model.Q2Result{Name: "A", URL: "https://wiki/A", ImageBytes: []byte("a")}); err != nil {
			t.Fatalf("serializing Q2 result: %v", err)
		}
		return payload.String()
	}())
	if err != nil {
		t.Fatalf("serializing query result: %v", err)
	}
	if err := acc.process(*resultMsg); err != nil {
		t.Fatalf("processing result: %v", err)
	}

	eofMsg, err := inner.SerializeParsedEOF("c1", 1, 0, 1, 0)
	if err != nil {
		t.Fatalf("serializing ParsedEOF: %v", err)
	}
	if err := acc.process(*eofMsg); err != nil {
		t.Fatalf("processing ParsedEOF: %v", err)
	}

	// the fanout echoes the report back through the control exchange,
	// completing the totals
	reports := control.GetSent()
	if len(reports) != 1 {
		t.Fatalf("replica published %d reports, want 1", len(reports))
	}
	output.FailSends(1)
	if err := acc.handleReportMessage(reports[0].Msg); err == nil {
		t.Fatal("report handling succeeded, want error when the flush publish fails")
	}
}

func TestFlushRoutesResultsByClientID(t *testing.T) {
	input := middlewaretest.New()
	output := middlewaretest.New()
	control := middlewaretest.New()
	startAccumulator(t, input, output, control)

	deliverResult(t, input, "gateway_9:c7", model.Q2Result{Name: "A", URL: "https://wiki/A", ImageBytes: []byte("a")})
	deliverParsedEOF(t, input, "gateway_9:c7", 1, 1)

	sent := middlewaretest.WaitForSent(t, output, 2)
	for i, s := range sent {
		if s.Key != "gateway_9:c7" {
			t.Errorf("result[%d] published with key %q, want clientID gateway_9:c7", i, s.Key)
		}
	}
}

func TestDuplicateResultMessageDoesNotDuplicateFlush(t *testing.T) {
	input := middlewaretest.New()
	output := middlewaretest.New()
	control := middlewaretest.New()
	startAccumulator(t, input, output, control)

	result := model.Q2Result{Name: "A", URL: "https://wiki/A", ImageBytes: []byte("a")}
	deliverResult(t, input, "c1", result)
	// a redelivered message overwrites its previous entry instead of duplicating
	deliverResult(t, input, "c1", result)
	deliverParsedEOF(t, input, "c1", 1, 2)

	sent := middlewaretest.WaitForSent(t, output, 2)
	results := decodeQueryResults(t, sent)
	if results[0].isEnd {
		t.Errorf("flush = %+v, want the result once plus the end marker", results)
	}
}

func TestResultsQ2AbortDropsFilesAndIgnoresLateResults(t *testing.T) {
	stateDir := t.TempDir()
	t.Setenv("STATE_DIR", stateDir)

	input := middlewaretest.New()
	output := middlewaretest.New()
	control := middlewaretest.New()
	startAccumulator(t, input, output, control)

	deliverResult(t, input, "c_abort", model.Q2Result{Name: "A", URL: "https://wiki/A", ImageBytes: []byte("a")})
	time.Sleep(50 * time.Millisecond)

	abortMsg, _ := inner.SerializeClientAbort("c_abort")
	input.Deliver(*abortMsg)
	time.Sleep(50 * time.Millisecond)

	// Late result arriving after abort (e.g. from another images_downloader) must not recreate files
	deliverResult(t, input, "c_abort", model.Q2Result{Name: "B", URL: "https://wiki/B", ImageBytes: []byte("b")})
	time.Sleep(50 * time.Millisecond)

	bins, _ := filepath.Glob(filepath.Join(stateDir, "results_q2_1", "**"))
	stateFiles, _ := filepath.Glob(filepath.Join(stateDir, "results_q2_1", "*", "state_*.bin"))
	recordFiles, _ := filepath.Glob(filepath.Join(stateDir, "results_q2_1", "*.bin"))
	_ = bins
	if len(stateFiles) != 0 {
		t.Fatalf("expected 0 per-client state files after abort, got %v", stateFiles)
	}
	for _, f := range recordFiles {
		if filepath.Base(f) != "aborted_clients.bin" {
			t.Fatalf("unexpected per-client record file left on disk: %s", f)
		}
	}
	if len(output.GetSent()) != 0 {
		t.Fatalf("expected 0 output messages for aborted client, got %d", len(output.GetSent()))
	}
}
