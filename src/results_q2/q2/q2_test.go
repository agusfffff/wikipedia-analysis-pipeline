package q2

import (
	"bytes"
	"strings"
	"testing"

	"tp-wikimedia/common/messageprotocol/external"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/middleware/middlewaretest"
	"tp-wikimedia/common/model"
)

// a results_q2 replica 1 of 1 whose log lives in dir
func newResultsQ2(t *testing.T, dir string, parsers int, output *middlewaretest.FakeMiddleware) *ResultsQ2 {
	t.Helper()
	resultsQ2, err := New(middlewaretest.New(), output, dir, 1, parsers, 1)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = resultsQ2.log.Close() })
	return resultsQ2
}

// what the downloader sends for batch k: one result per url
func batch(t *testing.T, client string, k uint32, urls ...string) middleware.Message {
	t.Helper()
	var payload bytes.Buffer
	for _, url := range urls {
		if err := external.WriteResultQ2(&payload, &model.Q2Result{Name: url, URL: url, ImageBytes: []byte("img")}); err != nil {
			t.Fatalf("serializing Q2 result: %v", err)
		}
	}
	msg, err := inner.SerializeQueryResultWithSeq(client, model.Query2, 1, k, false, payload.String())
	if err != nil {
		t.Fatalf("serializing batch: %v", err)
	}
	return *msg
}

// what parser replica sent to this replica
func parsedEOF(t *testing.T, client string, parser int, bio uint32) middleware.Message {
	t.Helper()
	msg, err := inner.SerializeParsedEOF(client, parser, 0, bio, 0)
	if err != nil {
		t.Fatalf("serializing ParsedEOF: %v", err)
	}
	return *msg
}

func process(t *testing.T, resultsQ2 *ResultsQ2, msgs ...middleware.Message) {
	t.Helper()
	for _, msg := range msgs {
		if err := resultsQ2.process(msg); err != nil {
			t.Fatalf("process: %v", err)
		}
	}
}

type result struct {
	client string
	seq    uint32
	urls   []string
}

// splits what the node published into results and query ends
func published(t *testing.T, output *middlewaretest.FakeMiddleware) (results []result, ends int) {
	t.Helper()
	for _, s := range output.GetSent() {
		_, _, isEnd, _, err := inner.DeserializeQueryResult(&s.Msg)
		if err != nil {
			t.Fatalf("deserializing result: %v", err)
		}

		if isEnd {
			ends++
			continue
		}
		client, _, _, seq, _, payload, err := inner.DeserializeQueryResultWithSeq(&s.Msg)
		if err != nil {
			t.Fatalf("deserializing result: %v", err)
		}

		results = append(results, result{client: client, seq: seq, urls: urlsOf(t, payload)})
	}
	return results, ends
}

func urlsOf(t *testing.T, payload string) []string {
	t.Helper()
	r := strings.NewReader(payload)
	var urls []string
	for r.Len() > 0 {
		if _, err := external.ReadMsgType(r); err != nil {
			t.Fatalf("reading payload type: %v", err)
		}
		q2, err := external.ReadResultQ2(r)
		if err != nil {
			t.Fatalf("reading Q2 result: %v", err)
		}

		urls = append(urls, q2.URL)
	}
	return urls
}

func TestPublishesOneResultPerBatchWithSameSeq(t *testing.T) {
	output := middlewaretest.New()
	resultsQ2 := newResultsQ2(t, t.TempDir(), 1, output)

	process(t, resultsQ2, batch(t, "c1", 4, "A", "B"), parsedEOF(t, "c1", 1, 1))

	results, ends := published(t, output)
	if len(results) != 1 || results[0].seq != 4 || strings.Join(results[0].urls, ",") != "A,B" {
		t.Fatalf("results = %+v, want one with seq 4 and A,B", results)
	}
	if ends != 1 {
		t.Errorf("query ends = %d, want 1", ends)
	}
}

func TestBatchWithoutImagesCountsButIsNotPublished(t *testing.T) {
	output := middlewaretest.New()
	resultsQ2 := newResultsQ2(t, t.TempDir(), 1, output)

	process(t, resultsQ2, batch(t, "c1", 1), batch(t, "c1", 2, "A"), parsedEOF(t, "c1", 1, 2))

	results, ends := published(t, output)
	if len(results) != 1 || results[0].seq != 2 || ends != 1 {
		t.Errorf("published %+v and %d ends, want only k 2 and the end", results, ends)
	}
}

func TestRepeatedBatchIsPublishedOnce(t *testing.T) {
	output := middlewaretest.New()
	resultsQ2 := newResultsQ2(t, t.TempDir(), 1, output)

	process(t, resultsQ2, batch(t, "c1", 1, "A"), batch(t, "c1", 1, "A"), batch(t, "c1", 2, "B"), parsedEOF(t, "c1", 1, 2))

	results, _ := published(t, output)
	if len(results) != 2 {
		t.Fatalf("published %d results, want 2", len(results))
	}
}

func TestRedeliveryWithOtherImagesKeepsTheFirst(t *testing.T) {
	output := middlewaretest.New()
	resultsQ2 := newResultsQ2(t, t.TempDir(), 1, output)

	process(t, resultsQ2, batch(t, "c1", 1, "A"), batch(t, "c1", 1, "A", "B"), parsedEOF(t, "c1", 1, 1))

	if results, _ := published(t, output); len(results) != 1 || strings.Join(results[0].urls, ",") != "A" {
		t.Errorf("results = %+v, want only the first version (A)", results)
	}
}

func TestParsedEOFBeforeBatchesDoesNotClose(t *testing.T) {
	output := middlewaretest.New()
	resultsQ2 := newResultsQ2(t, t.TempDir(), 1, output)

	process(t, resultsQ2, parsedEOF(t, "c1", 1, 1))
	if sent := output.GetSent(); len(sent) != 0 {
		t.Fatalf("published %d messages before the batch arrived, want 0", len(sent))
	}

	process(t, resultsQ2, batch(t, "c1", 1, "A"))
	if results, ends := published(t, output); len(results) != 1 || ends != 1 {
		t.Errorf("published %d results and %d ends, want 1 and 1", len(results), ends)
	}
}

func TestWaitsForEveryParser(t *testing.T) {
	output := middlewaretest.New()
	resultsQ2 := newResultsQ2(t, t.TempDir(), 2, output)

	process(t, resultsQ2, batch(t, "c1", 1, "A"), parsedEOF(t, "c1", 1, 1))
	if sent := output.GetSent(); len(sent) != 0 {
		t.Fatalf("closed with 1 of 2 parsers, published %d messages", len(sent))
	}

	process(t, resultsQ2, parsedEOF(t, "c1", 2, 0))
	if results, ends := published(t, output); len(results) != 1 || ends != 1 {
		t.Errorf("published %d results and %d ends, want 1 and 1", len(results), ends)
	}
}

func TestClientWithoutBioBatchesStillEnds(t *testing.T) {
	output := middlewaretest.New()
	resultsQ2 := newResultsQ2(t, t.TempDir(), 1, output)

	process(t, resultsQ2, parsedEOF(t, "c1", 1, 0))

	if results, ends := published(t, output); len(results) != 0 || ends != 1 {
		t.Errorf("published %d results and %d ends, want 0 and 1", len(results), ends)
	}
}

func TestRepeatedParsedEOFAfterClosingPublishesNothing(t *testing.T) {
	output := middlewaretest.New()
	resultsQ2 := newResultsQ2(t, t.TempDir(), 1, output)

	process(t, resultsQ2, batch(t, "c1", 1, "A"), parsedEOF(t, "c1", 1, 1), parsedEOF(t, "c1", 1, 1))

	if sent := output.GetSent(); len(sent) != 2 {
		t.Errorf("published %d messages, want 2 (result + end)", len(sent))
	}
}

func TestKeepsClientsApart(t *testing.T) {
	output := middlewaretest.New()
	resultsQ2 := newResultsQ2(t, t.TempDir(), 1, output)

	process(t, resultsQ2, batch(t, "c1", 1, "A"), batch(t, "c2", 1, "B"), parsedEOF(t, "c1", 1, 1))

	results, _ := published(t, output)
	if len(results) != 1 || results[0].client != "c1" || results[0].urls[0] != "A" {
		t.Errorf("results = %+v, want only c1 with A", results)
	}
}

func TestResultsAreRoutedByClient(t *testing.T) {
	output := middlewaretest.New()
	resultsQ2 := newResultsQ2(t, t.TempDir(), 1, output)

	process(t, resultsQ2, batch(t, "c7", 1, "A"), parsedEOF(t, "c7", 1, 1))

	for _, s := range output.GetSent() {
		if s.Key != "c7" {
			t.Errorf("published with key %q, want c7", s.Key)
		}
	}
}

func TestBatchSurvivesARestart(t *testing.T) {
	dir := t.TempDir()
	first := newResultsQ2(t, dir, 1, middlewaretest.New())
	process(t, first, batch(t, "c1", 1, "A"))
	_ = first.log.Close()

	output := middlewaretest.New()
	second := newResultsQ2(t, dir, 1, output)
	process(t, second, parsedEOF(t, "c1", 1, 1))

	if results, _ := published(t, output); len(results) != 1 || results[0].urls[0] != "A" {
		t.Errorf("results after restart = %+v, want A", results)
	}
}

func TestFailedPublishIsRetriedWithoutRepeatingResults(t *testing.T) {
	output := middlewaretest.New()
	resultsQ2 := newResultsQ2(t, t.TempDir(), 1, output)
	process(t, resultsQ2, batch(t, "c1", 1, "A"), batch(t, "c1", 2, "B"))

	output.FailSendAt(2) // the result of k = 2

	if err := resultsQ2.process(parsedEOF(t, "c1", 1, 2)); err == nil {
		t.Fatal("process succeeded, want error so the message is requeued")
	}

	process(t, resultsQ2, parsedEOF(t, "c1", 1, 2)) // the redelivery

	results, ends := published(t, output)
	if len(results) != 2 || ends != 1 {
		t.Errorf("published %d results and %d ends, want 2 and 1", len(results), ends)
	}
}

func TestAbortDropsTheClient(t *testing.T) {
	output := middlewaretest.New()
	resultsQ2 := newResultsQ2(t, t.TempDir(), 1, output)
	abort, err := inner.SerializeClientAbort("c1")
	if err != nil {
		t.Fatalf("serializing abort: %v", err)
	}

	process(t, resultsQ2, batch(t, "c1", 1, "A"), *abort, parsedEOF(t, "c1", 1, 1))

	if sent := output.GetSent(); len(sent) != 0 {
		t.Errorf("published %d messages for an aborted client, want 0", len(sent))
	}
}

// a message that cannot be read: it is acked and dropped instead
// of being requeued forever
func TestMalformedMessageIsAckedAndDropped(t *testing.T) {
	resultsQ2 := newResultsQ2(t, t.TempDir(), 1, middlewaretest.New())
	truncatedBatch := middleware.Message{Body: string([]byte{inner.MsgQueryResult, 0, 0})}
	acked, nacked := false, false
	ack := func() { acked = true }
	nack := func() { nacked = true }

	resultsQ2.handleMessage(truncatedBatch, ack, nack)

	if !acked {
		t.Error("malformed message was not acked")
	}
	if nacked {
		t.Error("malformed message was requeued")
	}
}

