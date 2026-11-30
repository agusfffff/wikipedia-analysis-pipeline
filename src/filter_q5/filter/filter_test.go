package filter

import (
	"slices"
	"strings"
	"testing"

	"tp-wikimedia/common/messageprotocol/external"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/middleware/middlewaretest"
)

func article(url string, words uint32) inner.CountWordsPair {
	return inner.CountWordsPair{URL: url, WordCount: words}
}

// what count_words sends for batch k: its 2021 articles
func countWordsBatch(t *testing.T, clientId string, k uint32, items ...inner.CountWordsPair) middleware.Message {
	t.Helper()
	msg, err := inner.SerializeCountWordsBatchWithSeq(clientId, 1, k, "2021", items, false, 0)
	if err != nil {
		t.Fatal(err)
	}
	return *msg
}

// what parser replica sent to this replica
func parsedEOF(t *testing.T, clientId string, parser int, abstract uint32) middleware.Message {
	t.Helper()
	msg, err := inner.SerializeParsedEOF(clientId, parser, 0, 0, abstract)
	if err != nil {
		t.Fatal(err)
	}
	return *msg
}

func average(t *testing.T, clientId string, avg float64) middleware.Message {
	t.Helper()
	msg, err := inner.SerializeAverageBroadcast(clientId, avg)
	if err != nil {
		t.Fatal(err)
	}
	return *msg
}

func abort(t *testing.T, clientId string) middleware.Message {
	t.Helper()
	msg, err := inner.SerializeClientAbort(clientId)
	if err != nil {
		t.Fatal(err)
	}
	return *msg
}

// replica 1 of 1, with 1 parser, whose state lives in dir
func config(dir string) FilterConfig {
	return FilterConfig{Id: 1, FilterQuantity: 1, ParserQuantity: 1, StateDir: dir}
}

func newFilter(t *testing.T, c FilterConfig, output middleware.Middleware) *AvgFilter {
	t.Helper()
	filter, err := NewFilter(c, middlewaretest.New(), middlewaretest.New(), output)
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	t.Cleanup(func() { _ = filter.log.Close() })
	return filter
}

func process(t *testing.T, filter *AvgFilter, msgs ...middleware.Message) {
	t.Helper()
	for _, msg := range msgs {
		if err := filter.process(msg); err != nil {
			t.Fatalf("process: %v", err)
		}
	}
}

type result struct {
	key    string
	client string
	seq    uint32
	urls   []string
}

// a query end: which replica ended and how many the gateway waits for
type queryEnd struct {
	replica, total int
}

// splits what the node published into results and query ends
func published(t *testing.T, output *middlewaretest.FakeMiddleware) (results []result, ends []queryEnd) {
	t.Helper()
	for _, s := range output.GetSent() {
		_, _, isEnd, _, err := inner.DeserializeQueryResult(&s.Msg)
		if err != nil {
			t.Fatalf("deserializing result: %v", err)
		}

		if isEnd {
			replica, total, err := inner.DeserializeQueryEnd(&s.Msg)
			if err != nil {
				t.Fatalf("deserializing query end: %v", err)
			}
			ends = append(ends, queryEnd{replica, total})
			continue
		}
		client, _, _, seq, _, payload, err := inner.DeserializeQueryResultWithSeq(&s.Msg)
		if err != nil {
			t.Fatalf("deserializing result: %v", err)
		}

		results = append(results, result{key: s.Key, client: client, seq: seq, urls: urlsOf(t, payload)})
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
		q5, err := external.ReadResultQ5(r)
		if err != nil {
			t.Fatalf("reading Q5 result: %v", err)
		}

		urls = append(urls, q5.URL)
	}
	return urls
}

func TestFilterSendsOnlyTheArticlesAboveTheAverage(t *testing.T) {
	output := middlewaretest.New()
	filter := newFilter(t, config(t.TempDir()), output)

	process(t, filter, average(t, "client1", 10), countWordsBatch(t, "client1", 1, article("short", 5), article("long", 20)), parsedEOF(t, "client1", 1, 1))

	results, _ := published(t, output)
	if len(results) != 1 || !slices.Equal(results[0].urls, []string{"long"}) {
		t.Errorf("results = %+v, want only long", results)
	}
}

// each batch goes to the client with seq = k, so the gateway drops a repeated one
func TestFilterPublishesEachBatchToTheClientWithSeqK(t *testing.T) {
	output := middlewaretest.New()
	filter := newFilter(t, config(t.TempDir()), output)

	process(t, filter,
		average(t, "client1", 10),
		countWordsBatch(t, "client1", 1, article("a", 20)),
		countWordsBatch(t, "client1", 2, article("b", 20)),
		parsedEOF(t, "client1", 1, 2))

	results, _ := published(t, output)
	if len(results) != 2 || results[0].key != "client1" || results[0].client != "client1" || results[0].seq != 1 || results[1].seq != 2 {
		t.Errorf("results = %+v, want k 1 and 2 to client1", results)
	}
}

func TestFilterKeepsTheBatchesUntilTheAverageArrives(t *testing.T) {
	output := middlewaretest.New()
	filter := newFilter(t, config(t.TempDir()), output)

	process(t, filter, countWordsBatch(t, "client1", 1, article("long", 20)), parsedEOF(t, "client1", 1, 1))
	if results, ends := published(t, output); len(results) != 0 || len(ends) != 0 {
		t.Fatalf("published %+v %+v before the average", results, ends)
	}

	process(t, filter, average(t, "client1", 10))
	if results, ends := published(t, output); len(results) != 1 || results[0].seq != 1 || len(ends) != 1 {
		t.Errorf("results = %+v, ends = %+v; want k 1 and the end after the average", results, ends)
	}
}

func TestFilterSendsOnlyOnceTheClientIsComplete(t *testing.T) {
	output := middlewaretest.New()
	filter := newFilter(t, config(t.TempDir()), output)

	process(t, filter, average(t, "client1", 10), countWordsBatch(t, "client1", 1, article("long", 20)))
	if results, _ := published(t, output); len(results) != 0 {
		t.Fatalf("published %+v before the client was complete", results)
	}

	process(t, filter, parsedEOF(t, "client1", 1, 1))
	if results, _ := published(t, output); len(results) != 1 || results[0].seq != 1 {
		t.Errorf("results = %+v, want k 1 once complete", results)
	}
}

func TestFilterDoesNotSendABatchLeftEmpty(t *testing.T) {
	output := middlewaretest.New()
	filter := newFilter(t, config(t.TempDir()), output)

	process(t, filter, average(t, "client1", 10), countWordsBatch(t, "client1", 1, article("short", 5)), parsedEOF(t, "client1", 1, 1))

	if results, _ := published(t, output); len(results) != 0 {
		t.Errorf("results = %+v, want none", results)
	}
}

func TestFilterSendsARepeatedBatchOnce(t *testing.T) {
	output := middlewaretest.New()
	filter := newFilter(t, config(t.TempDir()), output)

	process(t, filter, countWordsBatch(t, "client1", 1, article("long", 20)), countWordsBatch(t, "client1", 1, article("long", 20)), average(t, "client1", 10), parsedEOF(t, "client1", 1, 1))

	if results, _ := published(t, output); len(results) != 1 {
		t.Errorf("results = %+v, want one", results)
	}
}

// the gateway ends Q5 once it got the end of every filter_q5 replica
func TestFilterEndsTheQueryAfterItsResults(t *testing.T) {
	output := middlewaretest.New()
	c := config(t.TempDir())
	c.Id, c.FilterQuantity = 2, 3
	filter := newFilter(t, c, output)

	process(t, filter, average(t, "client1", 10), countWordsBatch(t, "client1", 2, article("long", 20)), parsedEOF(t, "client1", 1, 1))

	_, ends := published(t, output)
	if len(ends) != 1 || ends[0] != (queryEnd{replica: 2, total: 3}) {
		t.Fatalf("ends = %+v, want one end of replica 2 of 3", ends)
	}
	sent := output.GetSent()
	last := sent[len(sent)-1]
	if _, _, isEnd, _, _ := inner.DeserializeQueryResult(&last.Msg); !isEnd || last.Key != "client1" {
		t.Errorf("last published = %+v, want the end to client1", last)
	}
}

func TestFilterKeepsTheAverageAfterARestart(t *testing.T) {
	dir := t.TempDir()
	first := newFilter(t, config(dir), middlewaretest.New())
	process(t, first, average(t, "client1", 10))
	_ = first.log.Close()

	output := middlewaretest.New()
	second := newFilter(t, config(dir), output)
	process(t, second, countWordsBatch(t, "client1", 1, article("long", 20)), parsedEOF(t, "client1", 1, 1))

	if results, _ := published(t, output); len(results) != 1 {
		t.Errorf("results = %+v, want k 1 with the saved average", results)
	}
}

func TestFilterKeepsTheBatchesAfterARestart(t *testing.T) {
	dir := t.TempDir()
	first := newFilter(t, config(dir), middlewaretest.New())
	process(t, first, countWordsBatch(t, "client1", 1, article("long", 20)))
	_ = first.log.Close()

	output := middlewaretest.New()
	second := newFilter(t, config(dir), output)
	process(t, second, average(t, "client1", 10), parsedEOF(t, "client1", 1, 1))

	results, ends := published(t, output)
	if len(results) != 1 || len(ends) != 1 {
		t.Errorf("results = %+v, ends = %+v; want k 1 and the end", results, ends)
	}
}

// the average of a finished client is not saved again
func TestFilterIgnoresTheAverageOfAFinishedClient(t *testing.T) {
	dir := t.TempDir()
	filter := newFilter(t, config(dir), middlewaretest.New())
	process(t, filter, abort(t, "client1"), average(t, "client1", 10))

	if averages, _ := filter.averages.LoadAll(); len(averages) != 0 {
		t.Errorf("averages = %v, want none", averages)
	}
}

func TestFilterAbortDropsTheClient(t *testing.T) {
	output := middlewaretest.New()
	filter := newFilter(t, config(t.TempDir()), output)

	process(t, filter, average(t, "client1", 10), countWordsBatch(t, "client1", 1, article("long", 20)), abort(t, "client1"), parsedEOF(t, "client1", 1, 1))

	if sent := output.GetSent(); len(sent) != 0 {
		t.Errorf("published %d messages for an aborted client, want 0", len(sent))
	}
}

// a message that cannot be read never will: it is acked and dropped instead
// of being requeued forever
func TestFilterDropsMalformedMessages(t *testing.T) {
	for name, body := range map[string]string{
		"empty":             "",
		"truncated batch":   string([]byte{inner.MsgCountWordsBatch, 0, 0}),
		"truncated average": string([]byte{inner.MsgAverageBroadcast, 0, 0}),
	} {
		t.Run(name, func(t *testing.T) {
			filter := newFilter(t, config(t.TempDir()), middlewaretest.New())
			acked, nacked := false, false

			filter.handleMessage(middleware.Message{Body: body}, func() { acked = true }, func() { nacked = true })

			if !acked || nacked {
				t.Errorf("acked = %v, nacked = %v; want acked and not requeued", acked, nacked)
			}
		})
	}
}
