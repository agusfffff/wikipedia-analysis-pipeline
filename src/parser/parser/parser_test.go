package parser

import (
	"fmt"
	"testing"

	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/middleware/middlewaretest"
	"tp-wikimedia/common/model"
)

func TestClassesOf(t *testing.T) {
	cases := []struct {
		name     string
		article  model.Article
		expected []articleClass
	}{
		{
			name:     "pre2021 en with bio and abstract hits all three",
			article:  model.Article{DateModified: "2020-12-31", Language: "en", Sections: `[{"name":"Biography"}]`, Abstract: "abs"},
			expected: []articleClass{classQ1, classBio, classAbstract},
		},
		{
			name:     "2021 en bio with abstract is abstract only",
			article:  model.Article{DateModified: "2021-01-01", Language: "en", Sections: `[{"name":"Biography"}]`, Abstract: "abs"},
			expected: []articleClass{classAbstract},
		},
		{
			name:     "pre2021 fr bio without abstract is bio only",
			article:  model.Article{DateModified: "2020-01-01", Language: "fr", Sections: `[{"name":"Biographie"}]`, Abstract: ""},
			expected: []articleClass{classBio},
		},
		{
			name:     "pre2021 en without bio or abstract is q1 only",
			article:  model.Article{DateModified: "2020-01-01", Language: "en", Sections: `[]`, Abstract: " "},
			expected: []articleClass{classQ1},
		},
		{
			name:     "invalid sections json means no bio",
			article:  model.Article{DateModified: "2020-01-01", Language: "en", Sections: "not json", Abstract: "abs"},
			expected: []articleClass{classQ1, classAbstract},
		},
		{
			name:     "other language with abstract is not classified",
			article:  model.Article{DateModified: "2020-01-01", Language: "de", Sections: `[]`, Abstract: "abs"},
			expected: nil,
		},
		{
			name:     "rfc3339 date format",
			article:  model.Article{DateModified: "2020-06-01T10:00:00Z", Language: "en", Sections: `[]`, Abstract: "abs"},
			expected: []articleClass{classQ1, classAbstract},
		},
		{
			name:     "epoch millis in 2020 is pre2021",
			article:  model.Article{DateModified: "1577836800000", Language: "en", Sections: `[]`, Abstract: "abs"},
			expected: []articleClass{classQ1, classAbstract},
		},
		{
			name:     "epoch millis in 2021 is not pre2021",
			article:  model.Article{DateModified: "1609459200000", Language: "en", Sections: `[]`, Abstract: "abs"},
			expected: []articleClass{classAbstract},
		},
		{
			name:     "unparseable date means not pre2021",
			article:  model.Article{DateModified: "fecha-rara", Language: "en", Sections: `[]`, Abstract: "abs"},
			expected: []articleClass{classAbstract},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := classesOf(tc.article)
			if len(got) != len(tc.expected) {
				t.Fatalf("classesOf(%+v) = %v, want %v", tc.article, got, tc.expected)
			}
			for i, class := range tc.expected {
				if got[i] != class {
					t.Errorf("classesOf(%+v)[%d] = %v, want %v", tc.article, i, got[i], class)
				}
			}
		})
	}
}

func article(date, lang, sections, abstract string) model.Article {
	return model.Article{
		URL:          "https://" + lang + ".wikipedia.org/wiki/Article" + date,
		Name:         "Article " + date,
		DateModified: date,
		Language:     lang,
		Sections:     sections,
		ImageURL:     "https://img/" + lang + date + ".jpg",
		Abstract:     abstract,
	}
}

// articles of a single class
var (
	onlyQ1       = article("2020-01-01", "en", `[]`, "")
	onlyAbstract = article("2021-06-15", "en", `[]`, "abs")
	onlyBio      = article("2020-01-01", "fr", `[{"name":"Biographie"}]`, "")
	allClasses   = article("2020-01-01", "en", `[{"name":"Biography"}]`, "abs")
)

// q2results, wordsShared, top20, sumQ5 and filterQ5: inputs of results_q2,
// words_shared, top20_reducer, sum_q5 and filter_q5, where the parser sends
// its ParsedEOF
type queues struct {
	q1, bio, abstract, q2results, wordsShared, top20, sumQ5, filterQ5 *middlewaretest.FakeMiddleware
}

func newQueues() queues {
	return queues{middlewaretest.New(), middlewaretest.New(), middlewaretest.New(), middlewaretest.New(), middlewaretest.New(), middlewaretest.New(), middlewaretest.New(), middlewaretest.New()}
}

// parser replica 1 of 1 whose log lives in dir, with 1 results_q2 replica
func newParser(t *testing.T, dir string, q queues, resultsQ1 int) *Parser {
	t.Helper()
	return newParserWithQ2(t, dir, q, resultsQ1, 1)
}

func newParserWithQ2(t *testing.T, dir string, q queues, resultsQ1, resultsQ2 int) *Parser {
	t.Helper()
	return newParserWithAll(t, dir, q, resultsQ1, resultsQ2, 1)
}

// partitions: how many Q3 (q3_0, q3_1...) and Q4 (top20_1, top20_2...)
// partitions, and sum_q5 and filter_q5 replicas
func newParserWithAll(t *testing.T, dir string, q queues, resultsQ1, resultsQ2, partitions int) *Parser {
	t.Helper()
	var q3Keys, top20Keys []string
	for j := 0; j < partitions; j++ {
		q3Keys = append(q3Keys, fmt.Sprintf("q3_%d", j))
		top20Keys = append(top20Keys, fmt.Sprintf("top20_%d", j+1))
	}
	finals := Finals{
		ResultsQ2:     q.q2results,
		WordsSharedQ3: Partitions{EOFExchange: q.wordsShared, Keys: q3Keys},
		Top20Q4:       Partitions{EOFExchange: q.top20, Keys: top20Keys},
		SumQ5:         Replicas{EOFExchange: q.sumQ5, Quantity: partitions},
		FilterQ5:      Replicas{EOFExchange: q.filterQ5, Quantity: partitions},
	}
	p, err := New([ClassCount]middleware.Middleware{q.q1, q.bio, q.abstract}, finals, dir, 1, 1, resultsQ1, resultsQ2)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = p.log.Close() })
	return p
}

func batch(t *testing.T, client string, k uint32, articles ...model.Article) middleware.Message {
	t.Helper()
	msg, err := inner.SerializeArticlesBatch(client, articles, false, k)
	if err != nil {
		t.Fatalf("serializing batch: %v", err)
	}
	return *msg
}

// the EOF the gateway sends: expected batches for this parser replica
func gatewayEOF(t *testing.T, client string, expected uint32) middleware.Message {
	t.Helper()
	msg, err := inner.SerializeArticlesEOF(client, "gateway:"+client, expected)
	if err != nil {
		t.Fatalf("serializing EOF: %v", err)
	}
	return *msg
}

func process(t *testing.T, p *Parser, msgs ...middleware.Message) {
	t.Helper()
	for _, msg := range msgs {
		if err := p.process(msg); err != nil {
			t.Fatalf("process: %v", err)
		}
	}
}

type parsedEOF struct {
	key               string
	q1, bio, abstract uint32
}

// the ParsedEOF published on a queue, in order
func parsedEOFs(t *testing.T, fake *middlewaretest.FakeMiddleware) []parsedEOF {
	t.Helper()
	var eofs []parsedEOF
	for _, s := range fake.GetSent() {
		if inner.MessageType(&s.Msg) != inner.MsgParsedEOF {
			continue
		}
		_, _, q1, bio, abstract, err := inner.DeserializeParsedEOF(&s.Msg)
		if err != nil {
			t.Fatalf("deserializing ParsedEOF: %v", err)
		}
		eofs = append(eofs, parsedEOF{s.Key, q1, bio, abstract})
	}
	return eofs
}

func dataBatches(fake *middlewaretest.FakeMiddleware) []middlewaretest.Sent {
	var batches []middlewaretest.Sent
	for _, s := range fake.GetSent() {
		if inner.MessageType(&s.Msg) == inner.MsgParsedArticlesBatch {
			batches = append(batches, s)
		}
	}
	return batches
}

func TestPublishesEachClassWithOnlyItsFields(t *testing.T) {
	q := newQueues()
	p := newParser(t, t.TempDir(), q, 1)

	process(t, p, batch(t, "c1", 1, allClasses))

	for class, fake := range map[articleClass]*middlewaretest.FakeMiddleware{classQ1: q.q1, classBio: q.bio, classAbstract: q.abstract} {
		sent := dataBatches(fake)
		if len(sent) != 1 {
			t.Fatalf("%s: published %d batches, want 1", class, len(sent))
		}
		_, _, k, got, _, err := inner.DeserializeParsedArticlesBatchWithSeq(&sent[0].Msg)
		if err != nil {
			t.Fatalf("%s: deserializing: %v", class, err)
		}
		if k != 1 || len(got) != 1 || got[0] != project(class, allClasses) {
			t.Errorf("%s: got k %d and %+v, want k 1 and %+v", class, k, got, project(class, allClasses))
		}
	}
}

func TestSkipsClassesWithoutData(t *testing.T) {
	q := newQueues()
	p := newParser(t, t.TempDir(), q, 1)

	process(t, p, batch(t, "c1", 1, onlyQ1))

	if len(dataBatches(q.bio)) != 0 || len(dataBatches(q.abstract)) != 0 {
		t.Errorf("published to bio or abstract for a Q1-only batch")
	}
}

func TestQ1BatchGoesToTheReplicaOfItsK(t *testing.T) {
	q := newQueues()
	p := newParser(t, t.TempDir(), q, 2)

	process(t, p, batch(t, "c1", 2, onlyQ1))

	if sent := dataBatches(q.q1); len(sent) != 1 || sent[0].Key != "2" {
		t.Errorf("Q1 batch sent = %+v, want one with key 2", sent)
	}
}

func TestClosesWithWhatEachResultsQ1ReplicaGot(t *testing.T) {
	q := newQueues()
	p := newParser(t, t.TempDir(), q, 2)

	// k 1 and 3 go to replica 1, k 2 to replica 2
	process(t, p,
		batch(t, "c1", 1, onlyQ1),
		batch(t, "c1", 2, onlyQ1),
		batch(t, "c1", 3, onlyQ1),
		gatewayEOF(t, "c1", 3))

	eofs := parsedEOFs(t, q.q1)
	if len(eofs) != 2 || eofs[0] != (parsedEOF{"1", 2, 0, 0}) || eofs[1] != (parsedEOF{"2", 1, 0, 0}) {
		t.Errorf("Q1 ParsedEOF = %+v, want replica 1 with 2 and replica 2 with 1", eofs)
	}
}

func TestBatchesWithoutQ1DoNotCount(t *testing.T) {
	q := newQueues()
	p := newParser(t, t.TempDir(), q, 1)

	process(t, p, batch(t, "c1", 1, onlyQ1), batch(t, "c1", 2, onlyAbstract), gatewayEOF(t, "c1", 2))

	if eofs := parsedEOFs(t, q.q1); len(eofs) != 1 || eofs[0].q1 != 1 {
		t.Errorf("Q1 ParsedEOF = %+v, want q1 = 1", eofs)
	}
}

// k 1 and 3 go to sum_q5 replica 1, k 2 to replica 2 (as count_words routes them)
func TestClosesWithWhatEachSumQ5ReplicaGot(t *testing.T) {
	q := newQueues()
	p := newParserWithAll(t, t.TempDir(), q, 1, 1, 2)

	process(t, p, batch(t, "c1", 1, allClasses), batch(t, "c1", 2, onlyAbstract), batch(t, "c1", 3, onlyAbstract), gatewayEOF(t, "c1", 3))

	eofs := parsedEOFs(t, q.sumQ5)
	if len(eofs) != 2 || eofs[0] != (parsedEOF{"1", 0, 0, 2}) || eofs[1] != (parsedEOF{"2", 0, 0, 1}) {
		t.Errorf("Q5 ParsedEOF = %+v, want replica 1 with 2 and replica 2 with 1", eofs)
	}
}

// filter_q5 gets the same k as sum_q5 (count_words sends every k to both)
func TestClosesWithWhatEachFilterQ5ReplicaGot(t *testing.T) {
	q := newQueues()
	p := newParserWithAll(t, t.TempDir(), q, 1, 1, 2)

	process(t, p, batch(t, "c1", 1, allClasses), batch(t, "c1", 2, onlyAbstract), batch(t, "c1", 3, onlyAbstract), gatewayEOF(t, "c1", 3))

	eofs := parsedEOFs(t, q.filterQ5)
	if len(eofs) != 2 || eofs[0] != (parsedEOF{"1", 0, 0, 2}) || eofs[1] != (parsedEOF{"2", 0, 0, 1}) {
		t.Errorf("filter_q5 ParsedEOF = %+v, want replica 1 with 2 and replica 2 with 1", eofs)
	}
}

// the tokenizer drops it: the ParsedEOF goes straight to sum_q5 and filter_q5
func TestAbstractGetsNoParsedEOF(t *testing.T) {
	q := newQueues()
	p := newParser(t, t.TempDir(), q, 1)

	process(t, p, batch(t, "c1", 1, onlyAbstract), gatewayEOF(t, "c1", 1))

	if eofs := parsedEOFs(t, q.abstract); len(eofs) != 0 {
		t.Errorf("abstract ParsedEOF = %+v, want none", eofs)
	}
}

func TestClosesWithWhatEachResultsQ2ReplicaGot(t *testing.T) {
	q := newQueues()
	p := newParserWithQ2(t, t.TempDir(), q, 1, 2)

	// k 1 and 3 go to replica 1, k 2 to replica 2
	process(t, p,
		batch(t, "c1", 1, onlyBio),
		batch(t, "c1", 2, onlyBio),
		batch(t, "c1", 3, onlyBio),
		gatewayEOF(t, "c1", 3))

	eofs := parsedEOFs(t, q.q2results)
	if len(eofs) != 2 || eofs[0] != (parsedEOF{"1", 0, 2, 0}) || eofs[1] != (parsedEOF{"2", 0, 1, 0}) {
		t.Errorf("Q2 ParsedEOF = %+v, want replica 1 with 2 and replica 2 with 1", eofs)
	}
}

// results_q2 waits for every parser: a replica without bio still needs its
// ParsedEOF, or it never closes
func TestResultsQ2ReplicaWithoutBioStillGetsItsParsedEOF(t *testing.T) {
	q := newQueues()
	p := newParserWithQ2(t, t.TempDir(), q, 1, 2)

	process(t, p, batch(t, "c1", 1, onlyQ1), gatewayEOF(t, "c1", 1))

	eofs := parsedEOFs(t, q.q2results)
	if len(eofs) != 2 || eofs[0] != (parsedEOF{"1", 0, 0, 0}) || eofs[1] != (parsedEOF{"2", 0, 0, 0}) {
		t.Errorf("Q2 ParsedEOF = %+v, want bio = 0 for replicas 1 and 2", eofs)
	}
}

// every partition gets every abstract batch, so each one gets the total
func TestSendsTheAbstractTotalToEveryQ3Partition(t *testing.T) {
	q := newQueues()
	p := newParserWithAll(t, t.TempDir(), q, 1, 1, 2)

	process(t, p, batch(t, "c1", 1, allClasses), batch(t, "c1", 2, onlyAbstract), batch(t, "c1", 3, onlyQ1), gatewayEOF(t, "c1", 3))

	eofs := parsedEOFs(t, q.wordsShared)
	if len(eofs) != 2 || eofs[0] != (parsedEOF{"q3_0", 0, 0, 2}) || eofs[1] != (parsedEOF{"q3_1", 0, 0, 2}) {
		t.Errorf("Q3 ParsedEOF = %+v, want abstract = 2 for q3_0 and q3_1", eofs)
	}
}

func TestQ3PartitionGetsItsParsedEOFWithoutAbstract(t *testing.T) {
	q := newQueues()
	p := newParserWithAll(t, t.TempDir(), q, 1, 1, 2)

	process(t, p, batch(t, "c1", 1, onlyQ1), gatewayEOF(t, "c1", 1))

	eofs := parsedEOFs(t, q.wordsShared)
	if len(eofs) != 2 || eofs[0] != (parsedEOF{"q3_0", 0, 0, 0}) || eofs[1] != (parsedEOF{"q3_1", 0, 0, 0}) {
		t.Errorf("Q3 ParsedEOF = %+v, want abstract = 0 for q3_0 and q3_1", eofs)
	}
}

func TestSendsTheAbstractTotalToEveryTop20Partition(t *testing.T) {
	q := newQueues()
	p := newParserWithAll(t, t.TempDir(), q, 1, 1, 2)

	process(t, p, batch(t, "c1", 1, allClasses), batch(t, "c1", 2, onlyAbstract), batch(t, "c1", 3, onlyQ1), gatewayEOF(t, "c1", 3))

	eofs := parsedEOFs(t, q.top20)
	if len(eofs) != 2 || eofs[0] != (parsedEOF{"top20_1", 0, 0, 2}) || eofs[1] != (parsedEOF{"top20_2", 0, 0, 2}) {
		t.Errorf("Q4 ParsedEOF = %+v, want abstract = 2 for top20_1 and top20_2", eofs)
	}
}

func TestTop20PartitionGetsItsParsedEOFWithoutAbstract(t *testing.T) {
	q := newQueues()
	p := newParserWithAll(t, t.TempDir(), q, 1, 1, 2)

	process(t, p, batch(t, "c1", 1, onlyQ1), gatewayEOF(t, "c1", 1))

	eofs := parsedEOFs(t, q.top20)
	if len(eofs) != 2 || eofs[0] != (parsedEOF{"top20_1", 0, 0, 0}) || eofs[1] != (parsedEOF{"top20_2", 0, 0, 0}) {
		t.Errorf("Q4 ParsedEOF = %+v, want abstract = 0 for top20_1 and top20_2", eofs)
	}
}

func TestBioParsedEOFDoesNotGoThroughTheDownloader(t *testing.T) {
	q := newQueues()
	p := newParser(t, t.TempDir(), q, 1)

	process(t, p, batch(t, "c1", 1, onlyBio), gatewayEOF(t, "c1", 1))

	if eofs := parsedEOFs(t, q.bio); len(eofs) != 0 {
		t.Errorf("ParsedEOF sent to the bio queue: %+v", eofs)
	}
}

func TestRepeatedBatchCountsOnce(t *testing.T) {
	q := newQueues()
	p := newParser(t, t.TempDir(), q, 1)

	process(t, p, batch(t, "c1", 1, onlyQ1), batch(t, "c1", 1, onlyQ1), gatewayEOF(t, "c1", 1))

	if eofs := parsedEOFs(t, q.q1); len(eofs) != 1 || eofs[0].q1 != 1 {
		t.Errorf("Q1 ParsedEOF = %+v, want q1 = 1", eofs)
	}
}

func TestDoesNotCloseBeforeEveryBatch(t *testing.T) {
	q := newQueues()
	p := newParser(t, t.TempDir(), q, 1)

	process(t, p, gatewayEOF(t, "c1", 2), batch(t, "c1", 1, onlyQ1))

	if eofs := parsedEOFs(t, q.q1); len(eofs) != 0 {
		t.Errorf("closed with 1 of 2 batches: %+v", eofs)
	}
}

func TestClientWithoutBatchesCloses(t *testing.T) {
	q := newQueues()
	p := newParser(t, t.TempDir(), q, 1)

	process(t, p, gatewayEOF(t, "c1", 0))

	if eofs := parsedEOFs(t, q.q1); len(eofs) != 1 || eofs[0].q1 != 0 {
		t.Errorf("Q1 ParsedEOF = %+v, want one with q1 = 0", eofs)
	}
}

func TestRepeatedEOFAfterClosingSendsNothing(t *testing.T) {
	q := newQueues()
	p := newParser(t, t.TempDir(), q, 1)

	process(t, p, gatewayEOF(t, "c1", 0), gatewayEOF(t, "c1", 0))

	if eofs := parsedEOFs(t, q.q1); len(eofs) != 1 {
		t.Errorf("sent %d Q1 ParsedEOF, want 1", len(eofs))
	}
}

func TestCountsSurviveARestart(t *testing.T) {
	dir := t.TempDir()
	first := newParser(t, dir, newQueues(), 1)
	process(t, first, batch(t, "c1", 1, onlyQ1))
	_ = first.log.Close()

	q := newQueues()
	second := newParser(t, dir, q, 1)
	process(t, second, gatewayEOF(t, "c1", 1))

	if eofs := parsedEOFs(t, q.q1); len(eofs) != 1 || eofs[0].q1 != 1 {
		t.Errorf("Q1 ParsedEOF after restart = %+v, want q1 = 1", eofs)
	}
}

func TestBioCountsSurviveARestart(t *testing.T) {
	dir := t.TempDir()
	first := newParser(t, dir, newQueues(), 1)
	process(t, first, batch(t, "c1", 1, onlyBio))
	_ = first.log.Close()

	q := newQueues()
	second := newParser(t, dir, q, 1)
	process(t, second, gatewayEOF(t, "c1", 1))

	if eofs := parsedEOFs(t, q.q2results); len(eofs) != 1 || eofs[0].bio != 1 {
		t.Errorf("Q2 ParsedEOF after restart = %+v, want bio = 1", eofs)
	}
}

func TestBatchIsSavedOnlyAfterItWasPublished(t *testing.T) {
	q := newQueues()
	p := newParser(t, t.TempDir(), q, 1)

	q.q1.FailSends(1)
	if err := p.process(batch(t, "c1", 1, onlyQ1)); err == nil {
		t.Fatal("process succeeded, want error so the batch is requeued")
	}
	process(t, p, batch(t, "c1", 1, onlyQ1)) // the redelivery

	if sent := dataBatches(q.q1); len(sent) != 1 {
		t.Errorf("published %d Q1 batches, want the redelivery to publish it", len(sent))
	}
}

func TestAbortIsForwardedToEveryDestination(t *testing.T) {
	q := newQueues()
	p := newParser(t, t.TempDir(), q, 2)
	abort, err := inner.SerializeClientAbort("c1")
	if err != nil {
		t.Fatalf("serializing abort: %v", err)
	}

	process(t, p, *abort)

	q1 := q.q1.GetSent()
	if len(q1) != 2 || q1[0].Key != "1" || q1[1].Key != "2" {
		t.Errorf("Q1 abort sent = %+v, want one per results_q1 replica", q1)
	}
	if len(q.bio.GetSent()) != 1 || len(q.abstract.GetSent()) != 1 {
		t.Errorf("abort not forwarded to bio and abstract")
	}
}

func TestAbortedClientDoesNotClose(t *testing.T) {
	q := newQueues()
	p := newParser(t, t.TempDir(), q, 1)
	abort, err := inner.SerializeClientAbort("c1")
	if err != nil {
		t.Fatalf("serializing abort: %v", err)
	}

	process(t, p, batch(t, "c1", 1, onlyQ1), *abort, gatewayEOF(t, "c1", 1))

	if eofs := parsedEOFs(t, q.q1); len(eofs) != 0 {
		t.Errorf("sent ParsedEOF for an aborted client: %+v", eofs)
	}
}

// a message that cannot be read never will: it is acked and dropped instead
// of being requeued forever
func TestMalformedMessageIsAckedAndDropped(t *testing.T) {
	for name, body := range map[string]string{
		"empty":           "",
		"truncated batch": string([]byte{inner.MsgArticlesBatch, 0, 0}),
		"truncated abort": string([]byte{inner.MsgClientAbort, 0, 0}),
	} {
		t.Run(name, func(t *testing.T) {
			p := newParser(t, t.TempDir(), newQueues(), 1)
			acked, nacked := false, false

			p.handleMessage(middleware.Message{Body: body}, func() { acked = true }, func() { nacked = true })

			if !acked || nacked {
				t.Errorf("acked = %v, nacked = %v; want acked and not requeued", acked, nacked)
			}
		})
	}
}
