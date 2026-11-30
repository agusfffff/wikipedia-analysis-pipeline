package words_shared

import (
	"strings"
	"testing"

	"tp-wikimedia/common/binio"
	"tp-wikimedia/common/messageprotocol/external"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/middleware/middlewaretest"
	"tp-wikimedia/common/model"
)

// partition 0 of 1 whose log lives in dir
func newNode(t *testing.T, dir string, parsers int, output *middlewaretest.FakeMiddleware) *WordsShared {
	t.Helper()
	wordsShared, err := NewWordsShared(WordsSharedConfig{PartitionID: 0, PartitionsR: 1, ParserQuantity: parsers, StateDir: dir}, middlewaretest.New(), output)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = wordsShared.log.Close() })
	return wordsShared
}

// a word with the languages it appeared in, in batch k
func pair(word string, languages ...string) inner.WordLanguagesPair {
	return inner.WordLanguagesPair{Word: word, Languages: languages}
}

// what split_words sends for batch k
func batch(t *testing.T, client string, k uint32, pairs ...inner.WordLanguagesPair) middleware.Message {
	t.Helper()
	msg, err := inner.SerializeSplitWordsBatchWithSeq(client, 1, k, pairs, false, 0)
	if err != nil {
		t.Fatalf("serializing batch: %v", err)
	}
	return *msg
}

// what parser replica sent with abstract
func parsedEOF(t *testing.T, client string, parser int, abstract uint32) middleware.Message {
	t.Helper()
	msg, err := inner.SerializeParsedEOF(client, parser, 0, 0, abstract)
	if err != nil {
		t.Fatalf("serializing ParsedEOF: %v", err)
	}
	return *msg
}

func process(t *testing.T, wordsShared *WordsShared, msgs ...middleware.Message) {
	t.Helper()
	for _, msg := range msgs {
		if err := wordsShared.process(msg); err != nil {
			t.Fatalf("process: %v", err)
		}
	}
}

type result struct {
	client string
	seq    uint32
	words  []string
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
		client, query, _, seq, _, payload, err := inner.DeserializeQueryResultWithSeq(&s.Msg)
		if err != nil {
			t.Fatalf("deserializing result: %v", err)
		}
		if query != model.Query3 {
			t.Fatalf("query = %d, want Query3", query)
		}
		results = append(results, result{client: client, seq: seq, words: wordsOf(t, payload)})
	}
	return results, ends
}

func wordsOf(t *testing.T, payload string) []string {
	t.Helper()
	r := strings.NewReader(payload)
	var words []string
	for r.Len() > 0 {
		if _, err := external.ReadMsgType(r); err != nil {
			t.Fatalf("reading payload type: %v", err)
		}
		q3, err := external.ReadResultQ3(r)
		if err != nil {
			t.Fatalf("reading Q3 result: %v", err)
		}
		words = append(words, q3.Word)
	}
	return words
}

// every word published, in order
func allWords(results []result) string {
	var words []string
	for _, r := range results {
		words = append(words, r.words...)
	}
	return strings.Join(words, ",")
}

func TestWordInBothLanguagesIsPublished(t *testing.T) {
	output := middlewaretest.New()
	wordsShared := newNode(t, t.TempDir(), 1, output)

	process(t, wordsShared, batch(t, "c1", 1, pair("hola", "en", "fr")), parsedEOF(t, "c1", 1, 1))

	results, ends := published(t, output)
	if allWords(results) != "hola" || ends != 1 {
		t.Errorf("published %q and %d ends, want hola and 1", allWords(results), ends)
	}
}

func TestWordInBothLanguagesAcrossBatchesIsPublished(t *testing.T) {
	output := middlewaretest.New()
	wordsShared := newNode(t, t.TempDir(), 1, output)

	process(t, wordsShared, batch(t, "c1", 1, pair("hola", "en")), batch(t, "c1", 2, pair("hola", "fr")), parsedEOF(t, "c1", 1, 2))

	if results, _ := published(t, output); allWords(results) != "hola" {
		t.Errorf("published %q, want hola", allWords(results))
	}
}

func TestWordInOneLanguageIsNotPublished(t *testing.T) {
	output := middlewaretest.New()
	wordsShared := newNode(t, t.TempDir(), 1, output)

	process(t, wordsShared, batch(t, "c1", 1, pair("hola", "en"), pair("chau", "fr")), parsedEOF(t, "c1", 1, 1))

	results, ends := published(t, output)
	if len(results) != 0 || ends != 1 {
		t.Errorf("published %+v and %d ends, want no results and the end", results, ends)
	}
}

func TestEachBatchPublishesTheWordsItCompleted(t *testing.T) {
	output := middlewaretest.New()
	wordsShared := newNode(t, t.TempDir(), 1, output)

	process(t, wordsShared, batch(t, "c1", 1, pair("a", "en", "fr")), batch(t, "c1", 2, pair("b", "en", "fr")), parsedEOF(t, "c1", 1, 2))

	results, _ := published(t, output)
	if len(results) != 2 || results[0].seq != 1 || results[0].words[0] != "a" || results[1].seq != 2 || results[1].words[0] != "b" {
		t.Errorf("results = %+v, want seq 1 with a and seq 2 with b", results)
	}
}

func TestWordIsPublishedOnceInTheBatchThatCompletedIt(t *testing.T) {
	output := middlewaretest.New()
	wordsShared := newNode(t, t.TempDir(), 1, output)

	process(t, wordsShared,
		batch(t, "c1", 1, pair("hola", "en")),
		batch(t, "c1", 2, pair("hola", "fr")),
		batch(t, "c1", 3, pair("hola", "en", "fr")),
		parsedEOF(t, "c1", 1, 3))

	results, _ := published(t, output)
	if len(results) != 1 || results[0].seq != 2 || allWords(results) != "hola" {
		t.Errorf("results = %+v, want hola once with seq 2", results)
	}
}

// the log keeps only what changes the words: a word already seen with the
// same languages adds nothing
func TestEffectHasOnlyTheWordsThatChanged(t *testing.T) {
	wordsShared := newNode(t, t.TempDir(), 1, middlewaretest.New())
	process(t, wordsShared, batch(t, "c1", 1, pair("hola", "en")))

	effect := wordsShared.changes("c1", []inner.WordLanguagesPair{pair("hola", "en"), pair("chau", "fr")})

	r := binio.NewReader(effect)
	n, word, langs := r.ReadUint32(), r.ReadString(), r.ReadUint8()
	if n != 1 || word != "chau" || langs != langFr {
		t.Errorf("effect = %d words, first %q with %b; want only chau in fr", n, word, langs)
	}
}

func TestRepeatedBatchCountsOnce(t *testing.T) {
	output := middlewaretest.New()
	wordsShared := newNode(t, t.TempDir(), 1, output)

	process(t, wordsShared, batch(t, "c1", 1, pair("hola", "en")), batch(t, "c1", 1, pair("hola", "en")), parsedEOF(t, "c1", 1, 2))

	if sent := output.GetSent(); len(sent) != 0 {
		t.Errorf("closed with 1 of 2 batches, published %d messages", len(sent))
	}
}

func TestParsedEOFBeforeTheDataDoesNotClose(t *testing.T) {
	output := middlewaretest.New()
	wordsShared := newNode(t, t.TempDir(), 1, output)

	process(t, wordsShared, parsedEOF(t, "c1", 1, 1))
	if sent := output.GetSent(); len(sent) != 0 {
		t.Fatalf("published %d messages before the batch arrived, want 0", len(sent))
	}

	process(t, wordsShared, batch(t, "c1", 1, pair("hola", "en", "fr")))
	if results, ends := published(t, output); allWords(results) != "hola" || ends != 1 {
		t.Errorf("published %q and %d ends, want hola and 1", allWords(results), ends)
	}
}

func TestWaitsForEveryParser(t *testing.T) {
	output := middlewaretest.New()
	wordsShared := newNode(t, t.TempDir(), 2, output)

	process(t, wordsShared, batch(t, "c1", 1, pair("hola", "en", "fr")), parsedEOF(t, "c1", 1, 1))
	if sent := output.GetSent(); len(sent) != 0 {
		t.Fatalf("closed with 1 of 2 parsers, published %d messages", len(sent))
	}

	process(t, wordsShared, parsedEOF(t, "c1", 2, 0))
	if _, ends := published(t, output); ends != 1 {
		t.Errorf("query ends = %d, want 1", ends)
	}
}

func TestClientWithoutAbstractBatchesStillEnds(t *testing.T) {
	output := middlewaretest.New()
	wordsShared := newNode(t, t.TempDir(), 1, output)

	process(t, wordsShared, parsedEOF(t, "c1", 1, 0))

	if results, ends := published(t, output); len(results) != 0 || ends != 1 {
		t.Errorf("published %d results and %d ends, want 0 and 1", len(results), ends)
	}
}

func TestRepeatedParsedEOFAfterClosingPublishesNothing(t *testing.T) {
	output := middlewaretest.New()
	wordsShared := newNode(t, t.TempDir(), 1, output)

	process(t, wordsShared, batch(t, "c1", 1, pair("hola", "en", "fr")), parsedEOF(t, "c1", 1, 1), parsedEOF(t, "c1", 1, 1))

	if sent := output.GetSent(); len(sent) != 2 {
		t.Errorf("published %d messages, want 2 (result + end)", len(sent))
	}
}

func TestKeepsClientsApart(t *testing.T) {
	output := middlewaretest.New()
	wordsShared := newNode(t, t.TempDir(), 1, output)

	process(t, wordsShared, batch(t, "c1", 1, pair("hola", "en")), batch(t, "c2", 1, pair("hola", "fr")), parsedEOF(t, "c1", 1, 1))

	results, ends := published(t, output)
	if len(results) != 0 || ends != 1 {
		t.Errorf("published %+v and %d ends, want c1 with no results (fr came from c2)", results, ends)
	}
}

func TestResultsAreRoutedByClient(t *testing.T) {
	output := middlewaretest.New()
	wordsShared := newNode(t, t.TempDir(), 1, output)

	process(t, wordsShared, batch(t, "c7", 1, pair("hola", "en", "fr")), parsedEOF(t, "c7", 1, 1))

	for _, s := range output.GetSent() {
		if s.Key != "c7" {
			t.Errorf("published with key %q, want c7", s.Key)
		}
	}
}

func TestEndAnnouncesEveryPartition(t *testing.T) {
	output := middlewaretest.New()
	wordsShared, err := NewWordsShared(WordsSharedConfig{PartitionID: 2, PartitionsR: 3, ParserQuantity: 1, StateDir: t.TempDir()}, middlewaretest.New(), output)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = wordsShared.log.Close() })

	process(t, wordsShared, parsedEOF(t, "c1", 1, 0))

	sent := output.GetSent()
	if len(sent) != 1 {
		t.Fatalf("published %d messages, want the end", len(sent))
	}
	replica, total, err := inner.DeserializeQueryEnd(&sent[0].Msg)
	if err != nil {
		t.Fatalf("deserializing end: %v", err)
	}
	if replica != 2 || total != 3 {
		t.Errorf("end = partition %d of %d, want 2 of 3", replica, total)
	}
}

func TestWordsSurviveARestart(t *testing.T) {
	dir := t.TempDir()
	first := newNode(t, dir, 1, middlewaretest.New())
	process(t, first, batch(t, "c1", 1, pair("hola", "en")))
	_ = first.log.Close()

	output := middlewaretest.New()
	second := newNode(t, dir, 1, output)
	process(t, second, batch(t, "c1", 2, pair("hola", "fr")), parsedEOF(t, "c1", 1, 2))

	if results, _ := published(t, output); allWords(results) != "hola" {
		t.Errorf("published %q after restart, want hola", allWords(results))
	}
}

func TestFailedPublishIsRetriedWithoutRepeatingResults(t *testing.T) {
	output := middlewaretest.New()
	wordsShared := newNode(t, t.TempDir(), 1, output)
	process(t, wordsShared, batch(t, "c1", 1, pair("a", "en", "fr")), batch(t, "c1", 2, pair("b", "en", "fr")))

	output.FailSendAt(2) // the result of k = 2
	if err := wordsShared.process(parsedEOF(t, "c1", 1, 2)); err == nil {
		t.Fatal("process succeeded, want error so the message is requeued")
	}
	process(t, wordsShared, parsedEOF(t, "c1", 1, 2)) // the redelivery

	results, ends := published(t, output)
	if len(results) != 2 || ends != 1 {
		t.Errorf("published %d results and %d ends, want 2 and 1 (k 1 not sent again)", len(results), ends)
	}
}

func TestAbortDropsTheClient(t *testing.T) {
	output := middlewaretest.New()
	wordsShared := newNode(t, t.TempDir(), 1, output)
	abort, err := inner.SerializeClientAbort("c1")
	if err != nil {
		t.Fatalf("serializing abort: %v", err)
	}

	process(t, wordsShared, batch(t, "c1", 1, pair("hola", "en", "fr")), *abort, parsedEOF(t, "c1", 1, 1))

	if sent := output.GetSent(); len(sent) != 0 {
		t.Errorf("published %d messages for an aborted client, want 0", len(sent))
	}
}

// a message that cannot be read never will: it is acked and dropped instead
// of being requeued forever
func TestMalformedMessageIsAckedAndDropped(t *testing.T) {
	for name, body := range map[string]string{
		"empty":           "",
		"truncated batch": string([]byte{inner.MsgSplitWordsBatch, 0, 0}),
		"truncated abort": string([]byte{inner.MsgClientAbort, 0, 0}),
	} {
		t.Run(name, func(t *testing.T) {
			wordsShared := newNode(t, t.TempDir(), 1, middlewaretest.New())
			acked, nacked := false, false

			wordsShared.handleMessage(middleware.Message{Body: body}, func() { acked = true }, func() { nacked = true })

			if !acked || nacked {
				t.Errorf("acked = %v, nacked = %v; want acked and not requeued", acked, nacked)
			}
		})
	}
}

// a corrupt effect in the log must not block the client forever: what can be
// read is published and the query still ends
func TestCorruptEffectDoesNotBlockTheClient(t *testing.T) {
	output := middlewaretest.New()
	wordsShared := newNode(t, t.TempDir(), 1, output)
	if _, err := wordsShared.log.Batch("c1", 1, []byte{0, 0, 0, 5}); err != nil { // says 5 words, has none
		t.Fatalf("saving corrupt batch: %v", err)
	}

	process(t, wordsShared, parsedEOF(t, "c1", 1, 1))

	if _, ends := published(t, output); ends != 1 {
		t.Errorf("query ends = %d, want 1", ends)
	}
}
