package sum

import (
	"testing"

	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/middleware/middlewaretest"
)

// what count_words sends for batch k: words and articles before 2021
func countWordsSum(t *testing.T, clientId string, k uint32, words, articles int64) middleware.Message {
	t.Helper()
	msg, err := inner.SerializeCountWordsSumWithSeq(clientId, 1, k, words, articles, false, 0)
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

func abort(t *testing.T, clientId string) middleware.Message {
	t.Helper()
	msg, err := inner.SerializeClientAbort(clientId)
	if err != nil {
		t.Fatal(err)
	}
	return *msg
}

// replica 1 of 1, with 1 joiner, whose log lives in dir
func config(dir string, parsers int) SumConfig {
	return SumConfig{Id: 1, SumQuantity: 1, ParserQuantity: parsers, JoinQuantity: 1, JoinPrefix: "agg", StateDir: dir}
}

func newSum(t *testing.T, c SumConfig, join middleware.Middleware) *Sum {
	t.Helper()
	sum, err := NewSum(c, middlewaretest.New(), join)
	if err != nil {
		t.Fatalf("NewSum: %v", err)
	}
	t.Cleanup(func() { _ = sum.log.Close() })
	return sum
}

func process(t *testing.T, sum *Sum, msgs ...middleware.Message) {
	t.Helper()
	for _, msg := range msgs {
		if err := sum.process(msg); err != nil {
			t.Fatalf("process: %v", err)
		}
	}
}

type sentPartial struct {
	key      string
	clientId string
	replica  int
	sum, n   int64
}

func partials(t *testing.T, join *middlewaretest.FakeMiddleware) []sentPartial {
	t.Helper()
	var got []sentPartial
	for _, s := range join.GetSent() {
		if inner.MessageType(&s.Msg) != inner.MsgSumQ5Partial {
			continue
		}
		clientId, replica, sum, n, err := inner.DeserializeSumQ5Partial(&s.Msg)
		if err != nil {
			t.Fatalf("deserializing partial: %v", err)
		}
		got = append(got, sentPartial{s.Key, clientId, replica, sum, n})
	}
	return got
}

func TestSumSendsTheSumOfEveryBatch(t *testing.T) {
	join := middlewaretest.New()
	sum := newSum(t, config(t.TempDir(), 1), join)

	process(t, sum, countWordsSum(t, "c1", 1, 10, 2), countWordsSum(t, "c1", 2, 5, 1), parsedEOF(t, "c1", 1, 2))

	got := partials(t, join)
	if len(got) != 1 || got[0] != (sentPartial{"agg_1", "c1", 1, 15, 3}) {
		t.Errorf("partials = %+v, want c1 with sum 15 and n 3", got)
	}
}

func TestSumWaitsForTheParsedEOFOfEveryParser(t *testing.T) {
	join := middlewaretest.New()
	sum := newSum(t, config(t.TempDir(), 2), join)

	process(t, sum, countWordsSum(t, "c1", 1, 10, 2), parsedEOF(t, "c1", 1, 1))
	if got := partials(t, join); len(got) != 0 {
		t.Fatalf("sent %+v before parser 2's ParsedEOF", got)
	}

	process(t, sum, parsedEOF(t, "c1", 2, 0))
	if got := partials(t, join); len(got) != 1 {
		t.Errorf("partials = %+v, want one after both ParsedEOF", got)
	}
}

func TestSumWaitsForBatchesThatArriveAfterTheEOF(t *testing.T) {
	join := middlewaretest.New()
	sum := newSum(t, config(t.TempDir(), 1), join)

	process(t, sum, parsedEOF(t, "c1", 1, 1))
	if got := partials(t, join); len(got) != 0 {
		t.Fatalf("sent %+v before the batch", got)
	}

	process(t, sum, countWordsSum(t, "c1", 1, 10, 2))
	if got := partials(t, join); len(got) != 1 || got[0].sum != 10 {
		t.Errorf("partials = %+v, want sum 10", got)
	}
}

func TestSumCountsARepeatedBatchOnce(t *testing.T) {
	join := middlewaretest.New()
	sum := newSum(t, config(t.TempDir(), 1), join)

	process(t, sum, countWordsSum(t, "c1", 1, 10, 2), countWordsSum(t, "c1", 1, 10, 2), countWordsSum(t, "c1", 2, 5, 1), parsedEOF(t, "c1", 1, 2))

	if got := partials(t, join); len(got) != 1 || got[0].sum != 15 || got[0].n != 3 {
		t.Errorf("partials = %+v, want sum 15 and n 3", got)
	}
}

// a batch redelivered after the client closed does not send the partial again
func TestSumIgnoresMessagesOfAFinishedClient(t *testing.T) {
	join := middlewaretest.New()
	sum := newSum(t, config(t.TempDir(), 1), join)

	process(t, sum, countWordsSum(t, "c1", 1, 10, 2), parsedEOF(t, "c1", 1, 1))
	process(t, sum, countWordsSum(t, "c1", 1, 10, 2), parsedEOF(t, "c1", 1, 1))

	if got := partials(t, join); len(got) != 1 {
		t.Errorf("partials = %+v, want one", got)
	}
}

// replica 2 of 2 gets batch 2 and 4: it closes with them
func TestSumReplicaClosesWithItsOwnBatches(t *testing.T) {
	join := middlewaretest.New()
	c := config(t.TempDir(), 1)
	c.Id, c.SumQuantity = 2, 2
	sum := newSum(t, c, join)

	process(t, sum, countWordsSum(t, "c1", 2, 10, 2), countWordsSum(t, "c1", 4, 5, 1), parsedEOF(t, "c1", 1, 2))

	if got := partials(t, join); len(got) != 1 || got[0] != (sentPartial{"agg_1", "c1", 2, 15, 3}) {
		t.Errorf("partials = %+v, want replica 2 with sum 15 and n 3", got)
	}
}

func TestSumSurvivesARestart(t *testing.T) {
	dir := t.TempDir()
	first := newSum(t, config(dir, 1), middlewaretest.New())
	process(t, first, countWordsSum(t, "c1", 1, 10, 2))
	_ = first.log.Close()

	join := middlewaretest.New()
	second := newSum(t, config(dir, 1), join)
	process(t, second, countWordsSum(t, "c1", 2, 5, 1), parsedEOF(t, "c1", 1, 2))

	if got := partials(t, join); len(got) != 1 || got[0].sum != 15 || got[0].n != 3 {
		t.Errorf("partials = %+v, want sum 15 and n 3 after the restart", got)
	}
}

func TestSumAbortIsForwardedToEveryJoinAndDropsTheClient(t *testing.T) {
	join := middlewaretest.New()
	c := config(t.TempDir(), 1)
	c.JoinQuantity = 2
	sum := newSum(t, c, join)

	process(t, sum, countWordsSum(t, "c1", 1, 10, 2), abort(t, "c1"), parsedEOF(t, "c1", 1, 1))

	sent := join.GetSent()
	if len(sent) != 2 || sent[0].Key != "agg_1" || sent[1].Key != "agg_2" {
		t.Fatalf("sent = %+v, want the abort to agg_1 and agg_2", sent)
	}
	if got := partials(t, join); len(got) != 0 {
		t.Errorf("partials = %+v, want none after the abort", got)
	}
}

// a message that cannot be read: it is acked and dropped instead
// of being requeued forever
func TestSumDropsMalformedMessages(t *testing.T) {
	for name, body := range map[string]string{
		"empty":           "",
		"truncated batch": string([]byte{inner.MsgCountWordsSum, 0, 0}),
		"truncated EOF":   string([]byte{inner.MsgParsedEOF, 0, 0}),
	} {
		t.Run(name, func(t *testing.T) {
			sum := newSum(t, config(t.TempDir(), 1), middlewaretest.New())
			acked, nacked := false, false

			sum.handleMessage(middleware.Message{Body: body}, func() { acked = true }, func() { nacked = true })

			if !acked || nacked {
				t.Errorf("acked = %v, nacked = %v; want acked and not requeued", acked, nacked)
			}
		})
	}
}
