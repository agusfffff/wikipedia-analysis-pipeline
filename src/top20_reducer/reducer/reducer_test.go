package join

import (
	"strconv"
	"sync"
	"testing"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/middleware/middlewaretest"
	"tp-wikimedia/common/model"
)

// what sum_q4 sends for batch k
func sumBatch(t *testing.T, clientId string, k uint32, pairs ...inner.WordCountPair) middleware.Message {
	t.Helper()
	msg, err := inner.SerializeSumQ4BatchWithSeq(clientId, 1, k, pairs, false, 0)
	if err != nil {
		t.Fatal(err)
	}
	return *msg
}

// what parser replica sent with abstract
func parsedEOF(t *testing.T, clientId string, parser int, abstract uint32) middleware.Message {
	t.Helper()
	msg, err := inner.SerializeParsedEOF(clientId, parser, 0, 0, abstract)
	if err != nil {
		t.Fatal(err)
	}
	return *msg
}

func pair(word string, count uint32) inner.WordCountPair {
	return inner.WordCountPair{Word: word, Count: count}
}

func createReducer(t *testing.T, parsers int) (*middlewaretest.FakeMiddleware, *middlewaretest.FakeMiddleware) {
	t.Helper()
	return runReducer(t, ReducerConfig{Id: 1, ParserQuantity: parsers, JoinPrefix: "join", JoinAmount: 1, StateDir: t.TempDir()})
}

func runReducer(t *testing.T, config ReducerConfig) (*middlewaretest.FakeMiddleware, *middlewaretest.FakeMiddleware) {
	t.Helper()
	input := middlewaretest.New()
	top20 := middlewaretest.New()
	reducer, err := NewReducer(config, input, top20)
	if err != nil {
		t.Fatalf("NewReducer: %v", err)
	}

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := reducer.Run(); err != nil {
			t.Errorf("run: %v", err)
		}
	}()
	t.Cleanup(func() {
		input.StopConsuming()
		wg.Wait()
	})
	return input, top20
}

type localTop struct {
	clientId string
	items    []model.Q4Result
}

func tops(t *testing.T, sent []middlewaretest.Sent) []localTop {
	t.Helper()
	got := make([]localTop, 0, len(sent))
	for i := range sent {
		clientId, partition, items, isEOF, err := inner.DeserializeTop20LocalBatch(&sent[i].Msg)
		if err != nil {
			t.Fatalf("sent: %v", err)
		}
		if partition != 1 || !isEOF {
			t.Errorf("sent: expected partition 1 and EOF, got partition %d eof %v", partition, isEOF)
		}
		got = append(got, localTop{clientId: clientId, items: items})
	}
	return got
}

func TestReducerKeepsOnlyTheTop20(t *testing.T) {
	input, top20 := createReducer(t, 1)

	// "1" -> 1 ... "21" -> 21
	var pairs []inner.WordCountPair
	for i := 1; i <= 21; i++ {
		pairs = append(pairs, pair(strconv.Itoa(i), uint32(i)))
	}
	input.Deliver(sumBatch(t, "client1", 1, pairs...))
	input.Deliver(parsedEOF(t, "client1", 1, 1))

	got := tops(t, middlewaretest.WaitForSent(t, top20, 1))[0].items
	if len(got) != 20 {
		t.Fatalf("expected 20 words, got %d: %v", len(got), got)
	}
	if got[0] != (model.Q4Result{Word: "21", Count: 21}) {
		t.Errorf("expected 21 first, got %v", got[0])
	}
	if got[19] != (model.Q4Result{Word: "2", Count: 2}) {
		t.Errorf("expected 2 last, got %v", got[19])
	}
}

// two words with the same count -> the tie is broken alphabetically
func TestReducerBreaksTie(t *testing.T) {
	input, top20 := createReducer(t, 1)

	input.Deliver(sumBatch(t, "client1", 1, pair("b", 5), pair("a", 5)))
	input.Deliver(parsedEOF(t, "client1", 1, 1))

	got := tops(t, middlewaretest.WaitForSent(t, top20, 1))[0].items
	want := []model.Q4Result{{Word: "a", Count: 5}, {Word: "b", Count: 5}}
	if got[0] != want[0] {
		t.Errorf("expected %v, got %v", want, got)
	}
}

func TestReducerAddsTheCountsOfEveryBatch(t *testing.T) {
	input, top20 := createReducer(t, 2)

	input.Deliver(sumBatch(t, "client1", 1, pair("x", 2), pair("y", 1)))
	input.Deliver(sumBatch(t, "client1", 2, pair("x", 1)))
	input.Deliver(sumBatch(t, "client1", 3, pair("y", 5)))
	input.Deliver(parsedEOF(t, "client1", 1, 2))
	input.Deliver(parsedEOF(t, "client1", 2, 1))

	got := tops(t, middlewaretest.WaitForSent(t, top20, 1))[0].items
	want := []model.Q4Result{{Word: "y", Count: 6}, {Word: "x", Count: 3}}
	if got[0] != want[0] || got[1] != want[1] {
		t.Errorf("expected %v, got %v", want, got)
	}
}

// client1 waits for parser2 eof
func TestReducerWaitsForTheParsedEOFOfEveryParser(t *testing.T) {
	input, top20 := createReducer(t, 2)

	input.Deliver(sumBatch(t, "client1", 1, pair("x", 1)))
	input.Deliver(parsedEOF(t, "client1", 1, 1)) // is missing parser2 eof

	input.Deliver(sumBatch(t, "client2", 1, pair("z", 1)))
	input.Deliver(parsedEOF(t, "client2", 1, 1))
	input.Deliver(parsedEOF(t, "client2", 2, 0))

	got := tops(t, middlewaretest.WaitForSent(t, top20, 1))
	if len(got) != 1 || got[0].clientId != "client2" {
		t.Fatalf("expected only client2 to be sent while client1 waits for parser 2, got %v", got)
	}

	input.Deliver(parsedEOF(t, "client1", 2, 0))
	got = tops(t, middlewaretest.WaitForSent(t, top20, 2))
	if got[1].clientId != "client1" {
		t.Errorf("expected client1 after the ParsedEOF of parser 2, got %v", got[1])
	}
}

func TestReducerWaitsForBatchesThatArriveAfterTheEOF(t *testing.T) {
	input, top20 := createReducer(t, 2)

	// parser 2 announced 2 batches but only 1 arrived before every ParsedEOF
	input.Deliver(sumBatch(t, "client1", 1, pair("x", 1)))
	input.Deliver(sumBatch(t, "client1", 2, pair("y", 1)))
	input.Deliver(parsedEOF(t, "client1", 1, 1)) //parser1 1 batch
	input.Deliver(parsedEOF(t, "client1", 2, 2)) //parser2 2 batches

	input.Deliver(sumBatch(t, "client2", 1, pair("z", 1)))
	input.Deliver(parsedEOF(t, "client2", 1, 1)) // parser1 1 batch
	input.Deliver(parsedEOF(t, "client2", 2, 0)) //parser2 0 batch
	got := tops(t, middlewaretest.WaitForSent(t, top20, 1))
	if got[0].clientId != "client2" {
		t.Fatalf("expected client1 to wait for its missing batch, got %v", got)
	}

	input.Deliver(sumBatch(t, "client1", 3, pair("y", 4))) //final batch
	got = tops(t, middlewaretest.WaitForSent(t, top20, 2))
	want := []model.Q4Result{{Word: "y", Count: 5}, {Word: "x", Count: 1}}
	if got[1].clientId != "client1" || got[1].items[0] != want[0] || got[1].items[1] != want[1] {
		t.Errorf("expected client1 with %v once the late batch arrived, got %v", want, got[1])
	}
}

func TestReducerIgnoresMessagesOfAFinishedClient(t *testing.T) {
	input, top20 := createReducer(t, 1)

	input.Deliver(sumBatch(t, "client1", 1, pair("x", 1)))
	input.Deliver(parsedEOF(t, "client1", 1, 1))
	middlewaretest.WaitForSent(t, top20, 1)

	// a repeated EOF or a late batch must not open client1 again
	input.Deliver(parsedEOF(t, "client1", 1, 1))
	input.Deliver(sumBatch(t, "client1", 1, pair("x", 1)))
	input.Deliver(parsedEOF(t, "client1", 1, 0))

	input.Deliver(sumBatch(t, "client2", 1, pair("z", 1)))
	input.Deliver(parsedEOF(t, "client2", 1, 1))
	got := tops(t, middlewaretest.WaitForSent(t, top20, 2))
	if len(got) != 2 || got[1].clientId != "client2" {
		t.Errorf("expected client1 to be sent once and then client2, got %v", got)
	}
}

func TestReducerRetriesTheTopWhenTheSendFails(t *testing.T) {
	input, top20 := createReducer(t, 1)
	top20.FailSends(1)

	input.Deliver(sumBatch(t, "client1", 1, pair("x", 2)))
	input.Deliver(parsedEOF(t, "client1", 1, 1))

	// the EOF is nacked and redelivered: it must count once so the client still closes
	got := tops(t, middlewaretest.WaitForSent(t, top20, 1))
	want := []model.Q4Result{{Word: "x", Count: 2}}
	if len(got) != 1 || got[0].items[0] != want[0] {
		t.Errorf("expected one top %v after the retry, got %v", want, got)
	}
}

func TestReducerSendsTheTopWithTheKeyOfTheJoin(t *testing.T) {
	input, top20 := createReducer(t, 1)

	input.Deliver(sumBatch(t, "client1", 1, pair("x", 1)))
	input.Deliver(parsedEOF(t, "client1", 1, 1))

	sent := middlewaretest.WaitForSent(t, top20, 1)
	if sent[0].Key != "join_1" {
		t.Errorf("expected key join_1, got %s", sent[0].Key)
	}
}

// with 2 joins: client1 hashes to join_2 and client2 to join_1
func TestReducerSendsEachClientToItsJoin(t *testing.T) {
	input, top20 := runReducer(t, ReducerConfig{Id: 1, ParserQuantity: 1, JoinPrefix: "join", JoinAmount: 2, StateDir: t.TempDir()})

	input.Deliver(sumBatch(t, "client1", 1, pair("x", 1)))
	input.Deliver(parsedEOF(t, "client1", 1, 1))
	input.Deliver(sumBatch(t, "client2", 1, pair("y", 1)))
	input.Deliver(parsedEOF(t, "client2", 1, 1))

	sent := middlewaretest.WaitForSent(t, top20, 2)
	if sent[0].Key != "join_2" || sent[1].Key != "join_1" {
		t.Errorf("expected client1 to join_2 and client2 to join_1, got %s and %s", sent[0].Key, sent[1].Key)
	}
}

// the join needs the top of every reducer, so all of them must pick the same join for a client
func TestEveryReducerSendsAClientToTheSameJoin(t *testing.T) {
	inputFirst, top20First := runReducer(t, ReducerConfig{Id: 1, ParserQuantity: 1, JoinPrefix: "join", JoinAmount: 2, StateDir: t.TempDir()})
	inputSecond, top20Second := runReducer(t, ReducerConfig{Id: 2, ParserQuantity: 1, JoinPrefix: "join", JoinAmount: 2, StateDir: t.TempDir()})

	inputFirst.Deliver(sumBatch(t, "client1", 1, pair("x", 1)))
	inputFirst.Deliver(parsedEOF(t, "client1", 1, 1))
	inputSecond.Deliver(sumBatch(t, "client1", 1, pair("y", 1)))
	inputSecond.Deliver(parsedEOF(t, "client1", 1, 1))

	key1 := middlewaretest.WaitForSent(t, top20First, 1)[0].Key
	key2 := middlewaretest.WaitForSent(t, top20Second, 1)[0].Key
	if key1 != "join_2" || key2 != "join_2" {
		t.Errorf("expected both reducers to send client1 to join_2, got %s and %s", key1, key2)
	}
}

// a redelivered batch is counted once
func TestReducerCountsARepeatedBatchOnce(t *testing.T) {
	input, top20 := createReducer(t, 1)

	input.Deliver(sumBatch(t, "client1", 1, pair("x", 2)))
	input.Deliver(sumBatch(t, "client1", 1, pair("x", 2)))
	input.Deliver(parsedEOF(t, "client1", 1, 1))

	got := tops(t, middlewaretest.WaitForSent(t, top20, 1))[0].items
	if len(got) != 1 || got[0] != (model.Q4Result{Word: "x", Count: 2}) {
		t.Errorf("expected x with 2, got %v", got)
	}
}

func TestReducerCountsSurviveARestart(t *testing.T) {
	config := ReducerConfig{Id: 1, ParserQuantity: 1, JoinPrefix: "join", JoinAmount: 1, StateDir: t.TempDir()}

	// before the restart: batch 1 is logged
	beforeRestartReducer, err := NewReducer(config, middlewaretest.New(), middlewaretest.New())
	if err != nil {
		t.Fatalf("NewReducer: %v", err)
	}
	if err := beforeRestartReducer.process(sumBatch(t, "client1", 1, pair("x", 2))); err != nil {
		t.Fatalf("process: %v", err)
	}
	_ = beforeRestartReducer.log.Close()

	// restart: a new reducer on the same StateDir recovers batch 1 from its log
	top20 := middlewaretest.New()
	afterRestartReducer, err := NewReducer(config, middlewaretest.New(), top20)
	if err != nil {
		t.Fatalf("NewReducer: %v", err)
	}
	t.Cleanup(func() { _ = afterRestartReducer.log.Close() })
	if err := afterRestartReducer.process(sumBatch(t, "client1", 2, pair("x", 1))); err != nil {
		t.Fatalf("process: %v", err)
	}
	if err := afterRestartReducer.process(parsedEOF(t, "client1", 1, 2)); err != nil {
		t.Fatalf("process: %v", err)
	}

	got := tops(t, top20.GetSent())
	if len(got) != 1 || got[0].items[0] != (model.Q4Result{Word: "x", Count: 3}) {
		t.Errorf("expected x with 3 after the restart, got %v", got)
	}
}

func TestReducerAbortIsForwardedToEveryJoinAndDropsTheClient(t *testing.T) {
	input, top20 := runReducer(t, ReducerConfig{Id: 1, ParserQuantity: 1, JoinPrefix: "join", JoinAmount: 2, StateDir: t.TempDir()})
	abort, err := inner.SerializeClientAbort("client1")
	if err != nil {
		t.Fatal(err)
	}

	input.Deliver(sumBatch(t, "client1", 1, pair("x", 1)))
	input.Deliver(*abort)
	input.Deliver(parsedEOF(t, "client1", 1, 1))
	input.Deliver(sumBatch(t, "client2", 1, pair("z", 1)))
	input.Deliver(parsedEOF(t, "client2", 1, 1))

	sent := middlewaretest.WaitForSent(t, top20, 3) // we wait 3 msgs and because the reducer accumulates, it discards
	//client1 msg and data
	if inner.MessageType(&sent[0].Msg) != inner.MsgClientAbort || inner.MessageType(&sent[1].Msg) != inner.MsgClientAbort {
		t.Fatalf("expected the abort to both joins first, got %v", sent)
	}
	if clientId, _, _, _, _ := inner.DeserializeTop20LocalBatch(&sent[2].Msg); clientId != "client2" {
		t.Errorf("expected only client2's top after the abort, got %s", clientId)
	}
}
