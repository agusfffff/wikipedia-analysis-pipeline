package join

import (
	"fmt"
	"sync"
	"testing"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/middleware/middlewaretest"
	"tp-wikimedia/common/model"
)

func sumBatch(t *testing.T, clientId string, origin int, pairs ...inner.WordCountPair) middleware.Message {
	t.Helper()
	msg, err := inner.SerializeSumQ4Batch(clientId, origin, pairs, false, 0)
	if err != nil {
		t.Fatal(err)
	}
	return *msg
}

func sumEOF(t *testing.T, clientId string, origin int, expected uint32) middleware.Message {
	t.Helper()
	msg, err := inner.SerializeSumQ4Batch(clientId, origin, nil, true, expected)
	if err != nil {
		t.Fatal(err)
	}
	return *msg
}

func pair(word string, count uint32) inner.WordCountPair {
	return inner.WordCountPair{Word: word, Count: count}
}

func createReducer(t *testing.T, sumAmount int) (*middlewaretest.FakeMiddleware, *middlewaretest.FakeMiddleware) {
	t.Helper()
	return runReducer(t, ReducerConfig{Id: 1, SumAmount: sumAmount, JoinPrefix: "join", JoinAmount: 1})
}

func runReducer(t *testing.T, config ReducerConfig) (*middlewaretest.FakeMiddleware, *middlewaretest.FakeMiddleware) {
	t.Helper()
	input := middlewaretest.New()
	top20 := middlewaretest.New()
	reducer := NewReducer(config, input, top20)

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

	// w01 -> 1 ... w21 -> 21
	var pairs []inner.WordCountPair
	for i := 1; i <= 21; i++ {
		pairs = append(pairs, pair(fmt.Sprintf("w%02d", i), uint32(i)))
	}
	input.Deliver(sumBatch(t, "c1", 1, pairs...))
	input.Deliver(sumEOF(t, "c1", 1, 1))

	got := tops(t, middlewaretest.WaitForSent(t, top20, 1))[0].items
	if len(got) != 20 {
		t.Fatalf("expected 20 words, got %d: %v", len(got), got)
	}
	if got[0] != (model.Q4Result{Word: "w21", Count: 21}) {
		t.Errorf("expected w21 first, got %v", got[0])
	}
	if got[19] != (model.Q4Result{Word: "w02", Count: 2}) {
		t.Errorf("expected w02 last, got %v", got[19])
	}
}

func TestReducerBreaksTie(t *testing.T) {
	input, top20 := createReducer(t, 1)

	input.Deliver(sumBatch(t, "c1", 1, pair("b", 5), pair("a", 5)))
	input.Deliver(sumEOF(t, "c1", 1, 1))

	got := tops(t, middlewaretest.WaitForSent(t, top20, 1))[0].items
	want := []model.Q4Result{{Word: "a", Count: 5}, {Word: "b", Count: 5}}
	if got[0] != want[0] {
		t.Errorf("expected %v, got %v", want, got)
	}
}

func TestReducerAddsTheCountsOfEverySumReplica(t *testing.T) {
	input, top20 := createReducer(t, 2)

	input.Deliver(sumBatch(t, "c1", 1, pair("x", 2), pair("y", 1)))
	input.Deliver(sumBatch(t, "c1", 1, pair("x", 1)))
	input.Deliver(sumBatch(t, "c1", 2, pair("y", 5)))
	input.Deliver(sumEOF(t, "c1", 1, 2))
	input.Deliver(sumEOF(t, "c1", 2, 1))

	got := tops(t, middlewaretest.WaitForSent(t, top20, 1))[0].items
	want := []model.Q4Result{{Word: "y", Count: 6}, {Word: "x", Count: 3}}
	if got[0] != want[0] || got[1] != want[1] {
		t.Errorf("expected %v, got %v", want, got)
	}
}

// c2 is a barrier: the fake consumes in order, so once its top is sent every
// message of c1 delivered before it was already handled
func TestReducerWaitsForTheEOFOfEverySumReplica(t *testing.T) {
	input, top20 := createReducer(t, 2)

	input.Deliver(sumBatch(t, "c1", 1, pair("x", 1)))
	input.Deliver(sumEOF(t, "c1", 1, 1))

	input.Deliver(sumBatch(t, "c2", 1, pair("z", 1)))
	input.Deliver(sumEOF(t, "c2", 1, 1))
	input.Deliver(sumEOF(t, "c2", 2, 0))

	got := tops(t, middlewaretest.WaitForSent(t, top20, 1))
	if len(got) != 1 || got[0].clientId != "c2" {
		t.Fatalf("expected only c2 to be sent while c1 waits for sum 2, got %v", got)
	}

	input.Deliver(sumEOF(t, "c1", 2, 0))
	got = tops(t, middlewaretest.WaitForSent(t, top20, 2))
	if got[1].clientId != "c1" {
		t.Errorf("expected c1 after the EOF of sum 2, got %v", got[1])
	}
}

func TestReducerWaitsForBatchesThatArriveAfterTheEOF(t *testing.T) {
	input, top20 := createReducer(t, 2)

	// sum 2 announced 2 batches but only 1 arrived before every EOF
	input.Deliver(sumBatch(t, "c1", 1, pair("x", 1)))
	input.Deliver(sumBatch(t, "c1", 2, pair("y", 1)))
	input.Deliver(sumEOF(t, "c1", 1, 1))
	input.Deliver(sumEOF(t, "c1", 2, 2))

	input.Deliver(sumBatch(t, "c2", 1, pair("z", 1)))
	input.Deliver(sumEOF(t, "c2", 1, 1))
	input.Deliver(sumEOF(t, "c2", 2, 0))
	got := tops(t, middlewaretest.WaitForSent(t, top20, 1))
	if got[0].clientId != "c2" {
		t.Fatalf("expected c1 to wait for its missing batch, got %v", got)
	}

	input.Deliver(sumBatch(t, "c1", 2, pair("y", 4)))
	got = tops(t, middlewaretest.WaitForSent(t, top20, 2))
	want := []model.Q4Result{{Word: "y", Count: 5}, {Word: "x", Count: 1}}
	if got[1].clientId != "c1" || got[1].items[0] != want[0] || got[1].items[1] != want[1] {
		t.Errorf("expected c1 with %v once the late batch arrived, got %v", want, got[1])
	}
}

func TestReducerIgnoresMessagesOfAFinishedClient(t *testing.T) {
	input, top20 := createReducer(t, 1)

	input.Deliver(sumBatch(t, "c1", 1, pair("x", 1)))
	input.Deliver(sumEOF(t, "c1", 1, 1))
	middlewaretest.WaitForSent(t, top20, 1)

	// a repeated EOF or a late batch must not open c1 again
	input.Deliver(sumEOF(t, "c1", 1, 1))
	input.Deliver(sumBatch(t, "c1", 1, pair("x", 1)))
	input.Deliver(sumEOF(t, "c1", 1, 0))

	input.Deliver(sumBatch(t, "c2", 1, pair("z", 1)))
	input.Deliver(sumEOF(t, "c2", 1, 1))
	got := tops(t, middlewaretest.WaitForSent(t, top20, 2))
	if len(got) != 2 || got[1].clientId != "c2" {
		t.Errorf("expected c1 to be sent once and then c2, got %v", got)
	}
}

func TestReducerRetriesTheTopWhenTheSendFails(t *testing.T) {
	input, top20 := createReducer(t, 1)
	top20.FailSends(1)

	input.Deliver(sumBatch(t, "c1", 1, pair("x", 2)))
	input.Deliver(sumEOF(t, "c1", 1, 1))

	// the EOF is nacked and redelivered: it must count once so the client still closes
	got := tops(t, middlewaretest.WaitForSent(t, top20, 1))
	want := []model.Q4Result{{Word: "x", Count: 2}}
	if len(got) != 1 || got[0].items[0] != want[0] {
		t.Errorf("expected one top %v after the retry, got %v", want, got)
	}
}

func TestReducerSendsTheTopWithTheKeyOfTheJoin(t *testing.T) {
	input, top20 := createReducer(t, 1)

	input.Deliver(sumBatch(t, "c1", 1, pair("x", 1)))
	input.Deliver(sumEOF(t, "c1", 1, 1))

	sent := middlewaretest.WaitForSent(t, top20, 1)
	if sent[0].Key != "join_1" {
		t.Errorf("expected key join_1, got %s", sent[0].Key)
	}
}

// with 2 joins: c1 hashes to join_2 and c2 to join_1
func TestReducerSendsEachClientToItsJoin(t *testing.T) {
	input, top20 := runReducer(t, ReducerConfig{Id: 1, SumAmount: 1, JoinPrefix: "join", JoinAmount: 2})

	input.Deliver(sumBatch(t, "c1", 1, pair("x", 1)))
	input.Deliver(sumEOF(t, "c1", 1, 1))
	input.Deliver(sumBatch(t, "c2", 1, pair("y", 1)))
	input.Deliver(sumEOF(t, "c2", 1, 1))

	sent := middlewaretest.WaitForSent(t, top20, 2)
	if sent[0].Key != "join_2" || sent[1].Key != "join_1" {
		t.Errorf("expected c1 to join_2 and c2 to join_1, got %s and %s", sent[0].Key, sent[1].Key)
	}
}

// the join needs the top of every reducer, so all of them must pick the same join for a client
func TestEveryReducerSendsAClientToTheSameJoin(t *testing.T) {
	inputFirst, top20First := runReducer(t, ReducerConfig{Id: 1, SumAmount: 1, JoinPrefix: "join", JoinAmount: 2})
	inputSecond, top20Second := runReducer(t, ReducerConfig{Id: 2, SumAmount: 1, JoinPrefix: "join", JoinAmount: 2})

	inputFirst.Deliver(sumBatch(t, "c1", 1, pair("x", 1)))
	inputFirst.Deliver(sumEOF(t, "c1", 1, 1))
	inputSecond.Deliver(sumBatch(t, "c1", 1, pair("y", 1)))
	inputSecond.Deliver(sumEOF(t, "c1", 1, 1))

	key1 := middlewaretest.WaitForSent(t, top20First, 1)[0].Key
	key2 := middlewaretest.WaitForSent(t, top20Second, 1)[0].Key
	if key1 != "join_2" || key2 != "join_2" {
		t.Errorf("expected both reducers to send c1 to join_2, got %s and %s", key1, key2)
	}
}
