package join

import (
	"fmt"
	"strings"
	"sync"
	"testing"
	"tp-wikimedia/common/messageprotocol/external"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/middleware/middlewaretest"
	"tp-wikimedia/common/model"
)

func localTop(t *testing.T, clientId string, reducer int, items ...model.Q4Result) middleware.Message {
	t.Helper()
	msg, err := inner.SerializeTop20LocalBatch(clientId, reducer, items, true)
	if err != nil {
		t.Fatal(err)
	}
	return *msg
}

func word(word string, count uint32) model.Q4Result {
	return model.Q4Result{Word: word, Count: count}
}

func createJoin(t *testing.T, reducersAmount int) (*middlewaretest.FakeMiddleware, *middlewaretest.FakeMiddleware) {
	t.Helper()
	input := middlewaretest.New()
	sink := middlewaretest.New()
	join := NewJoin(JoinConfig{Id: 1, ReducersAmount: reducersAmount}, input, sink)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := join.Run(); err != nil {
			t.Errorf("run: %v", err)
		}
	}()
	t.Cleanup(func() {
		input.StopConsuming()
		wg.Wait()
	})
	return input, sink
}

type finalTop struct {
	clientId string
	items    []model.Q4Result
}

func tops(t *testing.T, sent []middlewaretest.Sent) []finalTop {
	t.Helper()
	got := make([]finalTop, 0, len(sent))
	for i := range sent {
		clientId, queryId, _, payload, err := inner.DeserializeQueryResult(&sent[i].Msg)
		if err != nil {
			t.Fatalf("sent: %v", err)
		}
		if queryId != model.Query4 {
			t.Errorf("sent: expected query 4, got %v", queryId)
		}

		var items []model.Q4Result
		reader := strings.NewReader(payload)
		for reader.Len() > 0 {
			if _, err := external.ReadMsgType(reader); err != nil {
				t.Fatalf("sent: %v", err)
			}
			res, err := external.ReadResultQ4(reader)
			if err != nil {
				t.Fatalf("sent: %v", err)
			}
			items = append(items, *res)
		}
		got = append(got, finalTop{clientId: clientId, items: items})
	}
	return got
}

func TestJoinMergesTheTopsOfEveryReducer(t *testing.T) {
	input, sink := createJoin(t, 2)

	input.Deliver(localTop(t, "c1", 1, word("x", 5), word("y", 1)))
	input.Deliver(localTop(t, "c1", 2, word("z", 3)))

	got := tops(t, middlewaretest.WaitForSent(t, sink, 1))[0].items
	want := []model.Q4Result{word("x", 5), word("z", 3), word("y", 1)}
	if len(got) != 3 || got[0] != want[0] || got[1] != want[1] || got[2] != want[2] {
		t.Errorf("expected %v, got %v", want, got)
	}
}

func TestJoinKeepsOnlyTheTop20(t *testing.T) {
	input, sink := createJoin(t, 2)

	// reducer 1: w01 -> 1 ... w11 -> 11, reducer 2: w12 -> 12 ... w21 -> 21
	var first, second []model.Q4Result
	for i := 1; i <= 11; i++ {
		first = append(first, word(fmt.Sprintf("w%02d", i), uint32(i)))
	}
	for i := 12; i <= 21; i++ {
		second = append(second, word(fmt.Sprintf("w%02d", i), uint32(i)))
	}
	input.Deliver(localTop(t, "c1", 1, first...))
	input.Deliver(localTop(t, "c1", 2, second...))

	got := tops(t, middlewaretest.WaitForSent(t, sink, 1))[0].items
	if len(got) != 20 {
		t.Fatalf("expected 20 words, got %d: %v", len(got), got)
	}
	if got[0] != word("w21", 21) {
		t.Errorf("expected w21 first, got %v", got[0])
	}
	if got[19] != word("w02", 2) {
		t.Errorf("expected w02 last, got %v", got[19])
	}
}

func TestJoinBreaksTie(t *testing.T) {
	input, sink := createJoin(t, 2)

	input.Deliver(localTop(t, "c1", 1, word("b", 5)))
	input.Deliver(localTop(t, "c1", 2, word("a", 5)))

	got := tops(t, middlewaretest.WaitForSent(t, sink, 1))[0].items
	if got[0] != word("a", 5) || got[1] != word("b", 5) {
		t.Errorf("expected a before b, got %v", got)
	}
}

// c2 is a barrier: the fake consumes in order, so once its top is sent every
// message of c1 delivered before it was already handled
func TestJoinWaitsForTheTopOfEveryReducer(t *testing.T) {
	input, sink := createJoin(t, 2)

	input.Deliver(localTop(t, "c1", 1, word("x", 1)))

	input.Deliver(localTop(t, "c2", 1, word("z", 1)))
	input.Deliver(localTop(t, "c2", 2, word("w", 1)))

	got := tops(t, middlewaretest.WaitForSent(t, sink, 1))
	if len(got) != 1 || got[0].clientId != "c2" {
		t.Fatalf("expected only c2 to be sent while c1 waits for reducer 2, got %v", got)
	}

	input.Deliver(localTop(t, "c1", 2, word("y", 1)))
	got = tops(t, middlewaretest.WaitForSent(t, sink, 2))
	if got[1].clientId != "c1" {
		t.Errorf("expected c1 after the top of reducer 2, got %v", got[1])
	}
}

func TestJoinIgnoresARepeatedTopOfTheSameReducer(t *testing.T) {
	input, sink := createJoin(t, 2)

	// the repeated top of reducer 1 must not count as the top of reducer 2
	input.Deliver(localTop(t, "c1", 1, word("x", 1)))
	input.Deliver(localTop(t, "c1", 1, word("x", 1)))

	input.Deliver(localTop(t, "c2", 1, word("z", 1)))
	input.Deliver(localTop(t, "c2", 2, word("w", 1)))
	got := tops(t, middlewaretest.WaitForSent(t, sink, 1))
	if got[0].clientId != "c2" {
		t.Fatalf("expected c1 to wait for reducer 2, got %v", got)
	}

	input.Deliver(localTop(t, "c1", 2, word("y", 1)))
	got = tops(t, middlewaretest.WaitForSent(t, sink, 2))
	want := []model.Q4Result{word("x", 1), word("y", 1)}
	if got[1].clientId != "c1" || len(got[1].items) != 2 || got[1].items[0] != want[0] || got[1].items[1] != want[1] {
		t.Errorf("expected c1 with %v, got %v", want, got[1])
	}
}

func TestJoinIgnoresTopsOfAFinishedClient(t *testing.T) {
	input, sink := createJoin(t, 1)

	input.Deliver(localTop(t, "c1", 1, word("x", 1)))
	middlewaretest.WaitForSent(t, sink, 1)

	// a repeated top must not open c1 again
	input.Deliver(localTop(t, "c1", 1, word("x", 1)))

	input.Deliver(localTop(t, "c2", 1, word("z", 1)))
	got := tops(t, middlewaretest.WaitForSent(t, sink, 2))
	if len(got) != 2 || got[1].clientId != "c2" {
		t.Errorf("expected c1 to be sent once and then c2, got %v", got)
	}
}

func TestJoinRetriesTheTopWhenTheSendFails(t *testing.T) {
	input, sink := createJoin(t, 1)
	sink.FailSends(1)

	input.Deliver(localTop(t, "c1", 1, word("x", 2)))

	// the top is nacked and redelivered: it must count once so the client still closes
	got := tops(t, middlewaretest.WaitForSent(t, sink, 1))
	if len(got) != 1 || len(got[0].items) != 1 || got[0].items[0] != word("x", 2) {
		t.Errorf("expected one top with x=2 after the retry, got %v", got)
	}
}
