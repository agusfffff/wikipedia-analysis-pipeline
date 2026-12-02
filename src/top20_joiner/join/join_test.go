package join

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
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
	input, results, _ := startJoin(t, reducersAmount)
	return input, results
}

// stop returns once the join is done handling messages, like a node that died
func startJoin(t *testing.T, reducersAmount int) (*middlewaretest.FakeMiddleware, *middlewaretest.FakeMiddleware, func()) {
	t.Helper()
	input := middlewaretest.New()
	results := middlewaretest.New()
	join, err := NewJoin(JoinConfig{Id: 1, ReducersAmount: reducersAmount}, input, results)
	if err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := join.Run(); err != nil {
			t.Errorf("run: %v", err)
		}
	}()
	stop := func() {
		input.StopConsuming()
		wg.Wait()
	}
	t.Cleanup(stop)
	return input, results, stop
}

type finalTop struct {
	clientId string
	items    []model.Q4Result
}

func tops(t *testing.T, sent []middlewaretest.Sent) []finalTop {
	t.Helper()
	got := make([]finalTop, 0, len(sent))
	for i := range sent {
		clientId, queryId, isEnd, payload, err := inner.DeserializeQueryResult(&sent[i].Msg)
		if err != nil {
			t.Fatalf("sent: %v", err)
		}
		if isEnd {
			continue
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
	input, results := createJoin(t, 2)

	input.Deliver(localTop(t, "c1", 1, word("x", 5), word("y", 1)))
	input.Deliver(localTop(t, "c1", 2, word("z", 3)))

	got := tops(t, middlewaretest.WaitForSent(t, results, 1))[0].items
	want := []model.Q4Result{word("x", 5), word("z", 3), word("y", 1)}
	if len(got) != 3 || got[0] != want[0] || got[1] != want[1] || got[2] != want[2] {
		t.Errorf("expected %v, got %v", want, got)
	}
}

func TestJoinKeepsOnlyTheTop20(t *testing.T) {
	input, results := createJoin(t, 2)

	var first, second []model.Q4Result
	for i := 1; i <= 11; i++ {
		first = append(first, word(fmt.Sprintf("w%02d", i), uint32(i)))
	}
	for i := 12; i <= 21; i++ {
		second = append(second, word(fmt.Sprintf("w%02d", i), uint32(i)))
	}
	input.Deliver(localTop(t, "c1", 1, first...))
	input.Deliver(localTop(t, "c1", 2, second...))

	got := tops(t, middlewaretest.WaitForSent(t, results, 1))[0].items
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
	input, results := createJoin(t, 2)

	input.Deliver(localTop(t, "c1", 1, word("b", 5)))
	input.Deliver(localTop(t, "c1", 2, word("a", 5)))

	got := tops(t, middlewaretest.WaitForSent(t, results, 1))[0].items
	if got[0] != word("a", 5) || got[1] != word("b", 5) {
		t.Errorf("expected a before b, got %v", got)
	}
}

func TestJoinWaitsForTheTopOfEveryReducer(t *testing.T) {
	input, results := createJoin(t, 2)

	input.Deliver(localTop(t, "c1", 1, word("x", 1)))

	input.Deliver(localTop(t, "c2", 1, word("z", 1)))
	input.Deliver(localTop(t, "c2", 2, word("w", 1)))

	got := tops(t, middlewaretest.WaitForSent(t, results, 2))
	if len(got) != 1 || got[0].clientId != "c2" {
		t.Fatalf("expected only c2 to be sent while c1 waits for reducer 2, got %v", got)
	}

	input.Deliver(localTop(t, "c1", 2, word("y", 1)))
	got = tops(t, middlewaretest.WaitForSent(t, results, 4))
	if got[1].clientId != "c1" {
		t.Errorf("expected c1 after the top of reducer 2, got %v", got[1])
	}
}

func TestJoinIgnoresARepeatedTopOfTheSameReducer(t *testing.T) {
	input, results := createJoin(t, 2)

	input.Deliver(localTop(t, "c1", 1, word("x", 1)))
	input.Deliver(localTop(t, "c1", 1, word("x", 1)))

	input.Deliver(localTop(t, "c2", 1, word("z", 1)))
	input.Deliver(localTop(t, "c2", 2, word("w", 1)))
	got := tops(t, middlewaretest.WaitForSent(t, results, 2))
	if got[0].clientId != "c2" {
		t.Fatalf("expected c1 to wait for reducer 2, got %v", got)
	}

	input.Deliver(localTop(t, "c1", 2, word("y", 1)))
	got = tops(t, middlewaretest.WaitForSent(t, results, 4))
	want := []model.Q4Result{word("x", 1), word("y", 1)}
	if got[1].clientId != "c1" || len(got[1].items) != 2 || got[1].items[0] != want[0] || got[1].items[1] != want[1] {
		t.Errorf("expected c1 with %v, got %v", want, got[1])
	}
}

func TestJoinIgnoresTopsOfAFinishedClient(t *testing.T) {
	input, results := createJoin(t, 1)

	input.Deliver(localTop(t, "c1", 1, word("x", 1)))
	middlewaretest.WaitForSent(t, results, 2)

	input.Deliver(localTop(t, "c1", 1, word("x", 1)))

	input.Deliver(localTop(t, "c2", 1, word("z", 1)))
	got := tops(t, middlewaretest.WaitForSent(t, results, 4))
	if len(got) != 2 || got[1].clientId != "c2" {
		t.Errorf("expected c1 to be sent once and then c2, got %v", got)
	}
}

func TestJoinRetriesTheTopWhenTheSendFails(t *testing.T) {
	input, results := createJoin(t, 1)
	results.FailSends(1)

	input.Deliver(localTop(t, "c1", 1, word("x", 2)))

	got := tops(t, middlewaretest.WaitForSent(t, results, 2))
	if len(got) != 1 || len(got[0].items) != 1 || got[0].items[0] != word("x", 2) {
		t.Errorf("expected one top with x=2 after the retry, got %v", got)
	}
}

func TestJoinSendsTheTopAndThenTheEndByClientID(t *testing.T) {
	input, results := createJoin(t, 1)

	input.Deliver(localTop(t, "gw1:c1", 1, word("x", 2)))

	sent := middlewaretest.WaitForSent(t, results, 2)
	for i, s := range sent {
		if s.Key != "gw1:c1" {
			t.Errorf("message %d: expected key gw1:c1, got %q", i, s.Key)
		}
	}
	if got := tops(t, sent); len(got) != 1 || got[0].items[0] != word("x", 2) {
		t.Errorf("expected the top with x=2, got %v", got)
	}
	clientId, queryId, isEnd, _, err := inner.DeserializeQueryResult(&sent[1].Msg)
	if err != nil || clientId != "gw1:c1" || queryId != model.Query4 || !isEnd {
		t.Errorf("expected end of query 4 for gw1:c1, got client %q query %v end %v err %v", clientId, queryId, isEnd, err)
	}
}

func abort(t *testing.T, clientId string) middleware.Message {
	t.Helper()
	msg, err := inner.SerializeClientAbort(clientId)
	if err != nil {
		t.Fatal(err)
	}
	return *msg
}

func TestJoinDropsTheTopsOfAnAbortedClient(t *testing.T) {
	input, results := createJoin(t, 2)

	input.Deliver(localTop(t, "c1", 1, word("x", 1)))
	input.Deliver(abort(t, "c1"))
	input.Deliver(localTop(t, "c1", 2, word("y", 1)))

	input.Deliver(localTop(t, "c2", 1, word("z", 1)))
	input.Deliver(localTop(t, "c2", 2, word("w", 1)))
	got := tops(t, middlewaretest.WaitForSent(t, results, 2))
	if len(got) != 1 || got[0].clientId != "c2" {
		t.Errorf("expected only c2 to be sent, got %v", got)
	}
}

func TestJoinRemembersAFinishedClientAfterARestart(t *testing.T) {
	t.Setenv("STATE_DIR", t.TempDir())

	input, results, stop := startJoin(t, 1)
	input.Deliver(localTop(t, "c1", 1, word("x", 1)))
	middlewaretest.WaitForSent(t, results, 2)
	stop()

	input, results = createJoin(t, 1)
	input.Deliver(localTop(t, "c1", 1, word("x", 1)))
	input.Deliver(localTop(t, "c2", 1, word("z", 1)))
	got := tops(t, middlewaretest.WaitForSent(t, results, 2))
	if len(got) != 1 || got[0].clientId != "c2" {
		t.Errorf("expected c1 not to be sent again after the restart, got %v", got)
	}
}

// writes a file that cannot be decoded at path
func corrupt(t *testing.T, path string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte{1}, 0o644); err != nil {
		t.Fatal(err)
	}
}

// a node that cannot read its state does not start, instead of forgetting its clients
func TestNewJoinFailsWhenItCannotReadItsState(t *testing.T) {
	for _, file := range []string{"finished_clients.bin", filepath.Join("partials", "state_6331.bin")} {
		t.Run(file, func(t *testing.T) {
			base := t.TempDir()
			t.Setenv("STATE_DIR", base)
			corrupt(t, filepath.Join(base, "top20_joiner_1", file))

			if _, err := NewJoin(JoinConfig{Id: 1, ReducersAmount: 2}, middlewaretest.New(), middlewaretest.New()); err == nil {
				t.Error("NewJoin started with a corrupt state file")
			}
		})
	}
}

// a top that could not be saved is requeued, and saved when it comes again
func TestJoinRequeuesATopItCouldNotSave(t *testing.T) {
	base := t.TempDir()
	t.Setenv("STATE_DIR", base)
	join, err := NewJoin(JoinConfig{Id: 1, ReducersAmount: 2}, middlewaretest.New(), middlewaretest.New())
	if err != nil {
		t.Fatal(err)
	}
	// a file where the partials dir goes: saving fails
	blocker := filepath.Join(base, "top20_joiner_1", "partials")
	if err := os.MkdirAll(filepath.Dir(blocker), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(blocker, nil, 0o644); err != nil {
		t.Fatal(err)
	}

	acked, nacked := false, false
	join.handleMessage(localTop(t, "c1", 1, word("x", 1)), func() { acked = true }, func() { nacked = true })
	if acked || !nacked {
		t.Fatalf("acked = %v, nacked = %v; want requeued", acked, nacked)
	}

	if err := os.Remove(blocker); err != nil {
		t.Fatal(err)
	}
	join.handleMessage(localTop(t, "c1", 1, word("x", 1)), func() {}, func() { t.Fatal("nacked after the blocker was removed") })

	saved, _ := join.partialsStore.LoadAll()
	if p, ok := saved["c1"]; !ok || !slices.Equal(p.Replicates, []int{1}) || p.WordsCount["x"] != 1 {
		t.Errorf("saved partials = %v, want c1 with reducer 1 and x=1", saved)
	}
}
