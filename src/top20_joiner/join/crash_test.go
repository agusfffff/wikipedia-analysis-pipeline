package join

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/middleware/middlewaretest"
	"tp-wikimedia/common/model"
)

// state dir of a test: returns the dir of the log of top20_joiner 1
func stateDir(t *testing.T) string {
	t.Helper()
	base := t.TempDir()
	t.Setenv("STATE_DIR", base)
	return filepath.Join(base, "top20_joiner_1")
}

func newJoin(t *testing.T, reducersAmount int, results middleware.Middleware) *Join {
	t.Helper()
	join, err := NewJoin(JoinConfig{Id: 1, ReducersAmount: reducersAmount}, middlewaretest.New(), results)
	if err != nil {
		t.Fatal(err)
	}
	return join
}

// handles msgs one by one, as the consumer does
func process(t *testing.T, join *Join, msgs ...middleware.Message) {
	t.Helper()
	for _, msg := range msgs {
		join.handleMessage(msg, func() {}, func() { t.Fatal("message nacked") })
	}
}

// top20_joiner dies and a new one comes back on the same dir
func restart(t *testing.T, join *Join, reducersAmount int, results middleware.Middleware) *Join {
	t.Helper()
	_ = join.log.Close()
	return newJoin(t, reducersAmount, results)
}

// imitates dying while writing the log -> truncates last byte
func cutLastByte(t *testing.T, dir string) {
	t.Helper()
	paths, _ := filepath.Glob(filepath.Join(dir, "client_record_*.bin"))
	for _, path := range paths {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.Truncate(path, info.Size()-1); err != nil {
			t.Fatal(err)
		}
	}
}

// the gateway keeps the first top of a client: every one sent has to say the same
func onlyTop(t *testing.T, results *middlewaretest.FakeMiddleware) []model.Q4Result {
	t.Helper()
	got := tops(t, results.GetSent())
	if len(got) == 0 {
		t.Fatal("no top sent")
	}
	for _, top := range got {
		if !slices.Equal(top.items, got[0].items) {
			t.Fatalf("tops sent with different values: %v", got)
		}
	}
	return got[0].items
}

// died after saving the top of reducer 1 but before the ack, so it redelivers
func TestCrashBeforeTheAckCountsTheTopOnce(t *testing.T) {
	stateDir(t)
	results := middlewaretest.New()
	join := newJoin(t, 2, results)

	process(t, join, localTop(t, "c1", 1, word("x", 2)))
	join = restart(t, join, 2, results)
	process(t, join, localTop(t, "c1", 1, word("x", 2)), localTop(t, "c1", 2, word("y", 1)))

	got := tops(t, results.GetSent())
	want := []model.Q4Result{word("x", 2), word("y", 1)}
	if len(got) != 1 || !slices.Equal(got[0].items, want) {
		t.Errorf("tops = %v, want only %v", got, want)
	}
}

// the top of reducer 2 was cut, so it is not saved and it is counted when it comes again
func TestCrashWritingATopCountsItOnTheRedelivery(t *testing.T) {
	dir := stateDir(t)
	results := middlewaretest.New()
	join := newJoin(t, 3, results)

	process(t, join, localTop(t, "c1", 1, word("x", 3)), localTop(t, "c1", 2, word("y", 2)))
	_ = join.log.Close()
	cutLastByte(t, dir)
	join = newJoin(t, 3, results)
	process(t, join, localTop(t, "c1", 2, word("y", 2)), localTop(t, "c1", 3, word("z", 1)))

	want := []model.Q4Result{word("x", 3), word("y", 2), word("z", 1)}
	if top := onlyTop(t, results); !slices.Equal(top, want) {
		t.Errorf("top = %v, want %v", top, want)
	}
}

// the top and the end reached the results but it died before finishing the
// client: the redelivery sends them again with the same top
func TestCrashAfterSendingTheTopSendsTheSameOne(t *testing.T) {
	stateDir(t)
	results := middlewaretest.New()
	results.FailAfterSendAt(2)
	join := newJoin(t, 2, results)

	process(t, join, localTop(t, "c1", 1, word("x", 2)))
	nacked := false
	join.handleMessage(localTop(t, "c1", 2, word("y", 1)), func() {}, func() { nacked = true })
	if !nacked {
		t.Fatal("the top of reducer 2 was acked, want requeued after the send error")
	}
	join = restart(t, join, 2, results)
	process(t, join, localTop(t, "c1", 2, word("y", 1)))

	if got := tops(t, results.GetSent()); len(got) != 2 {
		t.Fatalf("tops = %v, want the first one and the retry", got)
	}
	want := []model.Q4Result{word("x", 2), word("y", 1)}
	if top := onlyTop(t, results); !slices.Equal(top, want) {
		t.Errorf("top = %v, want %v", top, want)
	}
}

// it died after finishing the client: late copies do not send it again
func TestCrashAfterFinishingIgnoresTheRedeliveries(t *testing.T) {
	stateDir(t)
	results := middlewaretest.New()
	join := newJoin(t, 2, results)

	process(t, join, localTop(t, "c1", 1, word("x", 2)), localTop(t, "c1", 2, word("y", 1)))
	join = restart(t, join, 2, results)
	process(t, join, localTop(t, "c1", 1, word("x", 2)), localTop(t, "c1", 2, word("y", 1)))

	if got := tops(t, results.GetSent()); len(got) != 1 {
		t.Errorf("tops = %v, want only the one before the crash", got)
	}
	if _, ok := join.clientWords["c1"]; ok {
		t.Error("c1 kept in memory after the restart")
	}
}

// dies before the ack of each message in turn: everything from it on comes
// again, and the top is always the one without crashes
func TestCrashAtAnyMessageGivesTheSameTop(t *testing.T) {
	msgs := func(t *testing.T) []middleware.Message {
		return []middleware.Message{
			localTop(t, "c1", 1, word("x", 3)),
			localTop(t, "c1", 2, word("y", 2)),
			localTop(t, "c1", 3, word("z", 1)),
		}
	}
	want := []model.Q4Result{word("x", 3), word("y", 2), word("z", 1)}

	for crashAt := range msgs(t) {
		stateDir(t)
		results := middlewaretest.New()
		join := newJoin(t, 3, results)
		all := msgs(t)

		process(t, join, all[:crashAt+1]...)
		join = restart(t, join, 3, results)
		process(t, join, all[crashAt:]...)

		if top := onlyTop(t, results); !slices.Equal(top, want) {
			t.Errorf("crash at message %d: top = %v, want %v", crashAt, top, want)
		}
	}
}

// an abort before the top: after the restart the client is still dropped
func TestAbortThenRestartDropsTheClient(t *testing.T) {
	stateDir(t)
	results := middlewaretest.New()
	join := newJoin(t, 3, results)

	process(t, join, localTop(t, "c1", 1, word("x", 3)), abort(t, "c1"))
	join = restart(t, join, 3, results)
	process(t, join, localTop(t, "c1", 2, word("y", 2)), localTop(t, "c1", 3, word("z", 1)))

	if got := results.GetSent(); len(got) != 0 {
		t.Errorf("sent %d messages, want none", len(got))
	}
}
