package join

import (
	"os"
	"path/filepath"
	"testing"

	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/middleware/middlewaretest"
)

// state dir of a test: returns the dir of the log of avg_joiner 1
func stateDir(t *testing.T) string {
	t.Helper()
	base := t.TempDir()
	t.Setenv("STATE_DIR", base)
	return filepath.Join(base, "avg_joiner_1")
}

// avg_joiner dies and a new one comes back on the same dir
func restart(t *testing.T, join *Join, sumQuantity int, filters middleware.Middleware) *Join {
	t.Helper()
	_ = join.log.Close()
	return newJoin(t, sumQuantity, middlewaretest.New(), filters)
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

func averages(t *testing.T, filters *middlewaretest.FakeMiddleware) []float64 {
	t.Helper()
	var got []float64
	for _, s := range filters.GetSent() {
		_, average, err := inner.DeserializeAverageBroadcast(&s.Msg)
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, average)
	}
	return got
}

// the filters keep the first average of a client: every one sent has to say the same
func onlyAverage(t *testing.T, filters *middlewaretest.FakeMiddleware) float64 {
	t.Helper()
	got := averages(t, filters)
	if len(got) == 0 {
		t.Fatal("no average sent")
	}
	for _, average := range got {
		if average != got[0] {
			t.Fatalf("averages sent with different values: %v", got)
		}
	}
	return got[0]
}

// died after saving the partial of sum 1 but before the ack, so it redelivers
func TestCrashBeforeTheAckCountsThePartialOnce(t *testing.T) {
	stateDir(t)
	filters := middlewaretest.New()
	join := newJoin(t, 2, middlewaretest.New(), filters)

	handle(t, join, q5Partial(t, "c1", 1, 10, 2))
	join = restart(t, join, 2, filters)
	handle(t, join, q5Partial(t, "c1", 1, 10, 2), q5Partial(t, "c1", 2, 20, 3))

	if got := averages(t, filters); len(got) != 1 || got[0] != 6 {
		t.Errorf("averages = %v, want only 6", got)
	}
}

// the partial of sum 2 was cut, so it is not saved and it is counted when it comes again
func TestCrashWritingAPartialCountsItOnTheRedelivery(t *testing.T) {
	dir := stateDir(t)
	filters := middlewaretest.New()
	join := newJoin(t, 3, middlewaretest.New(), filters)

	handle(t, join, q5Partial(t, "c1", 1, 10, 2), q5Partial(t, "c1", 2, 20, 3))
	_ = join.log.Close()
	cutLastByte(t, dir)
	join = newJoin(t, 3, middlewaretest.New(), filters)
	handle(t, join, q5Partial(t, "c1", 2, 20, 3), q5Partial(t, "c1", 3, 6, 1))

	if average := onlyAverage(t, filters); average != 6 {
		t.Errorf("average = %v, want 6", average)
	}
}

// the average reached the filters but it died before finishing the client:
// the redelivery sends it again with the same value
func TestCrashAfterSendingTheAverageSendsTheSameOne(t *testing.T) {
	stateDir(t)
	filters := middlewaretest.New()
	filters.FailAfterSendAt(1)
	join := newJoin(t, 2, middlewaretest.New(), filters)

	handle(t, join, q5Partial(t, "c1", 1, 10, 2))
	if err := join.process(q5Partial(t, "c1", 2, 20, 3)); err == nil {
		t.Fatal("process: want the send error")
	}
	join = restart(t, join, 2, filters)
	handle(t, join, q5Partial(t, "c1", 2, 20, 3))

	if got := averages(t, filters); len(got) != 2 {
		t.Fatalf("averages = %v, want the first one and the retry", got)
	}
	if average := onlyAverage(t, filters); average != 6 {
		t.Errorf("average = %v, want 6", average)
	}
}

// it died after finishing the client: late copies do not send it again
func TestCrashAfterFinishingIgnoresTheRedeliveries(t *testing.T) {
	stateDir(t)
	filters := middlewaretest.New()
	join := newJoin(t, 2, middlewaretest.New(), filters)

	handle(t, join, q5Partial(t, "c1", 1, 10, 2), q5Partial(t, "c1", 2, 20, 3))
	join = restart(t, join, 2, filters)
	handle(t, join, q5Partial(t, "c1", 1, 10, 2), q5Partial(t, "c1", 2, 20, 3))

	if got := averages(t, filters); len(got) != 1 {
		t.Errorf("averages = %v, want only the one before the crash", got)
	}
	if _, ok := join.clientPartials["c1"]; ok {
		t.Error("c1 kept in memory after the restart")
	}
}

// dies before the ack of each message in turn: everything from it on comes
// again, and the average is always the one without crashes
func TestCrashAtAnyMessageGivesTheSameAverage(t *testing.T) {
	msgs := func(t *testing.T) []middleware.Message {
		return []middleware.Message{
			q5Partial(t, "c1", 1, 10, 2),
			q5Partial(t, "c1", 2, 20, 3),
			q5Partial(t, "c1", 3, 6, 1),
		}
	}

	for crashAt := range msgs(t) {
		stateDir(t)
		filters := middlewaretest.New()
		join := newJoin(t, 3, middlewaretest.New(), filters)
		all := msgs(t)

		handle(t, join, all[:crashAt+1]...)
		join = restart(t, join, 3, filters)
		handle(t, join, all[crashAt:]...)

		if average := onlyAverage(t, filters); average != 6 {
			t.Errorf("crash at message %d: average = %v, want 6", crashAt, average)
		}
	}
}

// an abort before the average: after the restart the client is still dropped
func TestAbortThenRestartDropsTheClient(t *testing.T) {
	stateDir(t)
	filters := middlewaretest.New()
	join := newJoin(t, 3, middlewaretest.New(), filters)

	handle(t, join, q5Partial(t, "c1", 1, 10, 2), abort(t, "c1"))
	join = restart(t, join, 3, filters)
	handle(t, join, q5Partial(t, "c1", 2, 20, 3), q5Partial(t, "c1", 3, 6, 1))

	if got := averages(t, filters); len(got) != 0 {
		t.Errorf("averages = %v, want none", got)
	}
}
