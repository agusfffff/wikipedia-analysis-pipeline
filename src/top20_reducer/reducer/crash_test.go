package join

import (
	"os"
	"path/filepath"
	"testing"

	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/middleware/middlewaretest"
	"tp-wikimedia/common/model"
)

// new reducer on dir
func openReducer(t *testing.T, dir string, join middleware.Middleware) *Reducer {
	t.Helper()
	config := ReducerConfig{Id: 1, ParserQuantity: 1, JoinPrefix: "join", JoinAmount: 1, StateDir: dir}
	reducer, err := NewReducer(config, middlewaretest.New(), join)
	if err != nil {
		t.Fatalf("NewReducer: %v", err)
	}
	return reducer
}

// the reducer dies and a new one comes back on the same dir
func restart(t *testing.T, reducer *Reducer, dir string, join middleware.Middleware) *Reducer {
	t.Helper()
	_ = reducer.log.Close()
	return openReducer(t, dir, join)
}

func process(t *testing.T, reducer *Reducer, msg middleware.Message) {
	t.Helper()
	if err := reducer.process(msg); err != nil {
		t.Fatalf("process: %v", err)
	}
}

// imitates the reducer dying while writing logs -> trucates last byte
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

// it died after saving batch 1 but before the ack (process doesnt ack),
// so batch 1 redelivers
func TestCrashBeforeTheAckCountsTheBatchOnce(t *testing.T) {
	dir := t.TempDir()
	join := middlewaretest.New()
	reducer := openReducer(t, dir, join)
	defer func() { _ = reducer.log.Close() }()

	process(t, reducer, sumBatch(t, "client1", 1, pair("x", 2)))
	reducer = restart(t, reducer, dir, join)
	process(t, reducer, sumBatch(t, "client1", 1, pair("x", 2)))
	process(t, reducer, parsedEOF(t, "client1", 1, 1))

	got := tops(t, join.GetSent())
	if len(got) != 1 || got[0].items[0] != (model.Q4Result{Word: "x", Count: 2}) {
		t.Errorf("expected one top with x 2, got %v", got)
	}
}

// batch 2 was cut, so it is not saved and it is counted when it comes again
// a broken last log doesnt break the restart
func TestCrashWritingABatchCountsItOnTheRedelivery(t *testing.T) {
	dir := t.TempDir()
	join := middlewaretest.New()
	reducer := openReducer(t, dir, join)
	defer func() { _ = reducer.log.Close() }()

	process(t, reducer, sumBatch(t, "client1", 1, pair("x", 2)))
	process(t, reducer, sumBatch(t, "client1", 2, pair("x", 1)))
	_ = reducer.log.Close()
	cutLastByte(t, dir)
	reducer = openReducer(t, dir, join)
	process(t, reducer, sumBatch(t, "client1", 2, pair("x", 1)))
	process(t, reducer, parsedEOF(t, "client1", 1, 2))

	got := tops(t, join.GetSent())
	if len(got) != 1 || got[0].items[0] != (model.Q4Result{Word: "x", Count: 3}) {
		t.Errorf("expected one top with x 3, got %v", got)
	}
}

// it died before sending the top: the ParsedEOF is nacked and the top is
// sent when it comes again
func TestTopSentAfterTheRestartWhenItDidNotReachTheBroker(t *testing.T) {
	dir := t.TempDir()
	join := middlewaretest.New()
	join.FailSendAt(1)
	reducer := openReducer(t, dir, join)
	defer func() { _ = reducer.log.Close() }()

	process(t, reducer, sumBatch(t, "client1", 1, pair("x", 2)))
	if err := reducer.process(parsedEOF(t, "client1", 1, 1)); err == nil {
		t.Fatal("expected the send of the top to fail")
	}
	reducer = restart(t, reducer, dir, join)
	process(t, reducer, parsedEOF(t, "client1", 1, 1))

	got := tops(t, join.GetSent())
	if len(got) != 1 || got[0].items[0] != (model.Q4Result{Word: "x", Count: 2}) {
		t.Errorf("expected one top with x 2, got %v", got)
	}
}

// it died after sending the top, so it sends it again: the join keeps one,
// so both have to be the same
func TestCrashAfterSendingTheTopSendsTheSameTop(t *testing.T) {
	dir := t.TempDir()
	join := middlewaretest.New()
	join.FailAfterSendAt(1)
	reducer := openReducer(t, dir, join)
	defer func() { _ = reducer.log.Close() }()

	process(t, reducer, sumBatch(t, "client1", 1, pair("x", 2)))
	if err := reducer.process(parsedEOF(t, "client1", 1, 1)); err == nil {
		t.Fatal("expected the send of the top to fail")
	}
	reducer = restart(t, reducer, dir, join)
	process(t, reducer, parsedEOF(t, "client1", 1, 1))

	got := tops(t, join.GetSent())
	if len(got) != 2 || got[0].items[0] != got[1].items[0] {
		t.Errorf("expected the same top twice, got %v", got)
	}
}
