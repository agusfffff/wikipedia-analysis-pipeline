package join

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/middleware/middlewaretest"
	"tp-wikimedia/common/model"
)

// x adds up to 4 across the batches, y to 1
func crashInput(t *testing.T) []middleware.Message {
	return []middleware.Message{
		sumBatch(t, "c1", 1, pair("x", 1), pair("y", 1)),
		sumBatch(t, "c1", 2, pair("x", 2)),
		sumBatch(t, "c1", 3, pair("x", 1)),
		parsedEOF(t, "c1", 1, 3),
	}
}

// processes msgs; when a message fails, or after message dieAt, the reducer
// dies and comes back on the same dir, and the message is delivered again.
// cut: it died in the middle of writing its last record, and dies once more
// after the redelivery so the rest is read back from that log
func runWithCrash(t *testing.T, msgs []middleware.Message, join middleware.Middleware, dieAt int, cut bool) {
	t.Helper()
	dir := t.TempDir()
	open := func() *Reducer {
		reducer, err := NewReducer(ReducerConfig{Id: 1, ParserQuantity: 1, JoinPrefix: "join", JoinAmount: 1, StateDir: dir}, middlewaretest.New(), join)
		if err != nil {
			t.Fatalf("NewReducer: %v", err)
		}
		return reducer
	}
	reducer := open()
	defer func() { _ = reducer.log.Close() }()

	for i, msg := range msgs {
		if err := reducer.process(msg); err == nil && i != dieAt {
			continue
		}
		_ = reducer.log.Close()
		if cut {
			cutLastByte(dir)
		}
		reducer = open()
		if err := reducer.process(msg); err != nil {
			t.Fatalf("redelivery of message %d: %v", i, err)
		}
		if cut {
			_ = reducer.log.Close()
			reducer = open()
		}
	}
}

func cutLastByte(dir string) {
	logs, _ := filepath.Glob(filepath.Join(dir, "client_record_*.bin"))
	for _, path := range logs {
		if info, err := os.Stat(path); err == nil && info.Size() > 0 {
			_ = os.Truncate(path, info.Size()-1)
		}
	}
}

// what the join keeps: one top per reducer, so every top sent must be the same
func checkJoin(t *testing.T, join *middlewaretest.FakeMiddleware) {
	t.Helper()
	sent := join.GetSent()
	if len(sent) == 0 {
		t.Fatal("no top sent")
	}
	want := []model.Q4Result{{Word: "x", Count: 4}, {Word: "y", Count: 1}}
	for _, s := range sent {
		_, _, items, _, err := inner.DeserializeTop20LocalBatch(&s.Msg)
		if err != nil {
			t.Fatalf("deserializing top: %v", err)
		}
		if len(items) != 2 || items[0] != want[0] || items[1] != want[1] {
			t.Fatalf("top = %v, want %v", items, want)
		}
	}
}

func TestCrashLosesAndRepeatsNothing(t *testing.T) {
	t.Run("the top does not reach the broker", func(t *testing.T) {
		join := middlewaretest.New()
		join.FailSendAt(1)
		runWithCrash(t, crashInput(t), join, -1, false)
		checkJoin(t, join)
	})
	t.Run("dies after sending the top", func(t *testing.T) {
		join := middlewaretest.New()
		join.FailAfterSendAt(1)
		runWithCrash(t, crashInput(t), join, -1, false)
		checkJoin(t, join)
	})
	for i := range crashInput(t) {
		t.Run(fmt.Sprintf("dies before acking message %d", i), func(t *testing.T) {
			join := middlewaretest.New()
			runWithCrash(t, crashInput(t), join, i, false)
			checkJoin(t, join)
		})
		t.Run(fmt.Sprintf("dies writing the record of message %d", i), func(t *testing.T) {
			join := middlewaretest.New()
			runWithCrash(t, crashInput(t), join, i, true)
			checkJoin(t, join)
		})
	}
}
