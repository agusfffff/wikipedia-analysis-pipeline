package q1

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/middleware/middlewaretest"
)

func crashInput(t *testing.T) []middleware.Message {
	return []middleware.Message{
		batch(t, "c1", 1, "A"),
		batch(t, "c1", 2, "B", "C"),
		batch(t, "c1", 3, "D"),
		parsedEOF(t, "c1", 1, 3),
	}
}

// processes msgs; when a message fails, or after message dieAt, the node dies
// and comes back on the same dir, and the message is delivered again.
// cut: it died in the middle of writing its last record, and dies once more
// after the redelivery so the rest is read back from that log
func runWithCrash(t *testing.T, msgs []middleware.Message, output middleware.Middleware, dieAt int, cut bool) {
	t.Helper()
	dir := t.TempDir()
	open := func() *ResultsQ1 {
		node, err := New(middlewaretest.New(), output, dir, 1, 1, 1)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		return node
	}
	node := open()
	defer func() { _ = node.log.Close() }()

	for i, msg := range msgs {
		if err := node.process(msg); err == nil && i != dieAt {
			continue
		}
		_ = node.log.Close()
		if cut {
			cutLastByte(dir)
		}
		node = open()
		if err := node.process(msg); err != nil {
			t.Fatalf("redelivery of message %d: %v", i, err)
		}
		if cut {
			_ = node.log.Close()
			node = open()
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

// what the client sees: the gateway drops a repeated (producer, seq)
func clientView(t *testing.T, sent []middlewaretest.Sent) (urls []string, ends int) {
	t.Helper()
	bySeq := map[uint32]string{}
	for _, s := range sent {
		if _, _, isEnd, _, _ := inner.DeserializeQueryResult(&s.Msg); isEnd {
			ends++
			continue
		}
		_, _, _, seq, _, payload, err := inner.DeserializeQueryResultWithSeq(&s.Msg)
		if err != nil {
			t.Fatalf("deserializing result: %v", err)
		}
		if previous, seen := bySeq[seq]; seen && previous != payload {
			t.Fatalf("seq %d sent twice with different content", seq)
		}
		bySeq[seq] = payload
	}
	for _, payload := range bySeq {
		urls = append(urls, urlsOf(t, payload)...)
	}
	slices.Sort(urls)
	return urls, ends
}

func checkClient(t *testing.T, output *middlewaretest.FakeMiddleware) {
	t.Helper()
	urls, ends := clientView(t, output.GetSent())
	if strings.Join(urls, ",") != "A,B,C,D" || ends == 0 {
		t.Errorf("client got %v and %d ends, want A,B,C,D once and the end", urls, ends)
	}
}

func TestCrashLosesAndRepeatsNothing(t *testing.T) {
	for n := 1; n <= 4; n++ { // 3 results + the end of query
		t.Run(fmt.Sprintf("send %d does not reach the broker", n), func(t *testing.T) {
			output := middlewaretest.New()
			output.FailSendAt(n)
			runWithCrash(t, crashInput(t), output, -1, false)
			checkClient(t, output)
		})
		t.Run(fmt.Sprintf("dies after send %d", n), func(t *testing.T) {
			output := middlewaretest.New()
			output.FailAfterSendAt(n)
			runWithCrash(t, crashInput(t), output, -1, false)
			checkClient(t, output)
		})
	}
	for i := range crashInput(t) {
		t.Run(fmt.Sprintf("dies before acking message %d", i), func(t *testing.T) {
			output := middlewaretest.New()
			runWithCrash(t, crashInput(t), output, i, false)
			checkClient(t, output)
		})
		t.Run(fmt.Sprintf("dies writing the record of message %d", i), func(t *testing.T) {
			output := middlewaretest.New()
			runWithCrash(t, crashInput(t), output, i, true)
			checkClient(t, output)
		})
	}
}
