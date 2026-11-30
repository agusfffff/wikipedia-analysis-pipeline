package q2

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"tp-wikimedia/common/middleware/middlewaretest"
)

// the node dies and a new one comes back on the same dir
func restart(t *testing.T, resultsQ2 *ResultsQ2, dir string, output *middlewaretest.FakeMiddleware) *ResultsQ2 {
	t.Helper()
	_ = resultsQ2.log.Close()
	return newResultsQ2(t, dir, 1, output)
}

// imitates the node dying while writing logs -> truncates last byte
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

// what the client receives
func clientRecv(t *testing.T, output *middlewaretest.FakeMiddleware) (urls string, ends int) {
	t.Helper()
	results, ends := published(t, output)
	received := map[uint32]string{}
	for _, r := range results {
		content := strings.Join(r.urls, ",")
		if previous, seen := received[r.seq]; seen && previous != content {
			t.Fatalf("seq %d sent twice with different content", r.seq)
		}
		received[r.seq] = content
	}
	var all []string
	for _, content := range received {
		all = append(all, content)
	}
	slices.Sort(all)
	return strings.Join(all, ","), ends
}

// it died after saving batch 1 but before the ack (process doesnt ack),
// so batch 1 redelivers
func TestCrashBeforeTheAckSendsTheResultOnce(t *testing.T) {
	dir := t.TempDir()
	output := middlewaretest.New()
	resultsQ2 := newResultsQ2(t, dir, 1, output)

	process(t, resultsQ2, batch(t, "c1", 1, "A"))
	resultsQ2 = restart(t, resultsQ2, dir, output)
	process(t, resultsQ2, batch(t, "c1", 1, "A"))
	process(t, resultsQ2, parsedEOF(t, "c1", 1, 1))

	if urls, ends := clientRecv(t, output); urls != "A" || ends == 0 {
		t.Errorf("client got %q and %d ends, want A and the end", urls, ends)
	}
}

// batch 2 was cut, so it is not saved and it is sent when it comes again
// a broken last log doesnt break the restart
func TestCrashWritingABatchSendsItOnTheRedelivery(t *testing.T) {
	dir := t.TempDir()
	output := middlewaretest.New()
	resultsQ2 := newResultsQ2(t, dir, 1, output)

	process(t, resultsQ2, batch(t, "c1", 1, "A"))
	process(t, resultsQ2, batch(t, "c1", 2, "B"))
	_ = resultsQ2.log.Close()
	cutLastByte(t, dir)
	resultsQ2 = newResultsQ2(t, dir, 1, output)
	process(t, resultsQ2, batch(t, "c1", 2, "B"))
	process(t, resultsQ2, parsedEOF(t, "c1", 1, 2))

	if urls, ends := clientRecv(t, output); urls != "A,B" || ends == 0 {
		t.Errorf("client got %q and %d ends, want A,B and the end", urls, ends)
	}
}

// it died before the result reached the broker: the ParsedEOF is nacked and
// the result is sent when it comes again
func TestResultSentAfterTheRestartWhenItDidNotReachTheBroker(t *testing.T) {
	dir := t.TempDir()
	output := middlewaretest.New()
	output.FailSendAt(1)
	resultsQ2 := newResultsQ2(t, dir, 1, output)

	process(t, resultsQ2, batch(t, "c1", 1, "A"))
	if err := resultsQ2.process(parsedEOF(t, "c1", 1, 1)); err == nil {
		t.Fatal("expected the send of the result to fail")
	}
	resultsQ2 = restart(t, resultsQ2, dir, output)
	process(t, resultsQ2, parsedEOF(t, "c1", 1, 1))

	if urls, ends := clientRecv(t, output); urls != "A" || ends == 0 {
		t.Errorf("client got %q and %d ends, want A and the end", urls, ends)
	}
}

// it died after sending the result, so it sends it again with the same seq
// and the client sees it once
func TestCrashAfterSendingTheResultTheClientSeesItOnce(t *testing.T) {
	dir := t.TempDir()
	output := middlewaretest.New()
	output.FailAfterSendAt(1)
	resultsQ2 := newResultsQ2(t, dir, 1, output)

	process(t, resultsQ2, batch(t, "c1", 1, "A"))
	if err := resultsQ2.process(parsedEOF(t, "c1", 1, 1)); err == nil {
		t.Fatal("expected the send of the result to fail")
	}
	resultsQ2 = restart(t, resultsQ2, dir, output)
	process(t, resultsQ2, parsedEOF(t, "c1", 1, 1))

	if urls, ends := clientRecv(t, output); urls != "A" || ends == 0 {
		t.Errorf("client got %q and %d ends, want A and the end", urls, ends)
	}
}
