package words_shared

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"tp-wikimedia/common/middleware/middlewaretest"
)

// the node dies and a new one comes back on the same dir
func restart(t *testing.T, wordsShared *WordsShared, dir string, output *middlewaretest.FakeMiddleware) *WordsShared {
	t.Helper()
	_ = wordsShared.log.Close()
	return newNode(t, dir, 1, output)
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

// what the client sees: the gateway drops a repeated seq, so a result sent
// twice has to be the same both times
func clientView(t *testing.T, output *middlewaretest.FakeMiddleware) (words string, ends int) {
	t.Helper()
	results, ends := published(t, output)
	received := map[uint32]string{}
	for _, r := range results {
		content := strings.Join(r.words, ",")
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
func TestCrashBeforeTheAckSendsTheWordOnce(t *testing.T) {
	dir := t.TempDir()
	output := middlewaretest.New()
	wordsShared := newNode(t, dir, 1, output)

	process(t, wordsShared, batch(t, "c1", 1, pair("a", "en", "fr")))
	wordsShared = restart(t, wordsShared, dir, output)
	process(t, wordsShared, batch(t, "c1", 1, pair("a", "en", "fr")))
	process(t, wordsShared, parsedEOF(t, "c1", 1, 1))

	if words, ends := clientView(t, output); words != "a" || ends == 0 {
		t.Errorf("client got %q and %d ends, want a and the end", words, ends)
	}
}

// "a" in en in batch 1 and in fr in batch 2
// batch 2 was cut, so it is not saved and "a" is completed when it comes again
// a broken last log doesnt break the restart
func TestCrashWritingABatchCountsItOnTheRedelivery(t *testing.T) {
	dir := t.TempDir()
	output := middlewaretest.New()
	wordsShared := newNode(t, dir, 1, output)

	process(t, wordsShared, batch(t, "c1", 1, pair("a", "en")))
	process(t, wordsShared, batch(t, "c1", 2, pair("a", "fr")))
	_ = wordsShared.log.Close()
	cutLastByte(t, dir)
	wordsShared = newNode(t, dir, 1, output)
	process(t, wordsShared, batch(t, "c1", 2, pair("a", "fr")))
	process(t, wordsShared, parsedEOF(t, "c1", 1, 2))

	if words, ends := clientView(t, output); words != "a" || ends == 0 {
		t.Errorf("client got %q and %d ends, want a and the end", words, ends)
	}
}

// it died before the result reached the broker: the ParsedEOF is nacked and
// the result is sent when it comes again
func TestResultSentAfterTheRestartWhenItDidNotReachTheBroker(t *testing.T) {
	dir := t.TempDir()
	output := middlewaretest.New()
	output.FailSendAt(1)
	wordsShared := newNode(t, dir, 1, output)

	process(t, wordsShared, batch(t, "c1", 1, pair("a", "en", "fr")))
	if err := wordsShared.process(parsedEOF(t, "c1", 1, 1)); err == nil {
		t.Fatal("expected the send of the result to fail")
	}
	wordsShared = restart(t, wordsShared, dir, output)
	process(t, wordsShared, parsedEOF(t, "c1", 1, 1))

	if words, ends := clientView(t, output); words != "a" || ends == 0 {
		t.Errorf("client got %q and %d ends, want a and the end", words, ends)
	}
}

// it died after sending the result, so it sends it again with the same seq
// and the client sees it once
func TestCrashAfterSendingTheResultTheClientSeesItOnce(t *testing.T) {
	dir := t.TempDir()
	output := middlewaretest.New()
	output.FailAfterSendAt(1)
	wordsShared := newNode(t, dir, 1, output)

	process(t, wordsShared, batch(t, "c1", 1, pair("a", "en", "fr")))
	if err := wordsShared.process(parsedEOF(t, "c1", 1, 1)); err == nil {
		t.Fatal("expected the send of the result to fail")
	}
	wordsShared = restart(t, wordsShared, dir, output)
	process(t, wordsShared, parsedEOF(t, "c1", 1, 1))

	if words, ends := clientView(t, output); words != "a" || ends == 0 {
		t.Errorf("client got %q and %d ends, want a and the end", words, ends)
	}
}
