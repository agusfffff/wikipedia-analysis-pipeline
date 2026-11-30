package sum

import (
	"os"
	"path/filepath"
	"testing"

	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/middleware/middlewaretest"
)

// sum_q5 dies and a new one comes back on the same dir
func restart(t *testing.T, sum *Sum, dir string, parsers int, join middleware.Middleware) *Sum {
	t.Helper()
	_ = sum.log.Close()
	return newSum(t, config(dir, parsers), join)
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

// avg_joiner keeps one partial per replica: every one sent has to say the same
func onlyPartial(t *testing.T, join *middlewaretest.FakeMiddleware) sentPartial {
	t.Helper()
	got := partials(t, join)
	if len(got) == 0 {
		t.Fatal("no partial sent")
	}
	for _, p := range got {
		if p != got[0] {
			t.Fatalf("partials sent with different values: %+v", got)
		}
	}
	return got[0]
}

// died after saving batch 1 but before the ack, so batch 1 redelivers
func TestCrashBeforeTheAckCountsTheBatchOnce(t *testing.T) {
	dir := t.TempDir()
	join := middlewaretest.New()
	sum := newSum(t, config(dir, 1), join)

	process(t, sum, countWordsSum(t, "c1", 1, 10, 2))
	sum = restart(t, sum, dir, 1, join)
	process(t, sum, countWordsSum(t, "c1", 1, 10, 2), countWordsSum(t, "c1", 2, 5, 1), parsedEOF(t, "c1", 1, 2))

	if p := onlyPartial(t, join); p.sum != 15 || p.n != 3 {
		t.Errorf("partial = %+v, want sum 15 and n 3", p)
	}
}

// batch 2 was cut, so it is not saved and it is counted when it comes again
func TestCrashWritingABatchCountsItOnTheRedelivery(t *testing.T) {
	dir := t.TempDir()
	join := middlewaretest.New()
	sum := newSum(t, config(dir, 1), join)

	process(t, sum, countWordsSum(t, "c1", 1, 10, 2), countWordsSum(t, "c1", 2, 5, 1))
	_ = sum.log.Close()
	cutLastByte(t, dir)
	sum = newSum(t, config(dir, 1), join)
	process(t, sum, countWordsSum(t, "c1", 2, 5, 1), parsedEOF(t, "c1", 1, 2))

	if p := onlyPartial(t, join); p.sum != 15 || p.n != 3 {
		t.Errorf("partial = %+v, want sum 15 and n 3", p)
	}
}

// the ParsedEOF of parser 1 was saved but not acked: its redelivery is not
// counted again and it still waits for parser 2
func TestCrashAfterTheParsedEOFWaitsForTheOtherParser(t *testing.T) {
	dir := t.TempDir()
	join := middlewaretest.New()
	sum := newSum(t, config(dir, 2), join)

	process(t, sum, countWordsSum(t, "c1", 1, 10, 2), parsedEOF(t, "c1", 1, 1))
	sum = restart(t, sum, dir, 2, join)
	process(t, sum, parsedEOF(t, "c1", 1, 1))
	if got := partials(t, join); len(got) != 0 {
		t.Fatalf("partials = %+v, want none before parser 2", got)
	}

	process(t, sum, countWordsSum(t, "c1", 2, 5, 1), parsedEOF(t, "c1", 2, 1))
	if p := onlyPartial(t, join); p.sum != 15 || p.n != 3 {
		t.Errorf("partial = %+v, want sum 15 and n 3", p)
	}
}

// the partial reached avg_joiner but it died before finishing the client:
// the redelivery sends it again with the same values
func TestCrashAfterSendingThePartialSendsTheSameOne(t *testing.T) {
	dir := t.TempDir()
	join := middlewaretest.New()
	join.FailAfterSendAt(1)
	sum := newSum(t, config(dir, 1), join)

	process(t, sum, countWordsSum(t, "c1", 1, 10, 2))
	if err := sum.process(parsedEOF(t, "c1", 1, 1)); err == nil {
		t.Fatal("process: want the send error")
	}
	sum = restart(t, sum, dir, 1, join)
	process(t, sum, parsedEOF(t, "c1", 1, 1))

	if got := partials(t, join); len(got) != 2 {
		t.Fatalf("partials = %+v, want the first one and the retry", got)
	}
	if p := onlyPartial(t, join); p.sum != 10 || p.n != 2 {
		t.Errorf("partial = %+v, want sum 10 and n 2", p)
	}
}

// it died after finishing the client: late copies do not send it again
func TestCrashAfterFinishingIgnoresTheRedeliveries(t *testing.T) {
	dir := t.TempDir()
	join := middlewaretest.New()
	sum := newSum(t, config(dir, 1), join)

	process(t, sum, countWordsSum(t, "c1", 1, 10, 2), parsedEOF(t, "c1", 1, 1))
	sum = restart(t, sum, dir, 1, join)
	process(t, sum, countWordsSum(t, "c1", 1, 10, 2), parsedEOF(t, "c1", 1, 1))

	if got := partials(t, join); len(got) != 1 {
		t.Errorf("partials = %+v, want only the one before the crash", got)
	}
}

// dies before the ack of each message in turn: everything from it on comes
// again, and the partial is always the one without crashes
func TestCrashAtAnyMessageGivesTheSamePartial(t *testing.T) {
	msgs := func(t *testing.T) []middleware.Message {
		return []middleware.Message{
			countWordsSum(t, "c1", 1, 10, 2),
			parsedEOF(t, "c1", 1, 2),
			countWordsSum(t, "c1", 2, 5, 1),
			countWordsSum(t, "c1", 3, 7, 4),
			parsedEOF(t, "c1", 2, 1),
		}
	}

	for crashAt := range msgs(t) {
		dir := t.TempDir()
		join := middlewaretest.New()
		sum := newSum(t, config(dir, 2), join)
		all := msgs(t)

		process(t, sum, all[:crashAt+1]...)
		sum = restart(t, sum, dir, 2, join)
		process(t, sum, all[crashAt:]...)

		if p := onlyPartial(t, join); p.sum != 22 || p.n != 7 {
			t.Errorf("crash at message %d: partial = %+v, want sum 22 and n 7", crashAt, p)
		}
	}
}
