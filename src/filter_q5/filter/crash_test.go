package filter

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/middleware/middlewaretest"
)

// filter_q5 dies and a new one comes back on the same dir
func restart(t *testing.T, filter *AvgFilter, dir string, output middleware.Middleware) *AvgFilter {
	t.Helper()
	_ = filter.log.Close()
	return newFilter(t, config(dir), output)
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

// what the client ends up with: the gateway drops a repeated (producer, seq),
// so every copy of a seq has to say the same
func delivered(t *testing.T, output *middlewaretest.FakeMiddleware) (seqs []uint32, ends int) {
	t.Helper()
	results, queryEnds := published(t, output)
	bySeq := make(map[uint32][]string)
	for _, r := range results {
		if prev, ok := bySeq[r.seq]; ok && !slices.Equal(prev, r.urls) {
			t.Fatalf("seq %d sent with %v and %v", r.seq, prev, r.urls)
		}
		bySeq[r.seq] = r.urls
	}
	for seq := range bySeq {
		seqs = append(seqs, seq)
	}
	slices.Sort(seqs)
	return seqs, len(queryEnds)
}

// died after saving batch 1 but before the ack, so batch 1 redelivers
func TestCrashBeforeTheAckSendsTheBatchOnce(t *testing.T) {
	dir := t.TempDir()
	output := middlewaretest.New()
	filter := newFilter(t, config(dir), output)

	process(t, filter, countWordsBatch(t, "c1", 1, article("long", 20)))
	filter = restart(t, filter, dir, output)
	process(t, filter, countWordsBatch(t, "c1", 1, article("long", 20)), average(t, "c1", 10), parsedEOF(t, "c1", 1, 1))

	if results, _ := published(t, output); len(results) != 1 {
		t.Errorf("results = %+v, want batch 1 once", results)
	}
}

// batch 2 was cut, so it is not saved and it is sent when it comes again
func TestCrashWritingABatchSendsItOnTheRedelivery(t *testing.T) {
	dir := t.TempDir()
	output := middlewaretest.New()
	filter := newFilter(t, config(dir), output)

	process(t, filter, countWordsBatch(t, "c1", 1, article("a", 20)), countWordsBatch(t, "c1", 2, article("b", 20)))
	_ = filter.log.Close()
	cutLastByte(t, dir)
	filter = newFilter(t, config(dir), output)
	process(t, filter, countWordsBatch(t, "c1", 2, article("b", 20)), average(t, "c1", 10), parsedEOF(t, "c1", 1, 2))

	if seqs, ends := delivered(t, output); !slices.Equal(seqs, []uint32{1, 2}) || ends != 1 {
		t.Errorf("seqs = %v, ends = %d; want 1 and 2 and the end", seqs, ends)
	}
}

// died in the middle of the flush, after batch 2 reached the gateway: the
// redelivery sends what is missing, batch 2 again with the same seq
func TestCrashInTheMiddleOfTheFlushSendsWhatIsMissing(t *testing.T) {
	dir := t.TempDir()
	output := middlewaretest.New()
	output.FailAfterSendAt(2)
	filter := newFilter(t, config(dir), output)

	process(t, filter, average(t, "c1", 10),
		countWordsBatch(t, "c1", 1, article("a", 20)),
		countWordsBatch(t, "c1", 2, article("b", 20)),
		countWordsBatch(t, "c1", 3, article("c", 20)))
	if err := filter.process(parsedEOF(t, "c1", 1, 3)); err == nil {
		t.Fatal("process: want the send error")
	}
	filter = restart(t, filter, dir, output)
	process(t, filter, parsedEOF(t, "c1", 1, 3))

	if seqs, ends := delivered(t, output); !slices.Equal(seqs, []uint32{1, 2, 3}) || ends != 1 {
		t.Errorf("seqs = %v, ends = %d; want 1, 2, 3 and the end", seqs, ends)
	}
}

// the end reached the gateway but it died before finishing the client: the
// results are not sent again, only the end, which the gateway drops
func TestCrashAfterTheEndSendsOnlyTheEndAgain(t *testing.T) {
	dir := t.TempDir()
	output := middlewaretest.New()
	output.FailAfterSendAt(2) // the result of batch 1, then the end
	filter := newFilter(t, config(dir), output)

	process(t, filter, average(t, "c1", 10), countWordsBatch(t, "c1", 1, article("a", 20)))
	if err := filter.process(parsedEOF(t, "c1", 1, 1)); err == nil {
		t.Fatal("process: want the send error")
	}
	filter = restart(t, filter, dir, output)
	process(t, filter, parsedEOF(t, "c1", 1, 1))

	results, ends := published(t, output)
	if len(results) != 1 || len(ends) != 2 || ends[0] != ends[1] {
		t.Errorf("results = %+v, ends = %+v; want the result once and the same end twice", results, ends)
	}
}

// it died after finishing the client: late copies send nothing
func TestCrashAfterFinishingIgnoresTheRedeliveries(t *testing.T) {
	dir := t.TempDir()
	output := middlewaretest.New()
	filter := newFilter(t, config(dir), output)

	process(t, filter, average(t, "c1", 10), countWordsBatch(t, "c1", 1, article("a", 20)), parsedEOF(t, "c1", 1, 1))
	sent := len(output.GetSent())
	filter = restart(t, filter, dir, output)
	process(t, filter, countWordsBatch(t, "c1", 1, article("a", 20)), average(t, "c1", 10), parsedEOF(t, "c1", 1, 1))

	if got := len(output.GetSent()); got != sent {
		t.Errorf("published %d messages after the restart, want none", got-sent)
	}
}

// dies before the ack of each message in turn: everything from it on comes
// again, and the client gets the same results as without crashes
func TestCrashAtAnyMessageGivesTheSameResults(t *testing.T) {
	msgs := func(t *testing.T) []middleware.Message {
		return []middleware.Message{
			countWordsBatch(t, "c1", 1, article("a", 20)),
			average(t, "c1", 10),
			countWordsBatch(t, "c1", 2, article("b", 5)),
			parsedEOF(t, "c1", 1, 3),
			countWordsBatch(t, "c1", 3, article("c", 20)),
		}
	}

	for crashAt := range msgs(t) {
		dir := t.TempDir()
		output := middlewaretest.New()
		filter := newFilter(t, config(dir), output)
		all := msgs(t)

		process(t, filter, all[:crashAt+1]...)
		filter = restart(t, filter, dir, output)
		process(t, filter, all[crashAt:]...)

		if seqs, ends := delivered(t, output); !slices.Equal(seqs, []uint32{1, 3}) || ends == 0 {
			t.Errorf("crash at message %d: seqs = %v, ends = %d; want 1 and 3 and the end", crashAt, seqs, ends)
		}
	}
}

// an abort before the average: nothing is published, and what comes after is dropped
func TestAbortThenRestartDropsTheClient(t *testing.T) {
	dir := t.TempDir()
	output := middlewaretest.New()
	filter := newFilter(t, config(dir), output)

	process(t, filter, countWordsBatch(t, "c1", 1, article("a", 20)), abort(t, "c1"))
	filter = restart(t, filter, dir, output)
	process(t, filter, average(t, "c1", 10), countWordsBatch(t, "c1", 2, article("b", 20)), parsedEOF(t, "c1", 1, 2))

	if sent := output.GetSent(); len(sent) != 0 {
		t.Errorf("published %d messages for an aborted client, want 0", len(sent))
	}
	if paths, _ := filepath.Glob(filepath.Join(dir, "client_record_*.bin")); len(paths) != 0 {
		t.Errorf("log files left: %v", paths)
	}
}
