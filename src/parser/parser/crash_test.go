package parser

import (
	"os"
	"path/filepath"
	"testing"
)

// the parser dies and a new one comes back on the same dir
func restart(t *testing.T, parser *Parser, dir string, q queues) *Parser {
	t.Helper()
	_ = parser.log.Close()
	return newParser(t, dir, q, 1)
}

// imitates the parser dying while writing logs -> truncates last byte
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

// the Q1 count results_q1 gets: it keeps the first ParsedEOF and drops the
// repeated ones, so every one has to say the same
func q1Count(t *testing.T, q queues) uint32 {
	t.Helper()
	eofs := parsedEOFs(t, q.q1)
	if len(eofs) == 0 {
		t.Fatal("no ParsedEOF sent to results_q1")
	}
	for _, eof := range eofs {
		if eof.q1 != eofs[0].q1 {
			t.Fatalf("ParsedEOF sent with %d and %d", eofs[0].q1, eof.q1)
		}
	}
	return eofs[0].q1
}

// it died after saving batch 1 but before the ack (process doesnt ack),
// so batch 1 redelivers
func TestCrashBeforeTheAckCountsTheBatchOnce(t *testing.T) {
	dir := t.TempDir()
	q := newQueues()
	parser := newParser(t, dir, q, 1)

	process(t, parser, batch(t, "c1", 1, onlyQ1))
	parser = restart(t, parser, dir, q)
	process(t, parser, batch(t, "c1", 1, onlyQ1))
	process(t, parser, gatewayEOF(t, "c1", 1))

	if got := q1Count(t, q); got != 1 {
		t.Errorf("ParsedEOF says %d Q1 batches, want 1", got)
	}
}

// batch 2 was cut, so it is not saved and it is counted when it comes again
// a broken last log doesnt break the restart
func TestCrashWritingABatchCountsItOnTheRedelivery(t *testing.T) {
	dir := t.TempDir()
	q := newQueues()
	parser := newParser(t, dir, q, 1)

	process(t, parser, batch(t, "c1", 1, onlyQ1))
	process(t, parser, batch(t, "c1", 2, onlyQ1))
	_ = parser.log.Close()
	cutLastByte(t, dir)
	parser = newParser(t, dir, q, 1)
	process(t, parser, batch(t, "c1", 2, onlyQ1))
	process(t, parser, gatewayEOF(t, "c1", 2))

	if got := q1Count(t, q); got != 2 {
		t.Errorf("ParsedEOF says %d Q1 batches, want 2", got)
	}
}

// it died before the ParsedEOF reached the broker (send 1 is the batch): the
// EOF is nacked and the ParsedEOF is sent when it comes again
func TestParsedEOFSentAfterTheRestartWhenItDidNotReachTheBroker(t *testing.T) {
	dir := t.TempDir()
	q := newQueues()
	q.q1.FailSendAt(2)
	parser := newParser(t, dir, q, 1)

	process(t, parser, batch(t, "c1", 1, onlyQ1))
	if err := parser.process(gatewayEOF(t, "c1", 1)); err == nil {
		t.Fatal("expected the send of the ParsedEOF to fail")
	}
	parser = restart(t, parser, dir, q)
	process(t, parser, gatewayEOF(t, "c1", 1))

	if got := q1Count(t, q); got != 1 {
		t.Errorf("ParsedEOF says %d Q1 batches, want 1", got)
	}
}

// it died after sending the ParsedEOF, so it sends it again with the same count
func TestCrashAfterSendingTheParsedEOFSendsTheSameCount(t *testing.T) {
	dir := t.TempDir()
	q := newQueues()
	q.q1.FailAfterSendAt(2)
	parser := newParser(t, dir, q, 1)

	process(t, parser, batch(t, "c1", 1, onlyQ1))
	if err := parser.process(gatewayEOF(t, "c1", 1)); err == nil {
		t.Fatal("expected the send of the ParsedEOF to fail")
	}
	parser = restart(t, parser, dir, q)
	process(t, parser, gatewayEOF(t, "c1", 1))

	if got := q1Count(t, q); got != 1 {
		t.Errorf("ParsedEOF says %d Q1 batches, want 1", got)
	}
}
