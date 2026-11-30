package batchlog

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// the batches before the snapshot are in the state, only the later ones replay
func TestReopenRestoresSnapshotAndReplaysLaterBatches(t *testing.T) {
	dir := t.TempDir()

	log, err := OpenWithSnapshots(dir, 1, 1, noApply, noApply)
	if err != nil {
		t.Fatal(err)
	}

	log.Batch(client, 1, []byte("a"))
	log.Snapshot(client, []byte("a"))
	log.Batch(client, 2, []byte("b"))
	log.Close()

	//restarts log
	var restored, replayed []string
	log, err = OpenWithSnapshots(dir, 1, 1,
		func(client string, state []byte) { restored = append(restored, string(state)) },
		func(client string, effect []byte) { replayed = append(replayed, string(effect)) })
	if err != nil {
		t.Fatal(err)
	}

	defer log.Close()

	if !slices.Equal(restored, []string{"a"}) {
		t.Errorf("restored %v, want [a]", restored)
	}
	if !slices.Equal(replayed, []string{"b"}) {
		t.Errorf("replayed %v, want [b]", replayed)
	}
}

// parser_1 sent 2 batches: the count and batch 1 are in the snapshot
func TestSnapshotKeepsSeenAndSentCounts(t *testing.T) {
	dir := t.TempDir()

	log, err := OpenWithSnapshots(dir, 1, 1, noApply, noApply)
	if err != nil {
		t.Fatal(err)
	}

	log.SentCount(client, "parser_1", 2)
	log.Batch(client, 1, []byte("a"))
	log.Snapshot(client, []byte("a"))
	log.Close()

	log, err = OpenWithSnapshots(dir, 1, 1, noApply, noApply)
	if err != nil {
		t.Fatal(err)
	}

	defer log.Close()

	res, _ := log.Batch(client, 1, []byte("a"))
	if !res.Duplicate {
		t.Error("Batch(1) after reopen is not Duplicate")
	}
	res, _ = log.Batch(client, 2, []byte("b"))
	if !res.Complete {
		t.Error("Batch(2) after reopen is not Complete")
	}
}

func TestFinishDropsTheSnapshot(t *testing.T) {
	dir := t.TempDir()

	log, err := OpenWithSnapshots(dir, 1, 1, noApply, noApply)
	if err != nil {
		t.Fatal(err)
	}

	log.Batch(client, 1, []byte("a"))
	log.Snapshot(client, []byte("a"))
	if err := log.Finish(client); err != nil {
		t.Fatal(err)
	}

	log.Close()

	var restored []string
	log, err = OpenWithSnapshots(dir, 1, 1,
		func(client string, state []byte) { restored = append(restored, string(state)) },
		noApply)
	if err != nil {
		t.Fatal(err)
	}

	defer log.Close()

	if len(restored) != 0 {
		t.Errorf("restored %v after Finish, want nothing", restored)
	}
}

// died after saving the snapshot and before deleting the log: the batches of
// that log are already in the snapshot and are not applied again
func TestDiesBeforeTrimmingTheLog(t *testing.T) {
	dir := t.TempDir()
	log, err := OpenWithSnapshots(dir, 1, 1, noApply, noApply)
	if err != nil {
		t.Fatal(err)
	}

	log.Batch(client, 1, []byte("a"))
	logs, _ := filepath.Glob(filepath.Join(dir, "client_record_*.bin"))
	logBeforeSnapshot, _ := os.ReadFile(logs[0])
	log.Snapshot(client, []byte("a"))
	log.Close()
	os.WriteFile(logs[0], logBeforeSnapshot, 0o644) // the log was not deleted

	var restored, replayed []string
	log, err = OpenWithSnapshots(dir, 1, 1,
		func(client string, state []byte) { restored = append(restored, string(state)) },
		func(client string, effect []byte) { replayed = append(replayed, string(effect)) })
	if err != nil {
		t.Fatal(err)
	}

	defer log.Close()

	if !slices.Equal(restored, []string{"a"}) {
		t.Errorf("restored %v, want [a]", restored)
	}
	if len(replayed) != 0 {
		t.Errorf("replayed %v, but it is already in the snapshot", replayed)
	}
}

// a snapshot is made when the log is over the min and more than twice the
// last snapshot
func TestNeedsSnapshot(t *testing.T) {
	log, err := OpenWithSnapshots(t.TempDir(), 1, 1, noApply, noApply)
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	hundredBytes := []byte(strings.Repeat("x", 100))

	// log of 1 byte, min of 1000
	log.Batch(client, 1, []byte("a"))
	if log.NeedsSnapshot(client, 1000) {
		t.Error("NeedsSnapshot with a log under the minimum")
	}

	// snapshot of 100 and log of 100: under 200
	log.Snapshot(client, hundredBytes)
	log.Batch(client, 2, hundredBytes)
	if log.NeedsSnapshot(client, 1) {
		t.Error("NeedsSnapshot with a log under twice the snapshot")
	}

	// another 100: log of 200, twice the snapshot
	log.Batch(client, 3, hundredBytes)
	if !log.NeedsSnapshot(client, 1) {
		t.Error("no NeedsSnapshot with a log of twice the snapshot")
	}
}
