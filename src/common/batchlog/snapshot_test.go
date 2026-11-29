package batchlog

import (
	"encoding/hex"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"tp-wikimedia/common/appendlog"
)

// opens the log in dir for a node with snapshots (1 upstream, replicas 1) and
// returns it with the states Open restored and the effects it replayed
func openSnap(t *testing.T, dir string) (*SnapshotLog, []applied, []applied) {
	t.Helper()
	var restored, replayed []applied
	l, err := OpenWithSnapshots(dir, 1, 1,
		func(c string, state []byte) { restored = append(restored, applied{c, string(state)}) },
		func(c string, effect []byte) { replayed = append(replayed, applied{c, string(effect)}) })
	if err != nil {
		t.Fatalf("OpenWithSnapshots failed: %v", err)
	}
	t.Cleanup(func() { l.Close() })
	return l, restored, replayed
}

func snap(t *testing.T, l *SnapshotLog, state string) {
	t.Helper()
	if err := l.Snapshot(client, []byte(state)); err != nil {
		t.Fatalf("Snapshot failed: %v", err)
	}
}

func closeLog(t *testing.T, l interface{ Close() error }) {
	t.Helper()
	if err := l.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
}

// path of the log file of client in dir
func logFile(t *testing.T, dir string) string {
	t.Helper()
	paths, _ := filepath.Glob(filepath.Join(dir, "client_record_*.bin"))
	if len(paths) != 1 {
		t.Fatalf("log files in %s = %v, want 1", dir, paths)
	}
	return paths[0]
}

func TestReopenRestoresSnapshotAndReplaysOnlyLaterBatches(t *testing.T) {
	dir := t.TempDir()
	l, _, _ := openSnap(t, dir)
	batch(t, l, 1, "a")
	batch(t, l, 2, "b")
	snap(t, l, "ab")
	batch(t, l, 3, "c")
	closeLog(t, l)

	_, restored, replayed := openSnap(t, dir)

	if want := []applied{{client, "ab"}}; !slices.Equal(restored, want) {
		t.Errorf("restored %v, want %v", restored, want)
	}
	if want := []applied{{client, "c"}}; !slices.Equal(replayed, want) {
		t.Errorf("replayed %v, want %v", replayed, want)
	}
}

func TestBatchInSnapshotIsDuplicateAfterReopen(t *testing.T) {
	dir := t.TempDir()
	l, _, _ := openSnap(t, dir)
	batch(t, l, 1, "a")
	snap(t, l, "a")
	closeLog(t, l)

	reopened, _, _ := openSnap(t, dir)

	if res := batch(t, reopened, 1, "a"); !res.Duplicate {
		t.Error("Batch(1) after reopen is not Duplicate, but it is in the snapshot")
	}
}

func TestSnapshotKeepsSentCounts(t *testing.T) {
	dir := t.TempDir()
	l, _, _ := openSnap(t, dir)
	sentCount(t, l, "parser_1", 2)
	batch(t, l, 1, "a")
	snap(t, l, "a")
	closeLog(t, l)

	reopened, _, _ := openSnap(t, dir)

	if res := batch(t, reopened, 2, "b"); !res.Complete {
		t.Error("Batch(2) after reopen is not Complete: the snapshot lost the sent count or k 1")
	}
}

func TestClientWithOnlyASnapshotIsRestored(t *testing.T) {
	dir := t.TempDir()
	l, _, _ := openSnap(t, dir)
	batch(t, l, 1, "a")
	snap(t, l, "a")
	closeLog(t, l)

	_, restored, replayed := openSnap(t, dir)

	if want := []applied{{client, "a"}}; !slices.Equal(restored, want) || len(replayed) != 0 {
		t.Errorf("restored %v and replayed %v, want %v and nothing", restored, replayed, want)
	}
}

func TestFinishDropsTheSnapshot(t *testing.T) {
	dir := t.TempDir()
	l, _, _ := openSnap(t, dir)
	batch(t, l, 1, "a")
	snap(t, l, "a")
	if err := l.Finish(client); err != nil {
		t.Fatalf("Finish failed: %v", err)
	}
	closeLog(t, l)

	_, restored, _ := openSnap(t, dir)

	if len(restored) != 0 {
		t.Errorf("restored %v after Finish, want nothing", restored)
	}
}

// died writing a new snapshot, before the rename: the temp file is ignored
// and the previous snapshot is still there
func TestSnapshotLeftHalfWrittenIsIgnored(t *testing.T) {
	dir := t.TempDir()
	l, _, _ := openSnap(t, dir)
	batch(t, l, 1, "a")
	snap(t, l, "a")
	closeLog(t, l)
	tmp := filepath.Join(dir, "state_"+hex.EncodeToString([]byte(client))+".bin.tmp-1")
	if err := os.WriteFile(tmp, []byte{0xff}, 0o644); err != nil {
		t.Fatalf("writing temp file: %v", err)
	}

	_, restored, _ := openSnap(t, dir)

	if want := []applied{{client, "a"}}; !slices.Equal(restored, want) {
		t.Errorf("restored %v, want %v", restored, want)
	}
}

func TestOpenWithoutRestoreRejectsASnapshot(t *testing.T) {
	dir := t.TempDir()
	l, _, _ := openSnap(t, dir)
	batch(t, l, 1, "a")
	snap(t, l, "a")
	closeLog(t, l)

	if _, err := Open(dir, 1, 1, func(string, []byte) {}); err == nil {
		t.Error("Open of a log with a snapshot and no restore did not fail")
	}
}

func TestSnapshotTrimsTheLog(t *testing.T) {
	dir := t.TempDir()
	l, _, _ := openSnap(t, dir)
	batch(t, l, 1, "a")
	snap(t, l, "a")

	if clients, _ := appendlog.New(dir).Clients(); len(clients) != 0 {
		t.Errorf("clients with a log after Snapshot = %v, want none", clients)
	}
}

// died after renaming the snapshot and before deleting the log: the batches of
// that log are already in the snapshot and are not applied again
func TestDiesBeforeTrimmingTheLog(t *testing.T) {
	dir := t.TempDir()
	l, _, _ := openSnap(t, dir)
	batch(t, l, 1, "a")
	batch(t, l, 2, "b")
	path := logFile(t, dir)
	beforeTrim, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading log: %v", err)
	}
	snap(t, l, "ab")
	closeLog(t, l)
	if err := os.WriteFile(path, beforeTrim, 0o644); err != nil {
		t.Fatalf("putting the log back: %v", err)
	}

	_, restored, replayed := openSnap(t, dir)

	if want := []applied{{client, "ab"}}; !slices.Equal(restored, want) || len(replayed) != 0 {
		t.Errorf("restored %v and replayed %v, want %v and nothing", restored, replayed, want)
	}
}
