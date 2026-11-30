package appendlog

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"testing"
)

func collectRecords(t *testing.T, cr *Log, clientID string) [][]byte {
	t.Helper()
	var got [][]byte
	err := cr.ForEach(clientID, func(record []byte) error {
		got = append(got, append([]byte(nil), record...))
		return nil
	})
	if err != nil {
		t.Fatalf("ForEach(%q) failed: %v", clientID, err)
	}
	return got
}

func TestAppendForEachAndDrop(t *testing.T) {
	dir := t.TempDir()
	cr := New(dir)
	clientID := "gateway_1:client_42"

	want := [][]byte{[]byte("first-record"), []byte("second-record")}
	for _, rec := range want {
		if err := cr.Append(clientID, rec); err != nil {
			t.Fatalf("Append failed: %v", err)
		}
	}

	got := collectRecords(t, cr, clientID)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got records %q, want %q", got, want)
	}

	if err := cr.Drop(clientID); err != nil {
		t.Fatalf("Drop failed: %v", err)
	}

	afterDrop := collectRecords(t, cr, clientID)
	if len(afterDrop) != 0 {
		t.Fatalf("expected 0 records after Drop, got %d", len(afterDrop))
	}
}

func TestRecoversRecordsAfterRestart(t *testing.T) {
	dir := t.TempDir()
	clientID := "gateway_2:c99"

	// First instance before crash
	cr1 := New(dir)
	if err := cr1.Append(clientID, []byte("rec-1")); err != nil {
		t.Fatalf("Append 1 failed: %v", err)
	}
	if err := cr1.Append(clientID, []byte("rec-2")); err != nil {
		t.Fatalf("Append 2 failed: %v", err)
	}
	// Close underlying handle to simulate process exit on Windows
	for _, sf := range cr1.files {
		_ = sf.f.Close()
	}

	// Second instance after restart (empty in-memory map)
	cr2 := New(dir)
	gotBeforeAppend := collectRecords(t, cr2, clientID)
	wantInitial := [][]byte{[]byte("rec-1"), []byte("rec-2")}
	if !reflect.DeepEqual(gotBeforeAppend, wantInitial) {
		t.Fatalf("recovered %q before append, want %q", gotBeforeAppend, wantInitial)
	}

	// Append another record on the restarted instance
	if err := cr2.Append(clientID, []byte("rec-3")); err != nil {
		t.Fatalf("Append 3 after restart failed: %v", err)
	}

	gotAfterAppend := collectRecords(t, cr2, clientID)
	wantFinal := [][]byte{[]byte("rec-1"), []byte("rec-2"), []byte("rec-3")}
	if !reflect.DeepEqual(gotAfterAppend, wantFinal) {
		t.Fatalf("got %q after restart append, want %q", gotAfterAppend, wantFinal)
	}

	// Drop from a fresh third instance (not in memory map)
	for _, sf := range cr2.files {
		_ = sf.f.Close()
	}
	cr3 := New(dir)
	if err := cr3.Drop(clientID); err != nil {
		t.Fatalf("Drop on fresh instance failed: %v", err)
	}
	if left := collectRecords(t, cr3, clientID); len(left) != 0 {
		t.Fatalf("expected empty after Drop on fresh instance, got %q", left)
	}
}

func TestRepairsTruncatedTrailingRecordOnRestart(t *testing.T) {
	dir := t.TempDir()
	clientID := "gateway_1:c7"

	cr1 := New(dir)
	if err := cr1.Append(clientID, []byte("valid-1")); err != nil {
		t.Fatalf("Append 1 failed: %v", err)
	}
	if err := cr1.Append(clientID, []byte("valid-2")); err != nil {
		t.Fatalf("Append 2 failed: %v", err)
	}
	for _, sf := range cr1.files {
		_ = sf.f.Close()
	}

	// Simulate an abrupt crash mid-write: append a 4-byte size header claiming 50 bytes,
	// followed by only 7 bytes of corrupt partial data.
	path := cr1.filePath(clientID)
	rawFile, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatalf("opening raw file: %v", err)
	}
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], 50)
	_, _ = rawFile.Write(hdr[:])
	_, _ = rawFile.Write([]byte("partial"))
	_ = rawFile.Close()

	// Restarted instance: first test ForEach ignores the partial tail,
	// then test Append repairs the file and appends cleanly.
	cr2 := New(dir)
	got := collectRecords(t, cr2, clientID)
	want := [][]byte{[]byte("valid-1"), []byte("valid-2")}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("ForEach on truncated file got %q, want %q", got, want)
	}

	if err := cr2.Append(clientID, []byte("valid-3")); err != nil {
		t.Fatalf("Append after truncated tail failed: %v", err)
	}

	gotAfterRepair := collectRecords(t, cr2, clientID)
	wantAfterRepair := [][]byte{[]byte("valid-1"), []byte("valid-2"), []byte("valid-3")}
	if !reflect.DeepEqual(gotAfterRepair, wantAfterRepair) {
		t.Fatalf("got %q after repair + append, want %q", gotAfterRepair, wantAfterRepair)
	}
	_ = cr2.Drop(clientID)
}


func TestClientsListsOnlyClientsWithRecordsAfterRestart(t *testing.T) {
	dir := t.TempDir()
	cr := New(dir)
	// Windows cannot remove the temp dir while the files are open
	t.Cleanup(func() { cr.Close() })
	for _, clientID := range []string{"gateway_1:a", "gateway_2:b", "gateway_1:dropped"} {
		if err := cr.Append(clientID, []byte("record")); err != nil {
			t.Fatalf("Append(%q) failed: %v", clientID, err)
		}
	}
	if err := cr.Drop("gateway_1:dropped"); err != nil {
		t.Fatalf("Drop failed: %v", err)
	}

	got, err := New(dir).Clients()
	if err != nil {
		t.Fatalf("Clients failed: %v", err)
	}
	sort.Strings(got)
	want := []string{"gateway_1:a", "gateway_2:b"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Clients() = %q, want %q", got, want)
	}
}

func TestClientsOfMissingDirIsEmpty(t *testing.T) {
	got, err := New(filepath.Join(t.TempDir(), "missing")).Clients()
	if err != nil || len(got) != 0 {
		t.Fatalf("Clients() = %q, %v; want no clients and no error", got, err)
	}
}

// A failed write must not leave the client stuck: bufio.Writer keeps returning
// its first error, so without reopening the file every later Append would fail
// and the node would nack and get the same batch back forever.
func TestAppendRecoversAfterAFailedWrite(t *testing.T) {
	cr := New(t.TempDir())
	t.Cleanup(func() { cr.Close() })
	clientID := "gateway_1:client_1"
	if err := cr.Append(clientID, []byte("first")); err != nil {
		t.Fatalf("Append failed: %v", err)
	}
	// an I/O error under the open file
	cr.files[clientID].f.Close()
	if err := cr.Append(clientID, []byte("lost")); err == nil {
		t.Fatal("Append into a closed file returned nil")
	}

	if err := cr.Append(clientID, []byte("second")); err != nil {
		t.Fatalf("Append after a failed write: %v", err)
	}
	want := [][]byte{[]byte("first"), []byte("second")}
	if got := collectRecords(t, cr, clientID); !reflect.DeepEqual(got, want) {
		t.Fatalf("got records %q, want %q", got, want)
	}
}

// reading from where the last record ended gives only the ones appended after
func TestForEachFromReadsOnlyTheNewRecords(t *testing.T) {
	cr := New(t.TempDir())
	defer cr.Close()
	_ = cr.Append("c1", []byte("a"))
	_ = cr.Append("c1", []byte("b"))

	var end int64
	err := cr.ForEachFrom("c1", 0, func(record []byte, recordEnd int64) error {
		end = recordEnd
		return nil
	})
	if err != nil {
		t.Fatalf("ForEachFrom: %v", err)
	}
	if end != 10 { // 2 records of 4 bytes of size + 1 byte
		t.Fatalf("end = %d, want 10", end)
	}

	_ = cr.Append("c1", []byte("c"))

	var got []string
	err = cr.ForEachFrom("c1", end, func(record []byte, recordEnd int64) error {
		got = append(got, string(record))
		end = recordEnd
		return nil
	})
	if err != nil {
		t.Fatalf("ForEachFrom: %v", err)
	}
	if !reflect.DeepEqual(got, []string{"c"}) || end != 15 {
		t.Fatalf("got %q ending at %d, want [c] ending at 15", got, end)
	}
}
