package client_record

import (
	"encoding/binary"
	"os"
	"reflect"
	"testing"
)

func collectRecords(t *testing.T, cr *ClientRecord, clientID string) [][]byte {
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

