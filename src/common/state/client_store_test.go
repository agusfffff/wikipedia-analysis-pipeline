package state

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestClientStoreSaveLoadAllAndDrop(t *testing.T) {
	dir := t.TempDir()
	store := NewClientStore[sampleState](dir, encodeSampleState, decodeSampleState)

	c1 := "gateway_1:client_1"
	c2 := "gateway_2:client_2"

	s1 := sampleState{
		Received:      1,
		WordsCount:    map[string]uint32{"hello": 5},
		SentPartition: map[int]uint32{0: 1},
		SeenMsgIDs:    map[string]bool{"m1": true},
	}
	s2 := sampleState{
		Received:      2,
		WordsCount:    map[string]uint32{"world": 8},
		SentPartition: map[int]uint32{1: 2},
		SeenMsgIDs:    map[string]bool{"m2": true},
	}

	if err := store.Save(c1, s1); err != nil {
		t.Fatalf("Save(c1) failed: %v", err)
	}
	if err := store.Save(c2, s2); err != nil {
		t.Fatalf("Save(c2) failed: %v", err)
	}

	// Simulate an interrupted write leaving a half-written .tmp-* file in dir
	orphanTmp := filepath.Join(dir, "state_deadbeef.bin.tmp-99999")
	if err := os.WriteFile(orphanTmp, []byte{0x01, 0x02}, 0o644); err != nil {
		t.Fatalf("writing orphan tmp file: %v", err)
	}

	// Simulate restart: new ClientStore instance loads all clients from dir
	recoveredStore := NewClientStore[sampleState](dir, encodeSampleState, decodeSampleState)
	all, err := recoveredStore.LoadAll()
	if err != nil {
		t.Fatalf("LoadAll failed: %v", err)
	}
	if len(all) != 2 {
		t.Fatalf("LoadAll returned %d clients, want 2", len(all))
	}
	if !reflect.DeepEqual(all[c1], s1) {
		t.Fatalf("recovered c1 = %+v, want %+v", all[c1], s1)
	}
	if !reflect.DeepEqual(all[c2], s2) {
		t.Fatalf("recovered c2 = %+v, want %+v", all[c2], s2)
	}

	// Verify the orphan .tmp-* file was cleaned up by LoadAll
	if _, err := os.Stat(orphanTmp); !os.IsNotExist(err) {
		t.Fatalf("expected orphan tmp file to be removed by LoadAll, stat err = %v", err)
	}

	// Drop c1 and verify only c2 remains
	if err := recoveredStore.Drop(c1); err != nil {
		t.Fatalf("Drop(c1) failed: %v", err)
	}
	_, ok, err := recoveredStore.Load(c1)
	if err != nil || ok {
		t.Fatalf("Load(c1) after Drop returned (ok=%v, err=%v), want (false, nil)", ok, err)
	}

	remaining, err := recoveredStore.LoadAll()
	if err != nil || len(remaining) != 1 || !reflect.DeepEqual(remaining[c2], s2) {
		t.Fatalf("LoadAll after Drop(c1) = %+v (err=%v), want only c2", remaining, err)
	}
}
