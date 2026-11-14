package state

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

type sampleState struct {
	Received      uint32
	WordsCount    map[string]uint32
	SentPartition map[int]uint32
	SeenMsgIDs    map[string]bool
}

func encodeSampleState(w *Writer, s sampleState) {
	w.WriteUint32(s.Received)
	w.WriteMapStringUint32(s.WordsCount)
	w.WriteMapIntUint32(s.SentPartition)
	w.WriteMapStringBool(s.SeenMsgIDs)
}

func decodeSampleState(r *Reader) (sampleState, error) {
	received, err := r.ReadUint32()
	if err != nil {
		return sampleState{}, err
	}
	wordsCount, err := r.ReadMapStringUint32()
	if err != nil {
		return sampleState{}, err
	}
	sentPartition, err := r.ReadMapIntUint32()
	if err != nil {
		return sampleState{}, err
	}
	seenMsgIDs, err := r.ReadMapStringBool()
	if err != nil {
		return sampleState{}, err
	}
	return sampleState{
		Received:      received,
		WordsCount:    wordsCount,
		SentPartition: sentPartition,
		SeenMsgIDs:    seenMsgIDs,
	}, nil
}

func TestSaveAtomicAndLoad(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "node_state.bin")

	_, ok, err := Load(path, decodeSampleState)
	if err != nil || ok {
		t.Fatalf("Load on missing file returned (ok=%v, err=%v), want (false, nil)", ok, err)
	}

	first := sampleState{
		Received:      3,
		WordsCount:    map[string]uint32{"wiki": 10},
		SentPartition: map[int]uint32{0: 1, 1: 2},
		SeenMsgIDs:    map[string]bool{"1:1": true, "1:2": true},
	}
	if err := SaveAtomic(path, first, encodeSampleState); err != nil {
		t.Fatalf("SaveAtomic(first) failed: %v", err)
	}

	// Overwrite atomically with updated state
	second := sampleState{
		Received:      4,
		WordsCount:    map[string]uint32{"wiki": 15, "paris": 2},
		SentPartition: map[int]uint32{0: 2, 1: 2},
		SeenMsgIDs:    map[string]bool{"1:1": true, "1:2": true, "1:3": true},
	}
	if err := SaveAtomic(path, second, encodeSampleState); err != nil {
		t.Fatalf("SaveAtomic(second) failed: %v", err)
	}

	got, ok, err := Load(path, decodeSampleState)
	if err != nil || !ok {
		t.Fatalf("Load returned (ok=%v, err=%v), want (true, nil)", ok, err)
	}
	if !reflect.DeepEqual(got, second) {
		t.Fatalf("loaded state = %+v, want %+v", got, second)
	}

	if err := Remove(path); err != nil {
		t.Fatalf("Remove failed: %v", err)
	}
	_, ok, err = Load(path, decodeSampleState)
	if err != nil || ok {
		t.Fatalf("Load after Remove returned (ok=%v, err=%v), want (false, nil)", ok, err)
	}
}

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

func TestResolveDirUsesEnvWhenSet(t *testing.T) {
	base := t.TempDir()
	t.Setenv("STATE_DIR", base)

	got := ResolveDir("results_q1", 3)
	want := filepath.Join(base, "results_q1_3")
	if got != want {
		t.Fatalf("ResolveDir = %q, want %q", got, want)
	}
}
