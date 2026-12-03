package state

import (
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

func decodeSampleState(r *Reader) sampleState {
	return sampleState{
		Received:      r.ReadUint32(),
		WordsCount:    r.ReadMapStringUint32(),
		SentPartition: r.ReadMapIntUint32(),
		SeenMsgIDs:    r.ReadMapStringBool(),
	}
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

	if err := removeFile(path); err != nil {
		t.Fatalf("Remove failed: %v", err)
	}
	_, ok, err = Load(path, decodeSampleState)
	if err != nil || ok {
		t.Fatalf("Load after Remove returned (ok=%v, err=%v), want (false, nil)", ok, err)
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
