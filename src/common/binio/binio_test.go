package binio

import "testing"

func TestRemaining(t *testing.T) {
	if got := NewReader(nil).Remaining(); got != 0 {
		t.Fatalf("empty reader Remaining = %d, want 0", got)
	}

	r := NewReader([]byte{1, 2, 3, 4})
	if got := r.Remaining(); got != 4 {
		t.Fatalf("fresh reader Remaining = %d, want 4", got)
	}

	r.ReadUint8()
	r.ReadUint8()
	if got := r.Remaining(); got != 2 {
		t.Fatalf("partially consumed Remaining = %d, want 2", got)
	}

	r.ReadUint8()
	r.ReadUint8()
	if got := r.Remaining(); got != 0 {
		t.Fatalf("fully consumed Remaining = %d, want 0", got)
	}
}
