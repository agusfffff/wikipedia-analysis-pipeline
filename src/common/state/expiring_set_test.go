package state

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestExpiringSetAddIdempotentAndExpires(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "aborted_clients.bin")

	now := time.Now()
	s, err := NewExpiringSet(path, 10*time.Second)
	if err != nil {
		t.Fatalf("NewExpiringSet failed: %v", err)
	}
	s.now = func() time.Time { return now }

	if !s.Add("c1") {
		t.Fatal("expected first Add to return true")
	}
	if s.Add("c1") {
		t.Fatal("expected second Add while active to return false")
	}
	if !s.Has("c1") {
		t.Fatal("expected Has(c1) to be true")
	}

	// Reload from disk while still valid
	s2, err := NewExpiringSet(path, 10*time.Second)
	if err != nil {
		t.Fatalf("reload NewExpiringSet failed: %v", err)
	}
	s2.now = func() time.Time { return now.Add(5 * time.Second) }
	if !s2.Has("c1") {
		t.Fatal("expected Has(c1) to survive reload before expiration")
	}

	// Advance past TTL: Has returns false and backing file is removed
	now = now.Add(11 * time.Second)
	s2.now = func() time.Time { return now }
	if s2.Has("c1") {
		t.Fatal("expected Has(c1) to be false after expiration")
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("expected backing file to be removed when empty, got err=%v", err)
	}
}

func TestExpiringSetRemove(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "finished_clients.bin")

	s, err := NewExpiringSet(path, time.Minute)
	if err != nil {
		t.Fatalf("NewExpiringSet failed: %v", err)
	}
	s.Add("c1")
	s.Remove("c1")
	if s.Has("c1") {
		t.Fatal("expected Has(c1) false after Remove")
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("expected file removed after last entry removed, got err=%v", err)
	}
}

// If the set cannot be saved, AddPersisted reports it and leaves id out, so
// the caller can retry instead of trusting an entry that only lives in memory.
func TestAddPersistedFailsAndLeavesIDOutWhenItCannotSave(t *testing.T) {
	path := filepath.Join(t.TempDir(), "set.bin")
	s, err := NewExpiringSet(path, time.Minute)
	if err != nil {
		t.Fatalf("NewExpiringSet failed: %v", err)
	}
	// a directory where the file goes makes the save fail
	if err := os.Mkdir(path, 0o755); err != nil {
		t.Fatalf("blocking the set file: %v", err)
	}
	if err := s.AddPersisted("client"); err == nil {
		t.Fatal("AddPersisted returned nil without saving")
	}
	if s.Has("client") {
		t.Fatal("client stayed in the set although it was not saved")
	}

	if err := os.Remove(path); err != nil {
		t.Fatalf("unblocking the set file: %v", err)
	}
	if err := s.AddPersisted("client"); err != nil {
		t.Fatalf("AddPersisted failed: %v", err)
	}
	reloaded, err := NewExpiringSet(path, time.Minute)
	if err != nil {
		t.Fatalf("reloading failed: %v", err)
	}
	if !reloaded.Has("client") {
		t.Fatal("client not saved to disk")
	}
}
