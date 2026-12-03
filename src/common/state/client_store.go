package state

import (
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
)

const (
	stateFilePrefix = "state_"
	stateFileSuffix = ".bin"
)

// ClientStore manages atomic per-client binary state snapshots in a directory.
type ClientStore[T any] struct {
	dir    string
	encode func(*Writer, T)
	decode func(*Reader) T
}

func NewClientStore[T any](dir string, encode func(*Writer, T), decode func(*Reader) T) *ClientStore[T] {
	return &ClientStore[T]{
		dir:    dir,
		encode: encode,
		decode: decode,
	}
}

func (s *ClientStore[T]) filePath(clientID string) string {
	encoded := hex.EncodeToString([]byte(clientID))
	return filepath.Join(s.dir, stateFilePrefix+encoded+stateFileSuffix)
}

// Save atomically persists the state of clientID to disk.
func (s *ClientStore[T]) Save(clientID string, val T) error {
	return SaveAtomic(s.filePath(clientID), val, s.encode)
}

// Load reads the persisted state of clientID from disk.
// Returns (zero, false, nil) if no state file exists for clientID.
func (s *ClientStore[T]) Load(clientID string) (T, bool, error) {
	return Load(s.filePath(clientID), s.decode)
}

// Drop deletes the persisted state of clientID from disk.
func (s *ClientStore[T]) Drop(clientID string) error {
	path := s.filePath(clientID)
	err := os.Remove(path)
	if err == nil {
		slog.Info("state file deleted", "event", "CLIENT_STATE_DELETED", "client", clientID, "file", filepath.Base(path))
		return nil
	}
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

// LoadAll scans the directory and loads all persisted client states, ignoring any
// temporary (.tmp-*) files left behind by an interrupted crash.
func (s *ClientStore[T]) LoadAll() (map[string]T, error) {
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return make(map[string]T), nil
		}
		return nil, fmt.Errorf("reading state directory: %w", err)
	}

	result := make(map[string]T)
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		// Clean up or skip leftover temporary files from a crash mid-write
		if strings.Contains(name, ".tmp-") {
			_ = os.Remove(filepath.Join(s.dir, name))
			continue
		}
		if !strings.HasPrefix(name, stateFilePrefix) || !strings.HasSuffix(name, stateFileSuffix) {
			continue
		}
		hexPart := strings.TrimSuffix(strings.TrimPrefix(name, stateFilePrefix), stateFileSuffix)
		rawID, err := hex.DecodeString(hexPart)
		if err != nil {
			continue
		}
		clientID := string(rawID)

		val, ok, err := Load(filepath.Join(s.dir, name), s.decode)
		if err != nil {
			return nil, fmt.Errorf("loading snapshot for client %q: %w", clientID, err)
		}
		if ok {
			result[clientID] = val
		}
	}
	return result, nil
}
