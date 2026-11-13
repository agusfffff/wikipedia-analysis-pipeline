package state

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

const (
	stateFilePrefix = "state_"
	stateFileSuffix = ".json"
)

// ResolveDir returns a deterministic directory under STATE_DIR when that environment
// variable is set (production / container restarts), or an isolated temporary directory
// when STATE_DIR is unset (unit tests).
func ResolveDir(node string, replicaID int) string {
	if base := strings.TrimSpace(os.Getenv("STATE_DIR")); base != "" {
		return filepath.Join(base, fmt.Sprintf("%s_%d", node, replicaID))
	}
	dir, err := os.MkdirTemp("", fmt.Sprintf("tp-state-%s-%d-*", node, replicaID))
	if err != nil {
		return filepath.Join(os.TempDir(), fmt.Sprintf("tp-state-%s-%d", node, replicaID))
	}
	return dir
}

// WriteAtomic writes data to path atomically by writing to a temporary file in the
// same directory, syncing it to disk, and renaming it over path.
func WriteAtomic(path string, data []byte) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("creating state directory: %w", err)
	}

	tmp, err := os.CreateTemp(dir, filepath.Base(path)+".tmp-*")
	if err != nil {
		return fmt.Errorf("creating temp snapshot file: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
	}

	if _, err := tmp.Write(data); err != nil {
		cleanup()
		return fmt.Errorf("writing temp snapshot file: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		cleanup()
		return fmt.Errorf("syncing temp snapshot file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("closing temp snapshot file: %w", err)
	}

	if err := os.Rename(tmpPath, path); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("renaming snapshot file into place: %w", err)
	}
	return nil
}

// SaveAtomic marshals v as JSON and writes it atomically to path.
func SaveAtomic(path string, v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return fmt.Errorf("marshaling snapshot: %w", err)
	}
	return WriteAtomic(path, data)
}

// Load reads and unmarshals a JSON snapshot from path into v.
// It returns (false, nil) if the snapshot file does not exist.
func Load(path string, v any) (bool, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, fmt.Errorf("reading snapshot file: %w", err)
	}
	if err := json.Unmarshal(data, v); err != nil {
		return false, fmt.Errorf("unmarshaling snapshot file: %w", err)
	}
	return true, nil
}

// Remove deletes a snapshot file if it exists.
func Remove(path string) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

// ClientStore manages atomic per-client state snapshots in a directory.
type ClientStore[T any] struct {
	dir string
}

func NewClientStore[T any](dir string) *ClientStore[T] {
	return &ClientStore[T]{dir: dir}
}

func (s *ClientStore[T]) filePath(clientID string) string {
	encoded := hex.EncodeToString([]byte(clientID))
	return filepath.Join(s.dir, stateFilePrefix+encoded+stateFileSuffix)
}

// Save atomically persists the state of clientID to disk.
func (s *ClientStore[T]) Save(clientID string, val T) error {
	return SaveAtomic(s.filePath(clientID), val)
}

// Load reads the persisted state of clientID from disk.
// Returns (zero, false, nil) if no state file exists for clientID.
func (s *ClientStore[T]) Load(clientID string) (T, bool, error) {
	var val T
	ok, err := Load(s.filePath(clientID), &val)
	return val, ok, err
}

// Drop deletes the persisted state of clientID from disk.
func (s *ClientStore[T]) Drop(clientID string) error {
	return Remove(s.filePath(clientID))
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

		var val T
		ok, err := Load(filepath.Join(s.dir, name), &val)
		if err != nil {
			return nil, fmt.Errorf("loading snapshot for client %q: %w", clientID, err)
		}
		if ok {
			result[clientID] = val
		}
	}
	return result, nil
}

