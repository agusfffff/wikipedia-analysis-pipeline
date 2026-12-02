package state

import (
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"

	"tp-wikimedia/common/binio"
)

const (
	stateFilePrefix = "state_"
	stateFileSuffix = ".bin"
)

// Writer and Reader are re-exported from binio so callers of state do not need
// a second import for snapshot codec functions.
type Writer = binio.Writer
type Reader = binio.Reader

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

// Built-in codecs for map-only stores.
func EncodeMapStringUint32(w *Writer, m map[string]uint32) {
	w.WriteMapStringUint32(m)
}

func DecodeMapStringUint32(r *Reader) map[string]uint32 {
	return r.ReadMapStringUint32()
}

func EncodeMapStringBool(w *Writer, m map[string]bool) {
	w.WriteMapStringBool(m)
}

func DecodeMapStringBool(r *Reader) map[string]bool {
	return r.ReadMapStringBool()
}

func EncodeMapIntUint32(w *Writer, m map[int]uint32) {
	w.WriteMapIntUint32(m)
}

func DecodeMapIntUint32(r *Reader) map[int]uint32 {
	return r.ReadMapIntUint32()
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

// SaveAtomic encodes v into binary using encode and writes it atomically to path.
func SaveAtomic[T any](path string, v T, encode func(*Writer, T)) error {
	w := binio.NewWriter()
	encode(w, v)
	return WriteAtomic(path, w.Bytes())
}

// Load reads and decodes a binary snapshot from path using decode.
// It returns (zero, false, nil) if the snapshot file does not exist.
func Load[T any](path string, decode func(*Reader) T) (T, bool, error) {
	var zero T
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return zero, false, nil
		}
		return zero, false, fmt.Errorf("reading snapshot file: %w", err)
	}
	r := binio.NewReader(data)
	val := decode(r)
	if err := r.Err(); err != nil {
		return zero, false, fmt.Errorf("decoding snapshot file: %w", err)
	}
	return val, true, nil
}

// Remove deletes a snapshot file if it exists.
func Remove(path string) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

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
