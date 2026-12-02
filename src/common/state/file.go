package state

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"tp-wikimedia/common/binio"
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

// writeAtomic writes data to path atomically by writing to a temporary file in the
// same directory, syncing it to disk, and renaming it over path.
func writeAtomic(path string, data []byte) error {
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
	return writeAtomic(path, w.Bytes())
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

// removeFile deletes a snapshot file if it exists.
func removeFile(path string) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}
