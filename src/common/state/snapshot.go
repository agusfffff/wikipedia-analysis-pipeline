package state

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
)

const (
	stateFilePrefix = "state_"
	stateFileSuffix = ".bin"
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

// Writer encodes primitive and collection fields into a binary buffer using
// big-endian byte order (encoding/binary).
type Writer struct {
	buf bytes.Buffer
}

func NewWriter() *Writer {
	return &Writer{}
}

func (w *Writer) Bytes() []byte {
	return w.buf.Bytes()
}

func (w *Writer) WriteBool(v bool) {
	if v {
		w.buf.WriteByte(1)
	} else {
		w.buf.WriteByte(0)
	}
}

func (w *Writer) WriteUint32(v uint32) {
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], v)
	w.buf.Write(b[:])
}

func (w *Writer) WriteUint64(v uint64) {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], v)
	w.buf.Write(b[:])
}

func (w *Writer) WriteInt64(v int64) {
	w.WriteUint64(uint64(v))
}

func (w *Writer) WriteInt(v int) {
	w.WriteInt64(int64(v))
}

func (w *Writer) WriteFloat64(v float64) {
	w.WriteUint64(math.Float64bits(v))
}

func (w *Writer) WriteString(v string) {
	w.WriteUint32(uint32(len(v)))
	w.buf.WriteString(v)
}

func (w *Writer) WriteMapStringUint32(m map[string]uint32) {
	w.WriteUint32(uint32(len(m)))
	for k, v := range m {
		w.WriteString(k)
		w.WriteUint32(v)
	}
}

func (w *Writer) WriteMapStringBool(m map[string]bool) {
	w.WriteUint32(uint32(len(m)))
	for k, v := range m {
		w.WriteString(k)
		w.WriteBool(v)
	}
}

func (w *Writer) WriteMapIntUint32(m map[int]uint32) {
	w.WriteUint32(uint32(len(m)))
	for k, v := range m {
		w.WriteInt(k)
		w.WriteUint32(v)
	}
}

func (w *Writer) WriteMapIntBool(m map[int]bool) {
	w.WriteUint32(uint32(len(m)))
	for k, v := range m {
		w.WriteInt(k)
		w.WriteBool(v)
	}
}

// Reader decodes primitive and collection fields from a binary buffer using
// big-endian byte order (encoding/binary).
type Reader struct {
	r *bytes.Reader
}

func NewReader(data []byte) *Reader {
	return &Reader{r: bytes.NewReader(data)}
}

func (r *Reader) ReadBool() (bool, error) {
	b, err := r.r.ReadByte()
	if err != nil {
		return false, err
	}
	return b != 0, nil
}

func (r *Reader) ReadUint32() (uint32, error) {
	var b [4]byte
	if _, err := io.ReadFull(r.r, b[:]); err != nil {
		return 0, err
	}
	return binary.BigEndian.Uint32(b[:]), nil
}

func (r *Reader) ReadUint64() (uint64, error) {
	var b [8]byte
	if _, err := io.ReadFull(r.r, b[:]); err != nil {
		return 0, err
	}
	return binary.BigEndian.Uint64(b[:]), nil
}

func (r *Reader) ReadInt64() (int64, error) {
	u, err := r.ReadUint64()
	return int64(u), err
}

func (r *Reader) ReadInt() (int, error) {
	i, err := r.ReadInt64()
	return int(i), err
}

func (r *Reader) ReadFloat64() (float64, error) {
	u, err := r.ReadUint64()
	if err != nil {
		return 0, err
	}
	return math.Float64frombits(u), nil
}

func (r *Reader) ReadString() (string, error) {
	n, err := r.ReadUint32()
	if err != nil {
		return "", err
	}
	if int64(n) > int64(r.r.Len()) {
		return "", io.ErrUnexpectedEOF
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(r.r, buf); err != nil {
		return "", err
	}
	return string(buf), nil
}

func (r *Reader) ReadMapStringUint32() (map[string]uint32, error) {
	n, err := r.ReadUint32()
	if err != nil {
		return nil, err
	}
	m := make(map[string]uint32, n)
	for range n {
		k, err := r.ReadString()
		if err != nil {
			return nil, err
		}
		v, err := r.ReadUint32()
		if err != nil {
			return nil, err
		}
		m[k] = v
	}
	return m, nil
}

func (r *Reader) ReadMapStringBool() (map[string]bool, error) {
	n, err := r.ReadUint32()
	if err != nil {
		return nil, err
	}
	m := make(map[string]bool, n)
	for range n {
		k, err := r.ReadString()
		if err != nil {
			return nil, err
		}
		v, err := r.ReadBool()
		if err != nil {
			return nil, err
		}
		m[k] = v
	}
	return m, nil
}

func (r *Reader) ReadMapIntUint32() (map[int]uint32, error) {
	n, err := r.ReadUint32()
	if err != nil {
		return nil, err
	}
	m := make(map[int]uint32, n)
	for range n {
		k, err := r.ReadInt()
		if err != nil {
			return nil, err
		}
		v, err := r.ReadUint32()
		if err != nil {
			return nil, err
		}
		m[k] = v
	}
	return m, nil
}

func (r *Reader) ReadMapIntBool() (map[int]bool, error) {
	n, err := r.ReadUint32()
	if err != nil {
		return nil, err
	}
	m := make(map[int]bool, n)
	for range n {
		k, err := r.ReadInt()
		if err != nil {
			return nil, err
		}
		v, err := r.ReadBool()
		if err != nil {
			return nil, err
		}
		m[k] = v
	}
	return m, nil
}

// Built-in codecs for map-only stores.
func EncodeMapStringUint32(w *Writer, m map[string]uint32) {
	w.WriteMapStringUint32(m)
}

func DecodeMapStringUint32(r *Reader) (map[string]uint32, error) {
	return r.ReadMapStringUint32()
}

func EncodeMapStringBool(w *Writer, m map[string]bool) {
	w.WriteMapStringBool(m)
}

func DecodeMapStringBool(r *Reader) (map[string]bool, error) {
	return r.ReadMapStringBool()
}

func EncodeMapIntUint32(w *Writer, m map[int]uint32) {
	w.WriteMapIntUint32(m)
}

func DecodeMapIntUint32(r *Reader) (map[int]uint32, error) {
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
	w := NewWriter()
	encode(w, v)
	return WriteAtomic(path, w.Bytes())
}

// Load reads and decodes a binary snapshot from path using decode.
// It returns (zero, false, nil) if the snapshot file does not exist.
func Load[T any](path string, decode func(*Reader) (T, error)) (T, bool, error) {
	var zero T
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return zero, false, nil
		}
		return zero, false, fmt.Errorf("reading snapshot file: %w", err)
	}
	val, err := decode(NewReader(data))
	if err != nil {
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
	decode func(*Reader) (T, error)
}

func NewClientStore[T any](dir string, encode func(*Writer, T), decode func(*Reader) (T, error)) *ClientStore[T] {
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
