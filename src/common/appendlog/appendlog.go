package appendlog

import (
	"bufio"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
)

// log keeps clients binary records in a file on disk
// so records survive process restarts and writes failures
// from abrupt crashes are repaired before new records

const filePrefix = "client_record_"
const fileSuffix = ".bin"

type file struct {
	f *os.File
	w *bufio.Writer
}

type Log struct {
	mu    sync.Mutex
	dir   string
	files map[string]*file
}

func New(dir string) *Log {
	return &Log{
		dir:   dir,
		files: make(map[string]*file),
	}
}

func (s *Log) filePath(clientID string) string {
	encoded := hex.EncodeToString([]byte(clientID))
	return filepath.Join(s.dir, filePrefix+encoded+fileSuffix)
}

// returns the clients that have a record file on disk
// missing directory means no clients
func (s *Log) Clients() ([]string, error) {
	entries, err := os.ReadDir(s.dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var clients []string
	for _, entry := range entries {
		rest, hasPrefix := strings.CutPrefix(entry.Name(), filePrefix)
		encoded, hasSuffix := strings.CutSuffix(rest, fileSuffix)
		if entry.IsDir() || !hasPrefix || !hasSuffix {
			continue
		}
		decoded, err := hex.DecodeString(encoded)
		if err != nil {
			continue
		}
		clients = append(clients, string(decoded))
	}
	return clients, nil
}

// repairFile scans the record headers in f and truncates any incomplete trailing
// record left behind by an abrupt crash.
func repairFile(f *os.File) error {
	info, err := f.Stat()
	if err != nil {
		return err
	}
	fileSize := info.Size()
	if fileSize == 0 {
		return nil
	}

	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return err
	}

	var validOffset int64
	var sizeBuf [4]byte
	for validOffset < fileSize {
		if validOffset+4 > fileSize {
			// Trailing incomplete 4-byte length header
			break
		}
		if _, err := io.ReadFull(f, sizeBuf[:]); err != nil {
			break
		}
		size := int64(binary.BigEndian.Uint32(sizeBuf[:]))
		if validOffset+4+size > fileSize {
			// Trailing incomplete record payload
			break
		}
		validOffset += 4 + size
		if _, err := f.Seek(validOffset, io.SeekStart); err != nil {
			return err
		}
	}

	if validOffset < fileSize {
		if err := f.Truncate(validOffset); err != nil {
			return err
		}
	}
	_, err = f.Seek(validOffset, io.SeekStart)
	return err
}

func (s *Log) openForAppendLocked(clientID string) (*file, error) {
	if sf, ok := s.files[clientID]; ok {
		return sf, nil
	}
	if err := os.MkdirAll(s.dir, 0o755); err != nil {
		return nil, fmt.Errorf("creating client record directory: %w", err)
	}
	path := s.filePath(clientID)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, fmt.Errorf("opening client record file: %w", err)
	}
	if err := repairFile(f); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("repairing client record file: %w", err)
	}
	sf := &file{f: f, w: bufio.NewWriter(f)}
	s.files[clientID] = sf
	return sf, nil
}

// Append adds a record at the end of clientID's file and flushes it to the OS.
// if it fails the file is closed and deleted
func (s *Log) Append(clientID string, record []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	sf, err := s.openForAppendLocked(clientID)
	if err != nil {
		return err
	}
	if err := writeRecord(sf.w, record); err != nil {
		_ = sf.f.Close()
		delete(s.files, clientID)
		return err
	}
	return nil
}

func writeRecord(w *bufio.Writer, record []byte) error {
	if err := binary.Write(w, binary.BigEndian, uint32(len(record))); err != nil {
		return err
	}
	if _, err := w.Write(record); err != nil {
		return err
	}
	return w.Flush()
}

// calls fn with every complete record of clientID, reopening the file from disk
// If the last record was truncated due to an abrupt crash, it is ignored
func (s *Log) ForEach(clientID string, fn func(record []byte) error) error {
	return s.ForEachFrom(clientID, 0, func(record []byte, _ int64) error {
		return fn(record)
	})
}

// like ForEach but starting at a byte, which must be the end of a
// record (or 0). It return the end, offset after the record
func (s *Log) ForEachFrom(clientID string, from int64, fn func(record []byte, end int64) error) error {
	s.mu.Lock()
	if sf, ok := s.files[clientID]; ok {
		if err := sf.w.Flush(); err != nil {
			s.mu.Unlock()
			return err
		}
	}
	path := s.filePath(clientID)
	s.mu.Unlock()

	f, err := os.Open(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	defer f.Close()

	if _, err := f.Seek(from, io.SeekStart); err != nil {
		return err
	}
	r := bufio.NewReader(f)
	pos := from
	for {
		var size uint32
		if err := binary.Read(r, binary.BigEndian, &size); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return nil
			}
			return err
		}
		record := make([]byte, size)
		if _, err := io.ReadFull(r, record); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return nil
			}
			return err
		}
		pos += 4 + int64(size)
		if err := fn(record, pos); err != nil {
			return err
		}
	}
}

// Drop closes and deletes clientID's record file from disk.
func (s *Log) Drop(clientID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	var closeErr error
	if sf, ok := s.files[clientID]; ok {
		delete(s.files, clientID)
		closeErr = sf.f.Close()
	}

	path := s.filePath(clientID)
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return closeErr
}

// closes every open file
func (s *Log) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	var errs []error
	for _, sf := range s.files {
		errs = append(errs, sf.f.Close())
	}
	s.files = make(map[string]*file)
	return errors.Join(errs...)
}
