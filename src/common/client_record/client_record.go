package client_record

import (
	"bufio"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
)

// ClientRecord keeps each client's binary records in a deterministic file on disk
// so records survive process restarts and trailing partial writes from abrupt crashes
// are safely repaired before new records are appended or read.

type file struct {
	f *os.File
	w *bufio.Writer
}

type ClientRecord struct {
	mu    sync.Mutex
	dir   string
	files map[string]*file
}

func New(dir string) *ClientRecord {
	return &ClientRecord{
		dir:   dir,
		files: make(map[string]*file),
	}
}

func (s *ClientRecord) filePath(clientID string) string {
	encoded := hex.EncodeToString([]byte(clientID))
	return filepath.Join(s.dir, "client_record_"+encoded+".bin")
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

func (s *ClientRecord) openForAppendLocked(clientID string) (*file, error) {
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
func (s *ClientRecord) Append(clientID string, record []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	sf, err := s.openForAppendLocked(clientID)
	if err != nil {
		return err
	}
	if err := binary.Write(sf.w, binary.BigEndian, uint32(len(record))); err != nil {
		return err
	}
	if _, err := sf.w.Write(record); err != nil {
		return err
	}
	return sf.w.Flush()
}

// ForEach calls fn with every complete record of clientID, reopening the deterministic
// file from disk if needed (e.g., after a process restart). If the last record was
// truncated due to an abrupt crash, it is ignored.
func (s *ClientRecord) ForEach(clientID string, fn func(record []byte) error) error {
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

	r := bufio.NewReader(f)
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
		if err := fn(record); err != nil {
			return err
		}
	}
}

// Drop closes and deletes clientID's record file from disk.
func (s *ClientRecord) Drop(clientID string) error {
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
