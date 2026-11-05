package client_record

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
)

//  keep each clients records in a temporary file

type file struct {
	f *os.File
	w *bufio.Writer
}

type ClientRecord struct {
	dir   string
	files map[string]*file
}

func New(dir string) *ClientRecord {
	return &ClientRecord{dir: dir, files: make(map[string]*file)}
}

// add record at the end of clientID file
func (s *ClientRecord) Append(clientID string, record []byte) error {
	sf, ok := s.files[clientID]
	if !ok {
		f, err := os.CreateTemp(s.dir, "client_record-*")
		if err != nil {
			return fmt.Errorf("creating client record file: %w", err)
		}
		sf = &file{f: f, w: bufio.NewWriter(f)}
		s.files[clientID] = sf
	}
	if err := binary.Write(sf.w, binary.BigEndian, uint32(len(record))); err != nil {
		return err
	}
	_, err := sf.w.Write(record)
	return err
}

// calls fn with every record of clientID
func (s *ClientRecord) ForEach(clientID string, fn func(record []byte) error) error {
	sf, ok := s.files[clientID]
	if !ok {
		return nil
	}
	if err := sf.w.Flush(); err != nil {
		return err
	}
	f, err := os.Open(sf.f.Name())
	if err != nil {
		return err
	}
	defer f.Close()

	r := bufio.NewReader(f)
	for {
		var size uint32
		if err := binary.Read(r, binary.BigEndian, &size); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
		record := make([]byte, size)
		if _, err := io.ReadFull(r, record); err != nil {
			return err
		}
		if err := fn(record); err != nil {
			return err
		}
	}
}

// drop deletes clientIDs file
func (s *ClientRecord) Drop(clientID string) error {
	sf, ok := s.files[clientID]
	if !ok {
		return nil
	}
	delete(s.files, clientID)
	closeErr := sf.f.Close()
	if err := os.Remove(sf.f.Name()); err != nil {
		return err
	}
	return closeErr
}
