package binio

import (
	"encoding/binary"
	"fmt"
	"io"
	"math"
)

// Writer encodes primitive and collection fields into an in-memory byte slice
// using big-endian byte order (encoding/binary).
type Writer struct {
	buf []byte
}

func NewWriter() *Writer {
	return &Writer{buf: make([]byte, 0, 256)}
}

func (w *Writer) Bytes() []byte {
	return w.buf
}

func (w *Writer) WriteUint8(b byte) {
	w.buf = append(w.buf, b)
}

func (w *Writer) WriteBool(v bool) {
	if v {
		w.buf = append(w.buf, 1)
	} else {
		w.buf = append(w.buf, 0)
	}
}

func (w *Writer) WriteUint32(v uint32) {
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], v)
	w.buf = append(w.buf, b[:]...)
}

func (w *Writer) WriteUint64(v uint64) {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], v)
	w.buf = append(w.buf, b[:]...)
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

func (w *Writer) WriteString(s string) {
	w.WriteUint32(uint32(len(s)))
	w.buf = append(w.buf, s...)
}

func (w *Writer) WriteBytes(b []byte) {
	w.WriteUint32(uint32(len(b)))
	w.buf = append(w.buf, b...)
}

func (w *Writer) WriteStringSlice(slice []string) {
	w.WriteUint32(uint32(len(slice)))
	for _, s := range slice {
		w.WriteString(s)
	}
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

// Reader decodes primitive and collection fields from an in-memory byte slice
// using big-endian byte order (encoding/binary) and a sticky error state.
type Reader struct {
	data   []byte
	offset int
	err    error
}

func NewReader(data []byte) *Reader {
	return &Reader{data: data, offset: 0}
}

func (r *Reader) Err() error {
	return r.err
}

// Remaining returns the number of unread bytes in the buffer.
func (r *Reader) Remaining() int {
	return len(r.data) - r.offset
}

func (r *Reader) ExpectByte(expected byte) error {
	b := r.ReadUint8()
	if r.err != nil {
		return r.err
	}
	if b != expected {
		r.err = fmt.Errorf("unexpected byte %02x, expected %02x", b, expected)
		return r.err
	}
	return nil
}

func (r *Reader) ReadUint8() byte {
	if r.err != nil {
		return 0
	}
	if r.offset+1 > len(r.data) {
		r.err = io.ErrUnexpectedEOF
		return 0
	}
	b := r.data[r.offset]
	r.offset++
	return b
}

func (r *Reader) ReadBool() bool {
	return r.ReadUint8() != 0
}

func (r *Reader) ReadUint32() uint32 {
	if r.err != nil {
		return 0
	}
	if r.offset+4 > len(r.data) {
		r.err = io.ErrUnexpectedEOF
		return 0
	}
	v := binary.BigEndian.Uint32(r.data[r.offset : r.offset+4])
	r.offset += 4
	return v
}

func (r *Reader) ReadUint64() uint64 {
	if r.err != nil {
		return 0
	}
	if r.offset+8 > len(r.data) {
		r.err = io.ErrUnexpectedEOF
		return 0
	}
	v := binary.BigEndian.Uint64(r.data[r.offset : r.offset+8])
	r.offset += 8
	return v
}

func (r *Reader) ReadInt64() int64 {
	return int64(r.ReadUint64())
}

func (r *Reader) ReadInt() int {
	return int(r.ReadInt64())
}

func (r *Reader) ReadFloat64() float64 {
	return math.Float64frombits(r.ReadUint64())
}

// ReadCount reads a uint32 collection length and validates that at least that
// many bytes remain in the buffer so corrupt lengths fail fast with ErrUnexpectedEOF.
func (r *Reader) ReadCount() int {
	n := r.ReadUint32()
	if r.err != nil {
		return 0
	}
	if int64(n) > int64(len(r.data)-r.offset) {
		r.err = io.ErrUnexpectedEOF
		return 0
	}
	return int(n)
}

func (r *Reader) ReadString() string {
	n := r.ReadCount()
	if r.err != nil {
		return ""
	}
	s := string(r.data[r.offset : r.offset+n])
	r.offset += n
	return s
}

// ReadBytes returns a subslice of the data, without copying it.
func (r *Reader) ReadBytes() []byte {
	n := r.ReadCount()
	if r.err != nil {
		return nil
	}
	b := r.data[r.offset : r.offset+n]
	r.offset += n
	return b
}

func (r *Reader) ReadStringSlice() []string {
	n := r.ReadCount()
	if r.err != nil {
		return nil
	}
	slice := make([]string, n)
	for i := range n {
		slice[i] = r.ReadString()
	}
	return slice
}

func (r *Reader) ReadMapStringUint32() map[string]uint32 {
	n := r.ReadCount()
	if r.err != nil {
		return nil
	}
	m := make(map[string]uint32, n)
	for range n {
		k := r.ReadString()
		v := r.ReadUint32()
		if r.err != nil {
			return nil
		}
		m[k] = v
	}
	return m
}

func (r *Reader) ReadMapStringBool() map[string]bool {
	n := r.ReadCount()
	if r.err != nil {
		return nil
	}
	m := make(map[string]bool, n)
	for range n {
		k := r.ReadString()
		v := r.ReadBool()
		if r.err != nil {
			return nil
		}
		m[k] = v
	}
	return m
}

func (r *Reader) ReadMapIntUint32() map[int]uint32 {
	n := r.ReadCount()
	if r.err != nil {
		return nil
	}
	m := make(map[int]uint32, n)
	for range n {
		k := r.ReadInt()
		v := r.ReadUint32()
		if r.err != nil {
			return nil
		}
		m[k] = v
	}
	return m
}

func (r *Reader) ReadMapIntBool() map[int]bool {
	n := r.ReadCount()
	if r.err != nil {
		return nil
	}
	m := make(map[int]bool, n)
	for range n {
		k := r.ReadInt()
		v := r.ReadBool()
		if r.err != nil {
			return nil
		}
		m[k] = v
	}
	return m
}
