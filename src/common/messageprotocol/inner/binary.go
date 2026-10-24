package inner

import (
	"encoding/binary"
	"fmt"
	"io"
	"math"

	"tp-wikimedia/common/middleware"
)

type binaryWriter struct {
	buf []byte
}

func newBinaryWriter() *binaryWriter {
	return &binaryWriter{buf: make([]byte, 0, 1024)}
}

func (w *binaryWriter) WriteByte(b byte) {
	w.buf = append(w.buf, b)
}

func (w *binaryWriter) WriteUint32(v uint32) {
	b := make([]byte, 4)
	binary.BigEndian.PutUint32(b, v)
	w.buf = append(w.buf, b...)
}

func (w *binaryWriter) WriteUint64(v uint64) {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, v)
	w.buf = append(w.buf, b...)
}

func (w *binaryWriter) WriteInt64(v int64) {
	w.WriteUint64(uint64(v))
}

func (w *binaryWriter) WriteFloat64(v float64) {
	w.WriteUint64(math.Float64bits(v))
}

func (w *binaryWriter) WriteBool(v bool) {
	if v {
		w.buf = append(w.buf, 1)
	} else {
		w.buf = append(w.buf, 0)
	}
}

func (w *binaryWriter) WriteString(s string) {
	w.WriteUint32(uint32(len(s)))
	w.buf = append(w.buf, s...)
}

func (w *binaryWriter) WriteStringSlice(slice []string) {
	w.WriteUint32(uint32(len(slice)))
	for _, s := range slice {
		w.WriteString(s)
	}
}

func (w *binaryWriter) Bytes() []byte {
	return w.buf
}

func (w *binaryWriter) ToMessage() *middleware.Message {
	return &middleware.Message{Body: string(w.buf)}
}

type binaryReader struct {
	data   []byte
	offset int
	err    error
}

func newBinaryReader(data []byte) *binaryReader {
	return &binaryReader{data: data, offset: 0}
}

func (r *binaryReader) Err() error {
	return r.err
}

func (r *binaryReader) ExpectByte(expected byte) error {
	b := r.ReadByte()
	if r.err != nil {
		return r.err
	}
	if b != expected {
		r.err = fmt.Errorf("unexpected message type %02x, expected %02x", b, expected)
		return r.err
	}
	return nil
}

func (r *binaryReader) ReadByte() byte {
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

func (r *binaryReader) ReadUint32() uint32 {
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

func (r *binaryReader) ReadUint64() uint64 {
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

func (r *binaryReader) ReadInt64() int64 {
	return int64(r.ReadUint64())
}

func (r *binaryReader) ReadFloat64() float64 {
	return math.Float64frombits(r.ReadUint64())
}

func (r *binaryReader) ReadBool() bool {
	if r.err != nil {
		return false
	}
	if r.offset+1 > len(r.data) {
		r.err = io.ErrUnexpectedEOF
		return false
	}
	v := r.data[r.offset] != 0
	r.offset++
	return v
}

func (r *binaryReader) ReadString() string {
	if r.err != nil {
		return ""
	}
	size := r.ReadUint32()
	if r.err != nil {
		return ""
	}
	if r.offset+int(size) > len(r.data) {
		r.err = io.ErrUnexpectedEOF
		return ""
	}
	s := string(r.data[r.offset : r.offset+int(size)])
	r.offset += int(size)
	return s
}

func (r *binaryReader) ReadStringSlice() []string {
	if r.err != nil {
		return nil
	}
	count := r.ReadUint32()
	if r.err != nil {
		return nil
	}
	slice := make([]string, count)
	for i := 0; i < int(count); i++ {
		slice[i] = r.ReadString()
	}
	return slice
}
