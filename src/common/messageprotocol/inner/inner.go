package inner

import (
	"encoding/binary"
	"io"
	"math"
)

// Message type identifiers for inner binary protocol.
const (
	InnerMsgArticlesBatch      byte = 0x01
	InnerMsgBioBatch           byte = 0x02
	InnerMsgImageDownloadBatch byte = 0x03
	InnerMsgAbstractBatch      byte = 0x04
	InnerMsgWordsBatch         byte = 0x05
	InnerMsgSplitWordsBatch    byte = 0x06
	InnerMsgSumQ4Batch         byte = 0x07
	InnerMsgTop20LocalBatch    byte = 0x08
	InnerMsgCountWordsBatch    byte = 0x09
	InnerMsgSumQ5Partial       byte = 0x0A
	InnerMsgAverageBroadcast   byte = 0x0B
	InnerMsgQueryResult        byte = 0x0C
	InnerMsgStageEOF           byte = 0x0D
)

// Binary Serialization struct and helper functions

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

func (w *binaryWriter) Bytes() []byte {
	return w.buf
}

type binaryReader struct {
	data   []byte
	offset int
}

func newBinaryReader(data []byte) *binaryReader {
	return &binaryReader{data: data, offset: 0}
}

func (r *binaryReader) ReadByte() (byte, error) {
	if r.offset+1 > len(r.data) {
		return 0, io.ErrUnexpectedEOF
	}
	b := r.data[r.offset]
	r.offset++
	return b, nil
}

func (r *binaryReader) ReadUint32() (uint32, error) {
	if r.offset+4 > len(r.data) {
		return 0, io.ErrUnexpectedEOF
	}
	v := binary.BigEndian.Uint32(r.data[r.offset : r.offset+4])
	r.offset += 4
	return v, nil
}

func (r *binaryReader) ReadUint64() (uint64, error) {
	if r.offset+8 > len(r.data) {
		return 0, io.ErrUnexpectedEOF
	}
	v := binary.BigEndian.Uint64(r.data[r.offset : r.offset+8])
	r.offset += 8
	return v, nil
}

func (r *binaryReader) ReadInt64() (int64, error) {
	v, err := r.ReadUint64()
	return int64(v), err
}

func (r *binaryReader) ReadFloat64() (float64, error) {
	v, err := r.ReadUint64()
	if err != nil {
		return 0, err
	}
	return math.Float64frombits(v), nil
}

func (r *binaryReader) ReadBool() (bool, error) {
	if r.offset+1 > len(r.data) {
		return false, io.ErrUnexpectedEOF
	}
	v := r.data[r.offset] != 0
	r.offset++
	return v, nil
}

func (r *binaryReader) ReadString() (string, error) {
	size, err := r.ReadUint32()
	if err != nil {
		return "", err
	}
	if r.offset+int(size) > len(r.data) {
		return "", io.ErrUnexpectedEOF
	}
	s := string(r.data[r.offset : r.offset+int(size)])
	r.offset += int(size)
	return s, nil
}
