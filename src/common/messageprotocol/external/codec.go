package external

import (
	"io"

	"tp-wikimedia/common/messageprotocol/external/safeio"
	"tp-wikimedia/common/messageprotocol/external/serializer"
)

// packetWriter provides buffered binary serialization for external TCP packets.
type packetWriter struct {
	buf []byte
}

func newPacketWriter() *packetWriter {
	return &packetWriter{buf: make([]byte, 0, 1024)}
}

func (w *packetWriter) writeMsgType(m MsgType) {
	w.writeUint32(uint32(m))
}

func (w *packetWriter) writeUint32(v uint32) {
	w.buf = append(w.buf, serializer.SerializeUint32(v)...)
}

func (w *packetWriter) writeInt64(v int64) {
	w.buf = append(w.buf, serializer.SerializeInt64(v)...)
}

func (w *packetWriter) writeString(s string) {
	w.buf = append(w.buf, serializer.SerializeString(s)...)
}

func (w *packetWriter) writeBytes(b []byte) {
	w.buf = append(w.buf, serializer.SerializeBytes(b)...)
}

func (w *packetWriter) flushTo(writer io.Writer) error {
	return safeio.WriteAll(writer, w.buf)
}

// packetReader reads fields sequentially from a stream with sticky error handling.
// Once an error occurs, subsequent reads return zero-values and preserve the first error.
// https://www.zenofgo.blog/blog/pattern-sticky-error.html
type packetReader struct {
	reader   io.Reader
	firstErr error
}

func newPacketReader(reader io.Reader) *packetReader {
	return &packetReader{reader: reader}
}

func (r *packetReader) err() error {
	return r.firstErr
}

func (r *packetReader) readUint32() uint32 {
	if r.firstErr != nil {
		return 0
	}
	buf, err := safeio.ReadAll(r.reader, serializer.UINT32_SIZE)
	if err != nil {
		r.firstErr = err
		return 0
	}
	return serializer.DeserializeUint32(buf)
}

func (r *packetReader) readInt64() int64 {
	if r.firstErr != nil {
		return 0
	}
	buf, err := safeio.ReadAll(r.reader, serializer.INT64_SIZE)
	if err != nil {
		r.firstErr = err
		return 0
	}
	return serializer.DeserializeInt64(buf)
}

func (r *packetReader) readString() string {
	if r.firstErr != nil {
		return ""
	}
	size := r.readUint32()
	if r.firstErr != nil || size == 0 {
		return ""
	}
	buf, err := safeio.ReadAll(r.reader, size)
	if err != nil {
		r.firstErr = err
		return ""
	}
	return serializer.DeserializeString(buf)
}

func (r *packetReader) readBytes() []byte {
	if r.firstErr != nil {
		return nil
	}
	size := r.readUint32()
	if r.firstErr != nil {
		return nil
	}
	if size == 0 {
		return []byte{}
	}
	buf, err := safeio.ReadAll(r.reader, size)
	if err != nil {
		r.firstErr = err
		return nil
	}
	return serializer.DeserializeBytes(buf)
}
