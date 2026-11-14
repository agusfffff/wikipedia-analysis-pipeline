package inner

import (
	"tp-wikimedia/common/binio"
	"tp-wikimedia/common/middleware"
)

type binaryWriter struct {
	*binio.Writer
}

func newBinaryWriter() *binaryWriter {
	return &binaryWriter{Writer: binio.NewWriter()}
}

func (w *binaryWriter) ToMessage() *middleware.Message {
	return &middleware.Message{Body: string(w.Bytes())}
}

type binaryReader = binio.Reader

func newBinaryReader(data []byte) *binaryReader {
	return binio.NewReader(data)
}
