package safeio

import "io"

// reads exactly size bytes from reader or returns an error.
func ReadAll(reader io.Reader, size uint32) ([]byte, error) {
	buf := make([]byte, size)
	nread, err := io.ReadFull(reader, buf)
	if err != nil || uint32(nread) < size {
		if err != nil {
			return nil, err
		}
		return nil, io.ErrUnexpectedEOF
	}
	return buf, nil
}

// ensures that the entire byte slice is written to the writer.
func WriteAll(writer io.Writer, msg []byte) error {
	for len(msg) > 0 {
		nwritten, err := writer.Write(msg)
		if err != nil {
			return err
		}
		msg = msg[nwritten:]
	}
	return nil
}
