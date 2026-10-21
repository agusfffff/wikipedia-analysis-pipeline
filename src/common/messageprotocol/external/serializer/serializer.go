package serializer

import (
	"encoding/binary"
	"math"
)

const (
	UINT32_SIZE  uint32 = 4
	INT64_SIZE   uint32 = 8
	BOOL_SIZE    uint32 = 1
	FLOAT64_SIZE uint32 = 8
)

func appendLength(data []byte) []byte {
	length := make([]byte, UINT32_SIZE)
	binary.BigEndian.PutUint32(length, uint32(len(data)))
	return append(length, data...)
}

// encodes a string preceded by its 4-byte length in Big-Endian.
func SerializeString(value string) []byte {
	return appendLength([]byte(value))
}

// decodes a string from bytes.
func DeserializeString(bytes []byte) string {
	return string(bytes)
}

// encodes a byte slice preceded by its 4-byte length in Big-Endian.
func SerializeBytes(value []byte) []byte {
	return appendLength(value)
}

// returns a copy of the byte slice.
func DeserializeBytes(bytes []byte) []byte {
	cp := make([]byte, len(bytes))
	copy(cp, bytes)
	return cp
}

// encodes a uint32 into 4 bytes Big-Endian.
func SerializeUint32(value uint32) []byte {
	data := make([]byte, UINT32_SIZE)
	binary.BigEndian.PutUint32(data, value)
	return data
}

// decodes a uint32 from 4 bytes Big-Endian.
func DeserializeUint32(bytes []byte) uint32 {
	return binary.BigEndian.Uint32(bytes)
}

// encodes a float64 into 8 bytes Big-Endian.
func SerializeFloat64(value float64) []byte {
	data := make([]byte, FLOAT64_SIZE)
	binary.BigEndian.PutUint64(data, math.Float64bits(value))
	return data
}

// decodes a float64 from 8 bytes Big-Endian.
func DeserializeFloat64(bytes []byte) float64 {
	bits := binary.BigEndian.Uint64(bytes)
	return math.Float64frombits(bits)
}

// encodes an int64 into 8 bytes Big-Endian.
func SerializeInt64(value int64) []byte {
	data := make([]byte, INT64_SIZE)
	binary.BigEndian.PutUint64(data, uint64(value))
	return data
}

// decodes an int64 from 8 bytes Big-Endian.
func DeserializeInt64(bytes []byte) int64 {
	return int64(binary.BigEndian.Uint64(bytes))
}

