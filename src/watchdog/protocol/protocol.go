package protocol

import (
	"encoding/binary"
	"fmt"
	"io"

	"tp-wikimedia/common/binio"
)

// Type identifies the watchdog wire message kind.
type Type byte

const (
	PingType Type = iota + 1
	PongType
	ElectionType
	OKType
	CoordinatorType
)

// Magic is the single-byte prefix of every watchdog datagram.
const Magic byte = 0x57

// MaxFrameSize bounds the payload accepted by ReadFrame.
const MaxFrameSize = 64

// Ping is a heartbeat probe sent over UDP.
type Ping struct {
	Seq      uint64
	SenderID uint32
}

// Pong is the heartbeat reply carrying the sender's generation.
type Pong struct {
	Seq          uint64
	SenderID     uint32
	Generation   uint64
	HeartbeatSeq uint64
}

// Control is a bully-protocol message (election, OK, coordinator).
type Control struct {
	Type   Type
	FromID uint32
}

func validType(t Type) bool {
	return t >= PingType && t <= CoordinatorType
}

// EncodePing serializes a Ping as magic, type and big-endian fields.
func EncodePing(p Ping) []byte {
	w := binio.NewWriter()
	w.WriteByte(Magic)
	w.WriteByte(byte(PingType))
	w.WriteUint64(p.Seq)
	w.WriteUint32(p.SenderID)
	return w.Bytes()
}

// DecodePing parses a datagram produced by EncodePing.
func DecodePing(data []byte) (Ping, error) {
	_, r, err := newHeaderReader(data, PingType)
	if err != nil {
		return Ping{}, err
	}
	p := Ping{Seq: r.ReadUint64(), SenderID: r.ReadUint32()}
	return p, r.Err()
}

// EncodePong serializes a Pong as magic, type and big-endian fields.
func EncodePong(p Pong) []byte {
	w := binio.NewWriter()
	w.WriteByte(Magic)
	w.WriteByte(byte(PongType))
	w.WriteUint64(p.Seq)
	w.WriteUint32(p.SenderID)
	w.WriteUint64(p.Generation)
	w.WriteUint64(p.HeartbeatSeq)
	return w.Bytes()
}

// DecodePong parses a datagram produced by EncodePong.
func DecodePong(data []byte) (Pong, error) {
	_, r, err := newHeaderReader(data, PongType)
	if err != nil {
		return Pong{}, err
	}
	p := Pong{
		Seq:          r.ReadUint64(),
		SenderID:     r.ReadUint32(),
		Generation:   r.ReadUint64(),
		HeartbeatSeq: r.ReadUint64(),
	}
	return p, r.Err()
}

// EncodeControl serializes a Control as magic, type and from_id.
func EncodeControl(c Control) []byte {
	w := binio.NewWriter()
	w.WriteByte(Magic)
	w.WriteByte(byte(c.Type))
	w.WriteUint32(c.FromID)
	return w.Bytes()
}

// DecodeControl parses a datagram produced by EncodeControl.
func DecodeControl(data []byte) (Control, error) {
	t, r, err := newHeaderReader(data, 0)
	if err != nil {
		return Control{}, err
	}
	if !validControlType(t) {
		return Control{}, fmt.Errorf("unexpected control type %d", t)
	}
	c := Control{Type: t, FromID: r.ReadUint32()}
	return c, r.Err()
}

func validControlType(t Type) bool {
	return t >= ElectionType && t <= CoordinatorType
}

// TypeOf returns the message type of a watchdog datagram.
func TypeOf(data []byte) (Type, error) {
	t, _, err := newHeaderReader(data, 0)
	if err != nil {
		return 0, err
	}
	if !validType(t) {
		return 0, fmt.Errorf("invalid message type %d", t)
	}
	return t, nil
}

// newHeaderReader validates the magic byte and, when wantType is non-zero,
// the expected message type, leaving the reader positioned on the payload.
// It returns the datagram's type byte.
func newHeaderReader(data []byte, wantType Type) (Type, *binio.Reader, error) {
	r := binio.NewReader(data)
	if err := r.ExpectByte(Magic); err != nil {
		return 0, nil, fmt.Errorf("bad datagram magic: %w", err)
	}
	gotType := Type(r.ReadByte())
	if err := r.Err(); err != nil {
		return 0, nil, err
	}
	if wantType != 0 && gotType != wantType {
		return 0, nil, fmt.Errorf("unexpected type %d, expected %d", gotType, wantType)
	}
	return gotType, r, nil
}

// WriteFrame writes a uint32 big-endian length prefix followed by the payload.
func WriteFrame(w io.Writer, payload []byte) error {
	frame := make([]byte, 4+len(payload))
	binary.BigEndian.PutUint32(frame[:4], uint32(len(payload)))
	copy(frame[4:], payload)
	return writeFull(w, frame)
}

// writeFull writes buf entirely, failing on a short write.
func writeFull(w io.Writer, buf []byte) error {
	for len(buf) > 0 {
		n, err := w.Write(buf)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		buf = buf[n:]
	}
	return nil
}

// ReadFrame reads a length-prefixed frame, rejecting payloads over MaxFrameSize.
func ReadFrame(r io.Reader) ([]byte, error) {
	var prefix [4]byte
	if _, err := io.ReadFull(r, prefix[:]); err != nil {
		return nil, err
	}
	length := binary.BigEndian.Uint32(prefix[:])
	if length > MaxFrameSize {
		return nil, fmt.Errorf("frame length %d exceeds max %d", length, MaxFrameSize)
	}
	payload := make([]byte, length)
	if _, err := io.ReadFull(r, payload); err != nil {
		return nil, err
	}
	return payload, nil
}
