package protocol

import (
	"encoding/binary"
	"fmt"
	"io"

	"tp-wikimedia/common/binio"
)

// Type identifies the watchdog wire message kind.
type Type byte

// PingType and PongType identify the UDP node liveness messages (NodePing
// and NodePong) on the watchdog wire.
const (
	PingType Type = iota + 1
	PongType
	ElectionType
	OKType
	CoordinatorType
	HelloType
)

// MsgWatchdogByte is the single-byte prefix of every watchdog datagram.
const MsgWatchdogByte byte = 0x57

// MaxDatagramSize bounds the payload accepted by watchdog UDP reads.
const MaxDatagramSize = 4096

// MaxFrameSize bounds the payload accepted by ReadFrame.
const MaxFrameSize = 64

// MaxNodeID bounds the NodeID byte length carried by a NodePong.
const MaxNodeID = 255

// Control is a bully-protocol message (election, OK, coordinator).
type Control struct {
	Type   Type
	FromID uint32
}

// Hello announces a node over TCP right after connecting.
type Hello struct {
	FromID     uint32
	Generation uint64
}

// NodePing is a UDP liveness probe sent by the leader monitor.
type NodePing struct {
	Seq uint64
}

// NodePong is the UDP liveness reply of a monitored node.
type NodePong struct {
	Seq            uint64
	NodeID         string
	ProcessedCount uint64
	Generation     uint64
	Timestamp      int64
}

func validType(t Type) bool {
	return t >= PingType && t <= HelloType
}

// EncodeControl serializes a Control as magic, type and from_id.
func EncodeControl(c Control) []byte {
	w := binio.NewWriter()
	w.WriteUint8(MsgWatchdogByte)
	w.WriteUint8(byte(c.Type))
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
	return c, checkFullyConsumed(r)
}

// EncodeHello serializes a Hello as magic, type and big-endian fields.
func EncodeHello(h Hello) []byte {
	w := binio.NewWriter()
	w.WriteUint8(MsgWatchdogByte)
	w.WriteUint8(byte(HelloType))
	w.WriteUint32(h.FromID)
	w.WriteUint64(h.Generation)
	return w.Bytes()
}

// DecodeHello parses a datagram produced by EncodeHello.
func DecodeHello(data []byte) (Hello, error) {
	_, r, err := newHeaderReader(data, HelloType)
	if err != nil {
		return Hello{}, err
	}
	h := Hello{FromID: r.ReadUint32(), Generation: r.ReadUint64()}
	return h, checkFullyConsumed(r)
}

// EncodeNodePing serializes a NodePing as magic, PingType and big-endian fields.
func EncodeNodePing(p NodePing) []byte {
	w := binio.NewWriter()
	w.WriteUint8(MsgWatchdogByte)
	w.WriteUint8(byte(PingType))
	w.WriteUint64(p.Seq)
	return w.Bytes()
}

// DecodeNodePing parses a datagram produced by EncodeNodePing.
func DecodeNodePing(data []byte) (NodePing, error) {
	_, r, err := newHeaderReader(data, PingType)
	if err != nil {
		return NodePing{}, err
	}
	p := NodePing{Seq: r.ReadUint64()}
	return p, checkFullyConsumed(r)
}

// EncodeNodePong serializes a NodePong as magic, PongType and big-endian fields.
func EncodeNodePong(p NodePong) []byte {
	w := binio.NewWriter()
	w.WriteUint8(MsgWatchdogByte)
	w.WriteUint8(byte(PongType))
	w.WriteUint64(p.Seq)
	w.WriteString(p.NodeID)
	w.WriteUint64(p.ProcessedCount)
	w.WriteUint64(p.Generation)
	w.WriteInt64(p.Timestamp)
	return w.Bytes()
}

// DecodeNodePong parses a datagram produced by EncodeNodePong, validating
// that the NodeID length is between 1 and MaxNodeID bytes.
func DecodeNodePong(data []byte) (NodePong, error) {
	_, r, err := newHeaderReader(data, PongType)
	if err != nil {
		return NodePong{}, err
	}
	p := NodePong{
		Seq:            r.ReadUint64(),
		NodeID:         r.ReadString(),
		ProcessedCount: r.ReadUint64(),
		Generation:     r.ReadUint64(),
		Timestamp:      r.ReadInt64(),
	}
	if err := checkFullyConsumed(r); err != nil {
		return NodePong{}, err
	}
	if n := len(p.NodeID); n < 1 || n > MaxNodeID {
		return NodePong{}, fmt.Errorf("invalid node id length %d", n)
	}
	return p, nil
}

// checkFullyConsumed returns the reader error, if any, and rejects datagrams
// with bytes left after decoding.
func checkFullyConsumed(r *binio.Reader) error {
	if err := r.Err(); err != nil {
		return err
	}
	if n := r.Remaining(); n != 0 {
		return fmt.Errorf("datagram has %d trailing bytes", n)
	}
	return nil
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
	if err := r.ExpectByte(MsgWatchdogByte); err != nil {
		return 0, nil, fmt.Errorf("bad datagram magic: %w", err)
	}
	gotType := Type(r.ReadUint8())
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
