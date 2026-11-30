package protocol

import (
	"bytes"
	"reflect"
	"strings"
	"testing"
)

func TestControlRoundTrip(t *testing.T) {
	tests := []struct {
		name  string
		value any
	}{
		{"control_election", Control{Type: ElectionType, FromID: 5}},
		{"control_ok", Control{Type: OKType, FromID: 5}},
		{"control_coordinator", Control{Type: CoordinatorType, FromID: 5}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var (
				encoded []byte
				decoded any
				err     error
			)
			switch v := tc.value.(type) {
			case Control:
				encoded = EncodeControl(v)
				decoded, err = DecodeControl(encoded)
			default:
				t.Fatalf("unexpected test value type %T", tc.value)
			}
			if err != nil {
				t.Fatalf("decode failed: %v", err)
			}
			if !reflect.DeepEqual(decoded, tc.value) {
				t.Fatalf("round trip mismatch: got %+v, want %+v", decoded, tc.value)
			}
			typ, err := TypeOf(encoded)
			if err != nil {
				t.Fatalf("TypeOf failed: %v", err)
			}
			wantType := encoded[1]
			if byte(typ) != wantType {
				t.Fatalf("TypeOf = %d, want %d", typ, wantType)
			}
		})
	}
}

func TestDecodeRejectsInvalidInput(t *testing.T) {
	validNodePing := EncodeNodePing(NodePing{Seq: 1})

	badMagic := append([]byte(nil), validNodePing...)
	badMagic[0] = 0x00
	badType := append([]byte(nil), validNodePing...)
	badType[1] = byte(PongType)
	truncated := validNodePing[:len(validNodePing)-1]

	nodePing := func(b []byte) error { _, err := DecodeNodePing(b); return err }
	nodePong := func(b []byte) error { _, err := DecodeNodePong(b); return err }
	control := func(b []byte) error { _, err := DecodeControl(b); return err }
	hello := func(b []byte) error { _, err := DecodeHello(b); return err }
	typeOf := func(b []byte) error { _, err := TypeOf(b); return err }

	cases := []struct {
		name string
		data []byte
		dec  func([]byte) error
	}{
		{"node ping bad magic", badMagic, nodePing},
		{"node ping wrong type", badType, nodePing},
		{"node ping truncated", truncated, nodePing},
		{"node pong truncated", truncated, nodePong},
		{"node pong trailing byte", append(EncodeNodePong(NodePong{NodeID: "parser_1"}), 0), nodePong},
		{"node pong node id over 255 bytes", EncodeNodePong(NodePong{NodeID: strings.Repeat("a", MaxNodeID+1)}), nodePong},
		{"node pong empty node id", EncodeNodePong(NodePong{}), nodePong},
		{"control truncated", []byte{MsgWatchdogByte, byte(OKType)}, control},
		{"control trailing byte", append(EncodeControl(Control{Type: ElectionType, FromID: 5}), 0), control},
		{"hello trailing byte", append(EncodeHello(Hello{FromID: 1}), 0), hello},
		{"type of bad magic", []byte{0x00, byte(PingType)}, typeOf},
		{"type of unknown type", []byte{MsgWatchdogByte, 0x00}, typeOf},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.dec(tc.data); err == nil {
				t.Fatal("accepted invalid input")
			}
		})
	}
}

func TestControlRejectsNonControlTypes(t *testing.T) {
	for _, tc := range []struct {
		name string
		typ  Type
	}{
		{"ping", PingType},
		{"pong", PongType},
		{"unknown_zero", 0},
		{"unknown_high", CoordinatorType + 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := EncodeControl(Control{Type: tc.typ, FromID: 5})
			if _, err := DecodeControl(data); err == nil {
				t.Fatalf("DecodeControl accepted type %d", tc.typ)
			}
		})
	}
}

func TestFrameRoundTrip(t *testing.T) {
	payload := EncodeHello(Hello{FromID: 9, Generation: 2})
	var buf bytes.Buffer
	if err := WriteFrame(&buf, payload); err != nil {
		t.Fatalf("WriteFrame failed: %v", err)
	}
	got, err := ReadFrame(&buf)
	if err != nil {
		t.Fatalf("ReadFrame failed: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("frame payload mismatch: got %v, want %v", got, payload)
	}
}

func TestReadFrameRejectsTruncated(t *testing.T) {
	if _, err := ReadFrame(bytes.NewReader([]byte{0x00, 0x00})); err == nil {
		t.Fatal("ReadFrame accepted truncated length prefix")
	}

	// Full prefix announcing 10 bytes, but only 6 bytes of body.
	body := []byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}
	var buf bytes.Buffer
	if err := WriteFrame(&buf, body); err != nil {
		t.Fatalf("WriteFrame failed: %v", err)
	}
	if _, err := ReadFrame(bytes.NewReader(buf.Bytes()[:10])); err == nil {
		t.Fatal("ReadFrame accepted truncated body")
	}
}

func TestReadFrameRejectsOversized(t *testing.T) {
	var buf bytes.Buffer
	buf.Write([]byte{0x00, 0x00, 0x00, 65})
	for range 65 {
		buf.WriteByte(0xaa)
	}
	if _, err := ReadFrame(&buf); err == nil {
		t.Fatal("ReadFrame accepted oversized frame")
	}
	if buf.Len() != 65 {
		t.Fatalf("ReadFrame consumed %d body bytes, want 0", 65-buf.Len())
	}
}

func assertRoundTrip[T comparable](t *testing.T, want T, enc func(T) []byte, dec func([]byte) (T, error)) {
	t.Helper()
	got, err := dec(enc(want))
	if err != nil || got != want {
		t.Fatalf("round trip = %+v, %v; want %+v", got, err, want)
	}
}

func TestRoundTrips(t *testing.T) {
	assertRoundTrip(t, Hello{FromID: 7, Generation: 3}, EncodeHello, DecodeHello)
	assertRoundTrip(t, NodePing{Seq: 42}, EncodeNodePing, DecodeNodePing)
	assertRoundTrip(t,
		NodePong{Seq: 42, NodeID: "parser_1", ProcessedCount: 99, InFlight: 7, Generation: 3, Timestamp: 1234},
		EncodeNodePong, DecodeNodePong)
}
