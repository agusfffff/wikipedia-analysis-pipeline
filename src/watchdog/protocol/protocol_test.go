package protocol

import (
	"bytes"
	"reflect"
	"strings"
	"testing"
)

func TestPingPongControlRoundTrip(t *testing.T) {
	tests := []struct {
		name  string
		value any
	}{
		{"ping", Ping{Seq: 42, SenderID: 7}},
		{"pong", Pong{Seq: 42, SenderID: 7, Generation: 3, HeartbeatSeq: 99}},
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
			case Ping:
				encoded = EncodePing(v)
				decoded, err = DecodePing(encoded)
			case Pong:
				encoded = EncodePong(v)
				decoded, err = DecodePong(encoded)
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
	validPing := EncodePing(Ping{Seq: 1, SenderID: 2})

	badMagic := append([]byte(nil), validPing...)
	badMagic[0] = 0x00
	if _, err := DecodePing(badMagic); err == nil {
		t.Fatal("DecodePing accepted bad magic")
	}

	badType := append([]byte(nil), validPing...)
	badType[1] = byte(PongType)
	if _, err := DecodePing(badType); err == nil {
		t.Fatal("DecodePing accepted wrong type")
	}

	if _, err := TypeOf([]byte{0x00, byte(PingType)}); err == nil {
		t.Fatal("TypeOf accepted bad magic")
	}

	if _, err := TypeOf([]byte{MsgWatchdogByte, 0x00}); err == nil {
		t.Fatal("TypeOf accepted unknown type")
	}

	truncated := validPing[:len(validPing)-1]
	if _, err := DecodePing(truncated); err == nil {
		t.Fatal("DecodePing accepted truncated payload")
	}
	if _, err := DecodePong(truncated); err == nil {
		t.Fatal("DecodePong accepted truncated payload")
	}
	if _, err := DecodeControl([]byte{MsgWatchdogByte, byte(OKType)}); err == nil {
		t.Fatal("DecodeControl accepted truncated payload")
	}
}

func TestDecodeControlRejectsNonControlTypes(t *testing.T) {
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
	payload := EncodePong(Pong{Seq: 9, SenderID: 3, Generation: 1, HeartbeatSeq: 2})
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

func TestHelloRoundTrip(t *testing.T) {
	want := Hello{FromID: 7, Generation: 3}
	got, err := DecodeHello(EncodeHello(want))
	if err != nil || got != want {
		t.Fatalf("got %+v, %v; want %+v", got, err, want)
	}
}

func TestNodePingRoundTrip(t *testing.T) {
	want := NodePing{Seq: 42}
	got, err := DecodeNodePing(EncodeNodePing(want))
	if err != nil || got != want {
		t.Fatalf("got %+v, %v; want %+v", got, err, want)
	}
}

func TestNodePongRoundTrip(t *testing.T) {
	want := NodePong{Seq: 42, NodeID: "parser_1", ProcessedCount: 99, Generation: 3, Timestamp: 1234}
	got, err := DecodeNodePong(EncodeNodePong(want))
	if err != nil || got != want {
		t.Fatalf("got %+v, %v; want %+v", got, err, want)
	}
}

func TestNodePongRejectsTrailingBytes(t *testing.T) {
	data := append(EncodeNodePong(NodePong{NodeID: "parser_1"}), 0)
	if _, err := DecodeNodePong(data); err == nil {
		t.Fatal("accepted trailing byte")
	}
}

func TestNodePongRejectsNodeIDOver255Bytes(t *testing.T) {
	over := EncodeNodePong(NodePong{NodeID: strings.Repeat("a", MaxNodeID+1)})
	if _, err := DecodeNodePong(over); err == nil {
		t.Fatal("accepted node id over 255 bytes")
	}
	if _, err := DecodeNodePong(EncodeNodePong(NodePong{})); err == nil {
		t.Fatal("accepted empty node id")
	}
}

func TestDecodeRejectsTrailingBytes(t *testing.T) {
	if _, err := DecodePing(append(EncodePing(Ping{Seq: 1, SenderID: 2}), 0)); err == nil {
		t.Fatal("DecodePing accepted trailing byte")
	}
	if _, err := DecodePong(append(EncodePong(Pong{Seq: 1, SenderID: 2}), 0)); err == nil {
		t.Fatal("DecodePong accepted trailing byte")
	}
	if _, err := DecodeControl(append(EncodeControl(Control{Type: ElectionType, FromID: 5}), 0)); err == nil {
		t.Fatal("DecodeControl accepted trailing byte")
	}
	if _, err := DecodeHello(append(EncodeHello(Hello{FromID: 1}), 0)); err == nil {
		t.Fatal("DecodeHello accepted trailing byte")
	}
	if _, err := DecodeNodePing(append(EncodeNodePing(NodePing{Seq: 1}), 0)); err == nil {
		t.Fatal("DecodeNodePing accepted trailing byte")
	}
}
