package protocol

import (
	"bytes"
	"reflect"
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

	if _, err := TypeOf([]byte{Magic, 0x00}); err == nil {
		t.Fatal("TypeOf accepted unknown type")
	}

	truncated := validPing[:len(validPing)-1]
	if _, err := DecodePing(truncated); err == nil {
		t.Fatal("DecodePing accepted truncated payload")
	}
	if _, err := DecodePong(truncated); err == nil {
		t.Fatal("DecodePong accepted truncated payload")
	}
	if _, err := DecodeControl([]byte{Magic, byte(OKType)}); err == nil {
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
