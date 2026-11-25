package inner

import (
	"testing"

	"tp-wikimedia/common/middleware"
)

func TestClientAbortRoundTrip(t *testing.T) {
	msg, err := SerializeClientAbort("gw1:client-42")
	if err != nil {
		t.Fatalf("SerializeClientAbort failed: %v", err)
	}
	if MessageType(msg) != MsgClientAbort {
		t.Fatalf("expected type %d, got %d", MsgClientAbort, MessageType(msg))
	}
	clientID, err := DeserializeClientAbort(msg)
	if err != nil {
		t.Fatalf("DeserializeClientAbort failed: %v", err)
	}
	if clientID != "gw1:client-42" {
		t.Fatalf("expected gw1:client-42, got %q", clientID)
	}
}

func TestDeserializeClientAbortWrongType(t *testing.T) {
	_, err := DeserializeClientAbort(&middleware.Message{Body: "\x01"})
	if err == nil {
		t.Fatal("expected error for wrong message type")
	}
}
