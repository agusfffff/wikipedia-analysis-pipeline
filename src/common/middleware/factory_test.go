package middleware

import (
	"errors"
	"testing"

	amqp "github.com/rabbitmq/amqp091-go"

	"tp-wikimedia/common/progress"
)

type stubAcknowledger struct {
	ackErr error
	acks   int
	nacks  int
}

func (s *stubAcknowledger) Ack(_ uint64, _ bool) error     { s.acks++; return s.ackErr }
func (s *stubAcknowledger) Nack(_ uint64, _, _ bool) error { s.nacks++; return nil }
func (s *stubAcknowledger) Reject(_ uint64, _ bool) error  { return nil }

// consumeOne delivers a single message through consumeLoop and waits for the
// loop to drain and return.
func consumeOne(t *testing.T, d amqp.Delivery, callback func(msg Message, ack func(), nack func())) {
	t.Helper()
	msgCh := make(chan amqp.Delivery, 1)
	msgCh <- d
	close(msgCh)
	if err := consumeLoop(&amqp.Channel{}, msgCh, callback); err != nil {
		t.Fatalf("consumeLoop returned error: %v", err)
	}
}

func TestConsumeLoopIncrementsProgressOnSuccessfulAck(t *testing.T) {
	before := progress.Processed()
	ackd := &stubAcknowledger{}

	consumeOne(t, amqp.Delivery{Body: []byte("work"), Acknowledger: ackd}, func(msg Message, ack func(), _ func()) {
		if msg.Body != "work" {
			t.Fatalf("body = %q, want %q", msg.Body, "work")
		}
		ack()
	})

	if progress.Processed() != before+1 {
		t.Fatal("successful work did not increment progress")
	}
	if ackd.acks != 1 {
		t.Fatalf("acks = %d, want 1", ackd.acks)
	}
}

func TestConsumeLoopDoesNotIncrementOnFailedAck(t *testing.T) {
	before := progress.Processed()
	ackd := &stubAcknowledger{ackErr: errors.New("broker gone")}

	consumeOne(t, amqp.Delivery{Body: []byte("work"), Acknowledger: ackd}, func(_ Message, ack func(), _ func()) {
		ack()
	})

	if progress.Processed() != before {
		t.Fatal("failed ack must not increment progress")
	}
}

func TestConsumeLoopDoesNotIncrementOnNack(t *testing.T) {
	before := progress.Processed()
	ackd := &stubAcknowledger{}

	consumeOne(t, amqp.Delivery{Body: []byte("work"), Acknowledger: ackd}, func(_ Message, _ func(), nack func()) {
		nack()
	})

	if progress.Processed() != before {
		t.Fatal("nack must not increment progress")
	}
	if ackd.acks != 0 || ackd.nacks != 1 {
		t.Fatalf("acks = %d nacks = %d, want 0/1", ackd.acks, ackd.nacks)
	}
}
