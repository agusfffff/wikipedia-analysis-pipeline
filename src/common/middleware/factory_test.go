package middleware_test

import (
	"testing"

	amqp "github.com/rabbitmq/amqp091-go"

	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/middleware/middlewaretest"
)

const brokerEnv = "MIDDLEWARE_TEST_BROKER"
const brokerFallback = "amqp://guest:guest@localhost:5672/"

// A queue with max length 0 and reject-publish makes the broker refuse every
// message: Send must report it instead of returning as if it had been delivered.
func TestSendFailsWhenBrokerRejectsTheMessage(t *testing.T) {
	ch, conn := middlewaretest.DialOrSkip(t, brokerEnv, brokerFallback)
	const exchange = "test_confirm_reject"
	const queue = "test_confirm_reject.full"

	mw, err := middleware.CreateExchangeMiddleware(exchange, nil, conn)
	if err != nil {
		t.Fatalf("creating exchange middleware: %v", err)
	}
	t.Cleanup(func() { mw.Delete(); mw.Close() })

	_, err = ch.QueueDeclare(queue, false, true, false, false, amqp.Table{
		"x-max-length": 0,
		"x-overflow":   "reject-publish",
	})
	if err != nil {
		t.Fatalf("declaring full queue: %v", err)
	}
	t.Cleanup(func() { ch.QueueDelete(queue, false, false, false) })
	if err := ch.QueueBind(queue, "k", exchange, false, nil); err != nil {
		t.Fatalf("binding full queue: %v", err)
	}

	if err := mw.SendWithKey(middleware.Message{Body: "x"}, "k"); err == nil {
		t.Fatal("SendWithKey returned nil for a message the broker rejected")
	}
}
