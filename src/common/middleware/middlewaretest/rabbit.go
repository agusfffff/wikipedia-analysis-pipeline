package middlewaretest

import (
	"net/url"
	"os"
	"strconv"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"tp-wikimedia/common/middleware"
)

// DialOrSkip connects to a RabbitMQ broker and returns an open channel plus
// connection settings for the real middleware factories. It skips the test
// when the broker is unreachable; env names the environment variable that
// overrides fallback as the broker URL.
func DialOrSkip(t testing.TB, env string, fallback string) (*amqp.Channel, middleware.ConnSettings) {
	t.Helper()
	broker := os.Getenv(env)
	if broker == "" {
		broker = fallback
	}
	conn, err := amqp.Dial(broker)
	if err != nil {
		t.Skipf("RabbitMQ not available at %s: %v", broker, err)
	}
	t.Cleanup(func() { conn.Close() })

	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("opening channel: %v", err)
	}

	u, err := url.Parse(broker)
	if err != nil {
		t.Fatalf("parsing broker url %q: %v", broker, err)
	}
	port, err := strconv.Atoi(u.Port())
	if err != nil {
		port = 5672
	}
	return ch, middleware.ConnSettings{Hostname: u.Hostname(), Port: port}
}

// DeclareTopicExchange declares a non-durable topic exchange and deletes it on cleanup.
func DeclareTopicExchange(t testing.TB, ch *amqp.Channel, name string) {
	t.Helper()
	if err := ch.ExchangeDeclare(name, "topic", false, false, false, false, nil); err != nil {
		t.Fatalf("declaring exchange %s: %v", name, err)
	}
	t.Cleanup(func() { ch.ExchangeDelete(name, false, false) })
}

// DeclareBoundQueue declares a non-durable queue, purges it, binds it to the
// exchange with the topic pattern, and deletes it on cleanup.
func DeclareBoundQueue(t testing.TB, ch *amqp.Channel, exchange string, queue string, pattern string) {
	t.Helper()
	declarePurgeQueue(t, ch, queue)
	if err := ch.QueueBind(queue, pattern, exchange, false, nil); err != nil {
		t.Fatalf("binding queue %s: %v", queue, err)
	}
}

// DeclarePurgeQueue declares a non-durable queue and purges it, without any
// binding. Used for the input queue of integration tests.
func DeclarePurgeQueue(t testing.TB, ch *amqp.Channel, name string) {
	t.Helper()
	declarePurgeQueue(t, ch, name)
}

func declarePurgeQueue(t testing.TB, ch *amqp.Channel, name string) {
	t.Helper()
	if _, err := ch.QueueDeclare(name, false, false, false, false, nil); err != nil {
		t.Fatalf("declaring queue %s: %v", name, err)
	}
	if _, err := ch.QueuePurge(name, false); err != nil {
		t.Fatalf("purging queue %s: %v", name, err)
	}
	t.Cleanup(func() { ch.QueueDelete(name, false, false, false) })
}

// Send publishes a message through the real middleware, failing the test on error.
func Send(t testing.TB, mw middleware.Middleware, msg middleware.Message) {
	t.Helper()
	if err := mw.Send(msg); err != nil {
		t.Fatalf("publishing message: %v", err)
	}
}

// ConsumeKeys consumes exactly expected messages from queue and returns their
// routing keys in order.
func ConsumeKeys(t testing.TB, ch *amqp.Channel, queue string, expected int) []string {
	t.Helper()
	deliveries, err := ch.Consume(queue, "", true, false, false, false, nil)
	if err != nil {
		t.Fatalf("consuming %s: %v", queue, err)
	}
	keys := make([]string, 0, expected)
	timeout := time.After(10 * time.Second)
	for len(keys) < expected {
		select {
		case d, ok := <-deliveries:
			if !ok {
				t.Fatalf("deliveries channel for %s closed after %d messages", queue, len(keys))
			}
			keys = append(keys, d.RoutingKey)
		case <-timeout:
			t.Fatalf("timeout waiting for %d messages in %s, got %d", expected, queue, len(keys))
		}
	}
	return keys
}
