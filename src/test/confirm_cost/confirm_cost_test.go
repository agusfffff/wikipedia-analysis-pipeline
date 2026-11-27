// Compares the middleware before and after waiting for publisher confirms:
// TestRejectedMessage shows the difference in behavior and the benchmarks
// its cost. Both need RabbitMQ (see the confirm_cost section of test/README.md)
// and skip when it is not reachable.
package confirmcost_test

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/middleware/middlewaretest"
	"tp-wikimedia/test/confirm_cost/confirmed"
	"tp-wikimedia/test/confirm_cost/grouped"
	"tp-wikimedia/test/confirm_cost/unconfirmed"
)

const (
	brokerEnv      = "MIDDLEWARE_TEST_BROKER"
	brokerFallback = "amqp://guest:guest@localhost:5672/"
	inputQueue     = "confirm_cost.in"
	outputExchange = "confirm_cost.out"
	outputQueue    = "confirm_cost.out.q"
	outputKey      = "k"
	sizeEnv        = "CONFIRM_COST_SIZE"
	// about one abstract-path batch: 500 articles of ~500 B
	defaultSize = 256 * 1024
	// the input queue is filled before timing, all of it in the broker's memory
	maxInputBytes = 1 << 30
)

type version struct {
	name     string
	queue    func(string, middleware.ConnSettings) (middleware.Middleware, error)
	exchange func(string, []string, middleware.ConnSettings) (middleware.Middleware, error)
}

var versions = []version{
	{"unconfirmed", unconfirmed.CreateQueueMiddleware, unconfirmed.CreateExchangeMiddleware},
	{"confirmed", confirmed.CreateQueueMiddleware, confirmed.CreateExchangeMiddleware},
}

// The output queue has max length 0 and reject-publish, so the broker refuses
// the message. Without confirms Send cannot tell and returns nil: the node
// would ack its input and the message would be lost.
func TestRejectedMessage(t *testing.T) {
	ch, conn := middlewaretest.DialOrSkip(t, brokerEnv, brokerFallback)
	wantErr := map[string]bool{"unconfirmed": false, "confirmed": true}

	for _, v := range versions {
		t.Run(v.name, func(t *testing.T) {
			out := newOutput(t, ch, conn, v, amqp.Table{"x-max-length": 0, "x-overflow": "reject-publish"})

			err := out.SendWithKey(middleware.Message{Body: "x"}, outputKey)
			if gotErr := err != nil; gotErr != wantErr[v.name] {
				t.Fatalf("SendWithKey error = %v, want error: %v", err, wantErr[v.name])
			}
		})
	}
	t.Run("grouped", func(t *testing.T) {
		out := newGroupedOutput(t, ch, conn, amqp.Table{"x-max-length": 0, "x-overflow": "reject-publish"})
		if err := out.SendWithKey(middleware.Message{Body: "x"}, outputKey); err != nil {
			t.Fatalf("SendWithKey only publishes, got error: %v", err)
		}
		if err := out.WaitConfirms(); err == nil {
			t.Fatal("WaitConfirms returned nil for a message the broker rejected")
		}
	})
}

// BenchmarkNode runs a node made with the real middleware over b.N inputs:
// consume (prefetch 1), publish fanout outputs, ack. ns/op is per input.
// The output queue keeps one message (drop-head), so publishes are routed and
// confirmed without piling up.
func BenchmarkNode(b *testing.B) {
	ch, conn := middlewaretest.DialOrSkip(b, brokerEnv, brokerFallback)
	if err := ch.Confirm(false); err != nil {
		b.Fatalf("enabling confirms to fill the input: %v", err)
	}

	for _, v := range versions {
		for _, fanout := range []int{1, 3} {
			b.Run(fmt.Sprintf("%s/fanout=%d", v.name, fanout), func(b *testing.B) {
				out := newOutput(b, ch, conn, v, amqp.Table{"x-max-length": 1})
				fillInput(b, ch, b.N)
				in, err := v.queue(inputQueue, conn)
				if err != nil {
					b.Fatalf("creating input middleware: %v", err)
				}
				b.Cleanup(func() { in.Close() })

				b.ResetTimer()
				runNode(b, in.StartConsuming, in.StopConsuming, out, fanout)
				b.StopTimer()
				reportPerMessage(b)
			})
		}
	}
}

// BenchmarkPrefetch is BenchmarkNode/confirmed with the broker delivering up
// to prefetch inputs ahead: still one ack per input and one confirm per Send.
// Comparing it with BenchmarkGroupCommit separates what the prefetch gains
// from what grouping acks and confirms adds.
func BenchmarkPrefetch(b *testing.B) {
	ch, conn := middlewaretest.DialOrSkip(b, brokerEnv, brokerFallback)
	if err := ch.Confirm(false); err != nil {
		b.Fatalf("enabling confirms to fill the input: %v", err)
	}
	confirmedVersion := versions[1]

	for _, prefetch := range []int{10, 50} {
		for _, fanout := range []int{1, 3} {
			b.Run(fmt.Sprintf("prefetch=%d/fanout=%d", prefetch, fanout), func(b *testing.B) {
				out := newOutput(b, ch, conn, confirmedVersion, amqp.Table{"x-max-length": 1})
				fillInput(b, ch, b.N)
				in, err := grouped.CreateQueueMiddleware(inputQueue, conn)
				if err != nil {
					b.Fatalf("creating input middleware: %v", err)
				}
				b.Cleanup(func() { in.Close() })
				consume := func(callback func(middleware.Message, func(), func())) error {
					return in.StartConsuming(prefetch, callback)
				}

				b.ResetTimer()
				runNode(b, consume, in.StopConsuming, out, fanout)
				b.StopTimer()
				reportPerMessage(b)
			})
		}
	}
}

// runNode consumes b.N inputs one at a time with consume, publishing fanout
// outputs and acking each, then stops the consumer.
func runNode(b *testing.B, consume func(func(middleware.Message, func(), func())) error, stop func() error, out middleware.Middleware, fanout int) {
	done := make(chan struct{})
	processed := 0
	go consume(func(msg middleware.Message, ack func(), nack func()) {
		for range fanout {
			if err := out.SendWithKey(msg, outputKey); err != nil {
				b.Errorf("publishing output: %v", err)
				nack()
				return
			}
		}
		ack()
		processed++
		if processed == b.N {
			close(done)
		}
	})
	select {
	case <-done:
	case <-time.After(5 * time.Minute):
		b.Fatalf("node processed %d of %d inputs", processed, b.N)
	}
	stop()
}

// BenchmarkGroupCommit runs the same node with the grouped middleware, which
// prototypes group commit: take the inputs already delivered (up to group,
// the prefetch), publish all their outputs, wait for every confirm, then one
// multiple ack. ns/op is per input, comparable with BenchmarkNode.
func BenchmarkGroupCommit(b *testing.B) {
	ch, conn := middlewaretest.DialOrSkip(b, brokerEnv, brokerFallback)
	if err := ch.Confirm(false); err != nil {
		b.Fatalf("enabling confirms to fill the input: %v", err)
	}

	for _, group := range []int{10, 50} {
		for _, fanout := range []int{1, 3} {
			b.Run(fmt.Sprintf("group=%d/fanout=%d", group, fanout), func(b *testing.B) {
				out := newGroupedOutput(b, ch, conn, amqp.Table{"x-max-length": 1})
				fillInput(b, ch, b.N)
				in, err := grouped.CreateQueueMiddleware(inputQueue, conn)
				if err != nil {
					b.Fatalf("creating input middleware: %v", err)
				}
				b.Cleanup(func() { in.Close() })

				b.ResetTimer()
				runGroupedNode(b, in, out, group, fanout)
				b.StopTimer()
				reportPerMessage(b)
			})
		}
	}
}

func runGroupedNode(b *testing.B, in *grouped.Queue, out *grouped.Exchange, group, fanout int) {
	done := make(chan struct{})
	processed := 0
	go in.StartConsumingBatch(group, func(msgs []middleware.Message, ack func(), nack func()) {
		for _, msg := range msgs {
			for range fanout {
				if err := out.SendWithKey(msg, outputKey); err != nil {
					b.Errorf("publishing output: %v", err)
					nack()
					return
				}
			}
		}
		if err := out.WaitConfirms(); err != nil {
			b.Errorf("waiting confirms: %v", err)
			nack()
			return
		}
		ack()
		processed += len(msgs)
		if processed >= b.N {
			close(done)
		}
	})
	select {
	case <-done:
	case <-time.After(5 * time.Minute):
		b.Fatalf("node processed %d of %d inputs", processed, b.N)
	}
	in.StopConsuming()
}

// newGroupedOutput creates the output exchange with the grouped middleware and
// binds a queue with args to it.
func newGroupedOutput(tb testing.TB, ch *amqp.Channel, conn middleware.ConnSettings, args amqp.Table) *grouped.Exchange {
	tb.Helper()
	out, err := grouped.CreateExchangeMiddleware(outputExchange, conn)
	if err != nil {
		tb.Fatalf("creating output middleware: %v", err)
	}
	tb.Cleanup(func() { out.Delete(); out.Close() })
	bindOutputQueue(tb, ch, args)
	return out
}

// newOutput creates the output exchange with v and binds a queue with args to it.
func newOutput(tb testing.TB, ch *amqp.Channel, conn middleware.ConnSettings, v version, args amqp.Table) middleware.Middleware {
	tb.Helper()
	out, err := v.exchange(outputExchange, nil, conn)
	if err != nil {
		tb.Fatalf("creating output middleware: %v", err)
	}
	tb.Cleanup(func() { out.Delete(); out.Close() })
	bindOutputQueue(tb, ch, args)
	return out
}

// bindOutputQueue recreates the output queue with args, bound to the output exchange.
func bindOutputQueue(tb testing.TB, ch *amqp.Channel, args amqp.Table) {
	tb.Helper()
	if _, err := ch.QueueDelete(outputQueue, false, false, false); err != nil {
		tb.Fatalf("deleting %s: %v", outputQueue, err)
	}
	if _, err := ch.QueueDeclare(outputQueue, false, false, false, false, args); err != nil {
		tb.Fatalf("declaring %s: %v", outputQueue, err)
	}
	tb.Cleanup(func() { ch.QueueDelete(outputQueue, false, false, false) })
	if err := ch.QueueBind(outputQueue, outputKey, outputExchange, false, nil); err != nil {
		tb.Fatalf("binding %s: %v", outputQueue, err)
	}
}

// fillInput recreates the input queue with n messages, all confirmed before
// timing. It skips when they would not fit in maxInputBytes.
func fillInput(b *testing.B, ch *amqp.Channel, n int) {
	b.Helper()
	size := messageSize(b)
	if int64(n)*int64(size) > maxInputBytes {
		b.Skipf("%d messages of %d B do not fit in %d B of broker memory: use -benchtime=%dx", n, size, maxInputBytes, maxInputBytes/size)
	}
	if _, err := ch.QueueDelete(inputQueue, false, false, false); err != nil {
		b.Fatalf("deleting %s: %v", inputQueue, err)
	}
	if _, err := ch.QueueDeclare(inputQueue, false, false, false, false, nil); err != nil {
		b.Fatalf("declaring %s: %v", inputQueue, err)
	}
	b.Cleanup(func() { ch.QueueDelete(inputQueue, false, false, false) })

	body := make([]byte, size)
	for range n {
		dc, err := ch.PublishWithDeferredConfirmWithContext(context.Background(), "", inputQueue, false, false, amqp.Publishing{Body: body})
		if err != nil {
			b.Fatalf("filling %s: %v", inputQueue, err)
		}
		if acked, err := dc.WaitContext(context.Background()); err != nil || !acked {
			b.Fatalf("filling %s: acked=%v err=%v", inputQueue, acked, err)
		}
	}
}

// messageSize is CONFIRM_COST_SIZE in bytes, or defaultSize when it is unset.
func messageSize(tb testing.TB) int {
	tb.Helper()
	raw := os.Getenv(sizeEnv)
	if raw == "" {
		return defaultSize
	}
	size, err := strconv.Atoi(raw)
	if err != nil || size <= 0 {
		tb.Fatalf("%s must be a positive number of bytes, got %q", sizeEnv, raw)
	}
	return size
}

// reportPerMessage adds the time per input in milliseconds and the inputs per
// second next to go test's ns/op.
func reportPerMessage(b *testing.B) {
	b.ReportMetric(b.Elapsed().Seconds()*1000/float64(b.N), "ms/msg")
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "msg/s")
}
