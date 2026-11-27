// Package grouped prototypes group commit for the middleware: a queue that
// hands its consumer every message already delivered (up to the prefetch) and
// acks them all at once, and an exchange that publishes without waiting and
// waits for every pending confirm in one call. It declares queues and
// exchanges, and connects, the same way common/middleware does.
package grouped

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"tp-wikimedia/common/middleware"
)

type (
	Message      = middleware.Message
	ConnSettings = middleware.ConnSettings
)

const publishTimeout = 5 * time.Second

type Queue struct {
	conn    *amqp.Connection
	channel *amqp.Channel
	queue   string
	tag     string
}

func CreateQueueMiddleware(queueName string, connectionSettings ConnSettings) (*Queue, error) {
	conn, ch, err := dialAndConnectCh(connectionSettings.Hostname, connectionSettings.Port)
	if err != nil {
		return nil, err
	}
	q, err := ch.QueueDeclare(queueName, false, false, false, false, nil)
	if err != nil {
		_ = conn.Close()
		return nil, middleware.ErrCreateMiddlewareDeclare
	}
	return &Queue{conn: conn, channel: ch, queue: q.Name, tag: "consumer-" + q.Name}, nil
}

// StartConsumingBatch blocks for a message, takes without waiting the ones
// already delivered (up to max, which is also the prefetch) and calls callback
// with the group. ack and nack apply to the whole group. It returns when
// StopConsuming cancels the consumer.
func (q *Queue) StartConsumingBatch(max int, callback func(msgs []Message, ack func(), nack func())) error {
	if err := q.channel.Qos(max, 0, false); err != nil {
		return middleware.ErrMessageMiddlewareMessage
	}
	deliveries, err := q.channel.Consume(q.queue, q.tag, false, false, false, false, nil)
	if err != nil {
		return middleware.ErrMessageMiddlewareMessage
	}
	for first := range deliveries {
		group := takeDelivered(deliveries, first, max)
		msgs := make([]Message, len(group))
		for i, d := range group {
			msgs[i] = Message{Body: string(d.Body)}
		}
		last := group[len(group)-1]
		callback(msgs, func() { _ = last.Ack(true) }, func() { _ = last.Nack(true, true) })
	}
	return nil
}

// StartConsuming lets the broker deliver up to prefetch messages ahead but
// hands them to callback one at a time, each with its own ack, like
// common/middleware does with prefetch 1. It returns when StopConsuming
// cancels the consumer.
func (q *Queue) StartConsuming(prefetch int, callback func(msg Message, ack func(), nack func())) error {
	if err := q.channel.Qos(prefetch, 0, false); err != nil {
		return middleware.ErrMessageMiddlewareMessage
	}
	deliveries, err := q.channel.Consume(q.queue, q.tag, false, false, false, false, nil)
	if err != nil {
		return middleware.ErrMessageMiddlewareMessage
	}
	for d := range deliveries {
		callback(Message{Body: string(d.Body)}, func() { _ = d.Ack(false) }, func() { _ = d.Nack(false, true) })
	}
	return nil
}

func takeDelivered(deliveries <-chan amqp.Delivery, first amqp.Delivery, max int) []amqp.Delivery {
	group := []amqp.Delivery{first}
	for len(group) < max {
		select {
		case d, ok := <-deliveries:
			if !ok {
				return group
			}
			group = append(group, d)
		default:
			return group
		}
	}
	return group
}

func (q *Queue) StopConsuming() error {
	if err := q.channel.Cancel(q.tag, false); err != nil {
		return middleware.ErrMessageMiddlewareClose
	}
	return nil
}

func (q *Queue) Close() error {
	return q.conn.Close()
}

type Exchange struct {
	conn     *amqp.Connection
	channel  *amqp.Channel
	exchange string
	mu       sync.Mutex
	pending  []*amqp.DeferredConfirmation
}

func CreateExchangeMiddleware(exchange string, connectionSettings ConnSettings) (*Exchange, error) {
	conn, ch, err := dialAndConnectCh(connectionSettings.Hostname, connectionSettings.Port)
	if err != nil {
		return nil, err
	}
	if err := ch.ExchangeDeclare(exchange, "direct", false, false, false, false, nil); err != nil {
		_ = conn.Close()
		return nil, middleware.ErrCreateMiddlewareDeclare
	}
	return &Exchange{conn: conn, channel: ch, exchange: exchange}, nil
}

// SendWithKey publishes msg without waiting for its confirm; WaitConfirms waits for it.
func (e *Exchange) SendWithKey(msg Message, routingKey string) error {
	ctx, cancel := context.WithTimeout(context.Background(), publishTimeout)
	defer cancel()
	confirm, err := e.channel.PublishWithDeferredConfirmWithContext(ctx, e.exchange, routingKey, false, false,
		amqp.Publishing{ContentType: "text/plain", Body: []byte(msg.Body)})
	if err != nil {
		return middleware.ErrMessageMiddlewareMessage
	}
	e.mu.Lock()
	e.pending = append(e.pending, confirm)
	e.mu.Unlock()
	return nil
}

// WaitConfirms returns once the broker accepted every message sent since the
// last call, or an error if it rejected any or the confirms time out.
func (e *Exchange) WaitConfirms() error {
	e.mu.Lock()
	pending := e.pending
	e.pending = nil
	e.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), publishTimeout)
	defer cancel()
	for _, confirm := range pending {
		acked, err := confirm.WaitContext(ctx)
		if err != nil || !acked {
			return middleware.ErrMessageMiddlewareMessage
		}
	}
	return nil
}

func (e *Exchange) Delete() error {
	if err := e.channel.ExchangeDelete(e.exchange, false, false); err != nil {
		return middleware.ErrMessageMiddlewareMessage
	}
	return nil
}

func (e *Exchange) Close() error {
	return e.conn.Close()
}

func dialAndConnectCh(hostname string, port int) (*amqp.Connection, *amqp.Channel, error) {
	url := fmt.Sprintf("amqp://guest:guest@%s:%d/", hostname, port)
	const maxRetries = 30
	const retryDelay = 2 * time.Second

	var conn *amqp.Connection
	var err error
	for attempt := 1; attempt <= maxRetries; attempt++ {
		if conn, err = amqp.Dial(url); err == nil {
			break
		}
		if attempt < maxRetries {
			log.Printf("[Middleware] Failed to connect to %s (attempt %d/%d): %v. Retrying in %v...",
				url, attempt, maxRetries, err, retryDelay)
			time.Sleep(retryDelay)
		}
	}
	if err != nil {
		return nil, nil, middleware.ErrCreateMiddlewareConn
	}
	ch, err := conn.Channel()
	if err == nil {
		err = ch.Confirm(false)
	}
	if err != nil {
		_ = conn.Close()
		return nil, nil, middleware.ErrCreateMiddlewareChannel
	}
	return conn, ch, nil
}
