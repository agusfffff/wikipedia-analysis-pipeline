package middleware

import (
	"context"
	"errors"
	"fmt"
	"log"
	"math/rand"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"tp-wikimedia/common/progress"
)

var (
	ErrCreateMiddlewareConn    = errors.New("create middleware: conn failed")
	ErrCreateMiddlewareChannel = errors.New("create middleware: create channel failed")
	ErrCreateMiddlewareDeclare = errors.New("create middleware: declare failed")
)

const prefetchMsg = 1
const publishTimeout = 5 * time.Second
const consumerName = "consumer-"

// CreateQueueMiddleware creates a point-to-point queue middleware.
func CreateQueueMiddleware(queueName string, connectionSettings ConnSettings) (Middleware, error) {
	conn, ch, err := dialAndConnectCh(connectionSettings.Hostname, connectionSettings.Port)
	if err != nil {
		return nil, err
	}

	q, err := ch.QueueDeclare(
		queueName,
		false,
		false,
		false,
		false,
		nil,
	)
	if err != nil {
		_ = ch.Close()
		_ = conn.Close()
		return nil, ErrCreateMiddlewareDeclare
	}

	return &queueMiddleware{conn: conn, channel: ch, queue: q.Name}, nil
}

type queueMiddleware struct {
	conn    *amqp.Connection
	channel *amqp.Channel
	queue   string
	id      string
	mut     sync.Mutex
}

func (q *queueMiddleware) Close() error {
	return closeChAndConn(q.channel, q.conn)
}

func (q *queueMiddleware) StartConsuming(callbackFunc func(msg Message, ack func(), nack func())) error {
	consumerTag := consumerName + q.queue

	q.mut.Lock()
	if q.id != "" {
		q.mut.Unlock()
		return nil
	}

	err := q.channel.Qos(prefetchMsg, 0, false)
	if err != nil {
		q.mut.Unlock()
		return classifyError(err)
	}

	msgCh, err := q.channel.Consume(
		q.queue,
		consumerTag,
		false,
		false,
		false,
		false,
		nil,
	)
	if err != nil {
		q.mut.Unlock()
		return classifyError(err)
	}

	q.id = consumerTag
	q.mut.Unlock()

	err = consumeLoop(q.channel, msgCh, callbackFunc)

	q.mut.Lock()
	q.id = ""
	q.mut.Unlock()
	return err
}

func (q *queueMiddleware) StopConsuming() error {
	if q.channel == nil || q.channel.IsClosed() {
		return ErrMessageMiddlewareDisconnected
	}

	q.mut.Lock()
	if q.id == "" {
		q.mut.Unlock()
		return nil
	}
	err := q.channel.Cancel(q.id, false)
	q.mut.Unlock()

	if err != nil {
		if errors.Is(err, amqp.ErrClosed) {
			return ErrMessageMiddlewareDisconnected
		}
		return ErrMessageMiddlewareClose
	}

	return nil
}

func (q *queueMiddleware) Send(msg Message) error {
	return publishConfirmed(q.channel, "", q.queue, msg)
}

// SendWithKey implements [middleware.Middleware]. A queue has no routing, so the key is ignored.
func (q *queueMiddleware) SendWithKey(msg Message, _ string) error {
	return q.Send(msg)
}

// Delete removes the queue from the broker, with the messages it still has
func (q *queueMiddleware) Delete() error {
	if _, err := q.channel.QueueDelete(q.queue, false, false, false); err != nil {
		return classifyError(err)
	}
	return nil
}

// CreateExchangeMiddleware creates a direct exchange middleware.
func CreateExchangeMiddleware(exchange string, keys []string, connectionSettings ConnSettings) (Middleware, error) {
	conn, ch, err := dialAndConnectCh(connectionSettings.Hostname, connectionSettings.Port)
	if err != nil {
		return nil, err
	}

	err = ch.ExchangeDeclare(
		exchange,
		"direct",
		false,
		false,
		false,
		false,
		nil,
	)
	if err != nil {
		_ = ch.Close()
		_ = conn.Close()
		return nil, ErrCreateMiddlewareDeclare
	}

	if len(keys) > 0 {
		queueName := exchange + "." + strings.Join(keys, ".")
		q, err := ch.QueueDeclare(
			queueName,
			false,
			false,
			false,
			false,
			nil,
		)
		if err == nil {
			err = bindKeys(ch, q.Name, exchange, keys)
		}
		if err != nil {
			_ = ch.Close()
			_ = conn.Close()
			return nil, ErrCreateMiddlewareDeclare
		}
	}

	return &exchangeMiddleware{conn: conn, channel: ch, exchange: exchange, keys: keys}, nil
}

type exchangeMiddleware struct {
	conn     *amqp.Connection
	channel  *amqp.Channel
	exchange string
	keys     []string
	id       string
	mut      sync.Mutex
	sendMu   sync.Mutex
}

func (e *exchangeMiddleware) Delete() error {
	if len(e.keys) == 0 {
		return nil
	}
	name := e.exchange + "." + strings.Join(e.keys, ".")
	if _, err := e.channel.QueueDelete(name, false, false, false); err != nil {
		var amqpErr *amqp.Error
		if errors.As(err, &amqpErr) && amqpErr.Code == 404 {
			return nil
		}
		return classifyError(err)
	}
	return nil
}

// DeleteQueueIfExists deletes queueName in RabbitMQ without declaring it first,
// ignoring 404 Not Found errors if the queue does not exist.
func DeleteQueueIfExists(queueName string, connectionSettings ConnSettings) error {
	conn, ch, err := dialAndConnectCh(connectionSettings.Hostname, connectionSettings.Port)
	if err != nil {
		return err
	}
	defer func() {
		_ = closeChAndConn(ch, conn)
	}()

	if _, err := ch.QueueDelete(queueName, false, false, false); err != nil {
		var amqpErr *amqp.Error
		if errors.As(err, &amqpErr) && amqpErr.Code == 404 {
			return nil
		}
		return classifyError(err)
	}
	return nil
}

// DeleteExchangeIfExists deletes exchangeName in RabbitMQ without declaring it first,
// ignoring 404 Not Found errors if the exchange does not exist.
func DeleteExchangeIfExists(exchangeName string, connectionSettings ConnSettings) error {
	conn, ch, err := dialAndConnectCh(connectionSettings.Hostname, connectionSettings.Port)
	if err != nil {
		return err
	}
	defer func() {
		_ = closeChAndConn(ch, conn)
	}()

	if err := ch.ExchangeDelete(exchangeName, false, false); err != nil {
		var amqpErr *amqp.Error
		if errors.As(err, &amqpErr) && amqpErr.Code == 404 {
			return nil
		}
		return classifyError(err)
	}
	return nil
}

func (e *exchangeMiddleware) Close() error {
	return closeChAndConn(e.channel, e.conn)
}

func (e *exchangeMiddleware) Send(msg Message) error {
	for _, key := range e.keys {
		if err := e.SendWithKey(msg, key); err != nil {
			return err
		}
	}
	return nil
}

func (e *exchangeMiddleware) SendWithKey(msg Message, routingKey string) error {
	e.sendMu.Lock()
	defer e.sendMu.Unlock()
	return publishConfirmed(e.channel, e.exchange, routingKey, msg)
}

func (e *exchangeMiddleware) StartConsuming(callbackFunc func(msg Message, ack func(), nack func())) error {
	e.mut.Lock()
	if e.id != "" {
		e.mut.Unlock()
		return nil
	}

	err := e.channel.Qos(prefetchMsg, 0, false)
	if err != nil {
		e.mut.Unlock()
		return classifyError(err)
	}

	queueName := e.exchange + "." + strings.Join(e.keys, ".")

	q, err := e.channel.QueueDeclare(
		queueName,
		false,
		false,
		false,
		false,
		nil,
	)
	if err != nil {
		e.mut.Unlock()
		return classifyError(err)
	}

	err = bindKeys(e.channel, q.Name, e.exchange, e.keys)
	if err != nil {
		e.mut.Unlock()
		return err
	}

	consumerTag := consumerName + q.Name

	msgCh, err := e.channel.Consume(
		q.Name,
		consumerTag,
		false,
		false,
		false,
		false,
		nil,
	)
	if err != nil {
		e.mut.Unlock()
		return classifyError(err)
	}

	e.id = consumerTag
	e.mut.Unlock()

	err = consumeLoop(e.channel, msgCh, callbackFunc)

	e.mut.Lock()
	e.id = ""
	e.mut.Unlock()
	return err
}

func (e *exchangeMiddleware) StopConsuming() error {
	if e.channel == nil || e.channel.IsClosed() {
		return ErrMessageMiddlewareDisconnected
	}

	e.mut.Lock()
	if e.id == "" {
		e.mut.Unlock()
		return nil
	}

	err := e.channel.Cancel(e.id, false)
	e.mut.Unlock()

	if err != nil {
		if errors.Is(err, amqp.ErrClosed) {
			return ErrMessageMiddlewareDisconnected
		}
		return ErrMessageMiddlewareClose
	}

	return nil
}

// CreateFanoutExchangeMiddleware creates a fanout exchange middleware (broadcast to all subscribers).
// With an empty queueName each subscriber gets its own copy of every message. With a queueName every
// replica of a stage passes the same one, so the stage gets one copy and its replicas share it.
// Producers pass an empty queueName.
func CreateFanoutExchangeMiddleware(exchange string, queueName string, connectionSettings ConnSettings) (Middleware, error) {
	conn, ch, err := dialAndConnectCh(connectionSettings.Hostname, connectionSettings.Port)
	if err != nil {
		return nil, err
	}

	err = ch.ExchangeDeclare(
		exchange,
		"fanout",
		false,
		false,
		false,
		false,
		nil,
	)
	if err != nil {
		_ = ch.Close()
		_ = conn.Close()
		return nil, ErrCreateMiddlewareDeclare
	}

	if queueName != "" {
		// declared and bound here, so the queue keeps the messages published before StartConsuming
		_, err = ch.QueueDeclare(
			queueName,
			false,
			false,
			false,
			false,
			nil,
		)
		if err == nil {
			err = ch.QueueBind(queueName, "", exchange, false, nil)
		}
		if err != nil {
			_ = ch.Close()
			_ = conn.Close()
			return nil, ErrCreateMiddlewareDeclare
		}
	}

	return &fanoutExchangeMiddleware{conn: conn, channel: ch, exchange: exchange, queue: queueName}, nil
}

type fanoutExchangeMiddleware struct {
	conn     *amqp.Connection
	channel  *amqp.Channel
	exchange string
	queue    string
	id       string
	mut      sync.Mutex
	sendMu   sync.Mutex
}

func (f *fanoutExchangeMiddleware) Delete() error {
	// The queue of a fanout subscriber without a name is exclusive and auto-delete
	if f.queue == "" {
		return nil
	}
	if _, err := f.channel.QueueDelete(f.queue, false, false, false); err != nil {
		return classifyError(err)
	}
	return nil
}

func (f *fanoutExchangeMiddleware) Close() error {
	return closeChAndConn(f.channel, f.conn)
}

func (f *fanoutExchangeMiddleware) Send(msg Message) error {
	return f.SendWithKey(msg, "")
}

func (f *fanoutExchangeMiddleware) SendWithKey(msg Message, _ string) error {
	f.sendMu.Lock()
	defer f.sendMu.Unlock()
	return publishConfirmed(f.channel, f.exchange, "", msg)
}

func (f *fanoutExchangeMiddleware) StartConsuming(callbackFunc func(msg Message, ack func(), nack func())) error {
	f.mut.Lock()
	if f.id != "" {
		f.mut.Unlock()
		return nil
	}

	err := f.channel.Qos(prefetchMsg, 0, false)
	if err != nil {
		f.mut.Unlock()
		return classifyError(err)
	}

	queueName := f.queue
	if queueName == "" {
		// Exclusive, auto-delete queue for fanout subscriber
		q, err := f.channel.QueueDeclare(
			"",
			false,
			true,
			true,
			false,
			nil,
		)
		if err != nil {
			f.mut.Unlock()
			return classifyError(err)
		}

		err = f.channel.QueueBind(
			q.Name,
			"",
			f.exchange,
			false,
			nil,
		)
		if err != nil {
			f.mut.Unlock()
			return classifyError(err)
		}
		queueName = q.Name
	}

	consumerTag := consumerName + queueName

	msgCh, err := f.channel.Consume(
		queueName,
		consumerTag,
		false,
		false,
		false,
		false,
		nil,
	)
	if err != nil {
		f.mut.Unlock()
		return classifyError(err)
	}

	f.id = consumerTag
	f.mut.Unlock()

	err = consumeLoop(f.channel, msgCh, callbackFunc)

	f.mut.Lock()
	f.id = ""
	f.mut.Unlock()
	return err
}

func (f *fanoutExchangeMiddleware) StopConsuming() error {
	if f.channel == nil || f.channel.IsClosed() {
		return ErrMessageMiddlewareDisconnected
	}

	f.mut.Lock()
	if f.id == "" {
		f.mut.Unlock()
		return nil
	}

	err := f.channel.Cancel(f.id, false)
	f.mut.Unlock()

	if err != nil {
		if errors.Is(err, amqp.ErrClosed) {
			return ErrMessageMiddlewareDisconnected
		}
		return ErrMessageMiddlewareClose
	}

	return nil
}

// CreateTopicExchangeMiddleware creates a topic exchange middleware for publishing.
// Messages are routed by routing key; consuming is not supported.
func CreateTopicExchangeMiddleware(exchange string, connectionSettings ConnSettings) (Middleware, error) {
	conn, ch, err := dialAndConnectCh(connectionSettings.Hostname, connectionSettings.Port)
	if err != nil {
		return nil, err
	}

	err = ch.ExchangeDeclare(
		exchange,
		"topic",
		false,
		false,
		false,
		false,
		nil,
	)
	if err != nil {
		_ = ch.Close()
		_ = conn.Close()
		return nil, ErrCreateMiddlewareDeclare
	}

	return &topicExchangeMiddleware{conn: conn, channel: ch, exchange: exchange}, nil
}

type topicExchangeMiddleware struct {
	conn     *amqp.Connection
	channel  *amqp.Channel
	exchange string
}

func (t *topicExchangeMiddleware) Close() error {
	return closeChAndConn(t.channel, t.conn)
}

func (t *topicExchangeMiddleware) Delete() error {
	return nil
}

func (t *topicExchangeMiddleware) Send(msg Message) error {
	return t.SendWithKey(msg, "")
}

func (t *topicExchangeMiddleware) SendWithKey(msg Message, routingKey string) error {
	return publishConfirmed(t.channel, t.exchange, routingKey, msg)
}

func (t *topicExchangeMiddleware) StartConsuming(_ func(msg Message, ack func(), nack func())) error {
	return ErrMessageMiddlewareMessage
}

func (t *topicExchangeMiddleware) StopConsuming() error {
	return nil
}

// CreateTopicConsumerMiddleware creates a middleware that consumes a named queue
// bound to a topic exchange with the given routing key patterns (e.g. "*.en.true.*").
// Publishing is not supported.
func CreateTopicConsumerMiddleware(exchange string, queue string, keys []string, connectionSettings ConnSettings) (Middleware, error) {
	conn, ch, err := dialAndConnectCh(connectionSettings.Hostname, connectionSettings.Port)
	if err != nil {
		return nil, err
	}

	err = ch.ExchangeDeclare(
		exchange,
		"topic",
		false,
		false,
		false,
		false,
		nil,
	)
	if err != nil {
		_ = ch.Close()
		_ = conn.Close()
		return nil, ErrCreateMiddlewareDeclare
	}

	q, err := ch.QueueDeclare(
		queue,
		false,
		false,
		false,
		false,
		nil,
	)
	if err != nil {
		_ = ch.Close()
		_ = conn.Close()
		return nil, ErrCreateMiddlewareDeclare
	}

	if err := bindKeys(ch, q.Name, exchange, keys); err != nil {
		_ = ch.Close()
		_ = conn.Close()
		return nil, err
	}

	return &topicConsumerMiddleware{conn: conn, channel: ch, queue: q.Name, keys: keys, id: ""}, nil
}

type topicConsumerMiddleware struct {
	conn    *amqp.Connection
	channel *amqp.Channel
	queue   string
	keys    []string
	id      string
	mut     sync.Mutex
}

func (t *topicConsumerMiddleware) Close() error {
	return closeChAndConn(t.channel, t.conn)
}

func (t *topicConsumerMiddleware) Delete() error {
	if t.queue == "" {
		return nil
	}
	if _, err := t.channel.QueueDelete(t.queue, false, false, false); err != nil {
		return classifyError(err)
	}
	return nil
}

func (t *topicConsumerMiddleware) Send(_ Message) error {
	return ErrMessageMiddlewareMessage
}

func (t *topicConsumerMiddleware) SendWithKey(_ Message, _ string) error {
	return ErrMessageMiddlewareMessage
}

func (t *topicConsumerMiddleware) StartConsuming(callbackFunc func(msg Message, ack func(), nack func())) error {
	t.mut.Lock()
	if t.id != "" {
		t.mut.Unlock()
		return nil
	}

	err := t.channel.Qos(prefetchMsg, 0, false)
	if err != nil {
		t.mut.Unlock()
		return classifyError(err)
	}

	consumerTag := consumerName + t.queue

	msgCh, err := t.channel.Consume(
		t.queue,
		consumerTag,
		false,
		false,
		false,
		false,
		nil,
	)
	if err != nil {
		t.mut.Unlock()
		return classifyError(err)
	}

	t.id = consumerTag
	t.mut.Unlock()

	err = consumeLoop(t.channel, msgCh, callbackFunc)

	t.mut.Lock()
	t.id = ""
	t.mut.Unlock()
	return err
}

func (t *topicConsumerMiddleware) StopConsuming() error {
	if t.channel == nil || t.channel.IsClosed() {
		return ErrMessageMiddlewareDisconnected
	}

	t.mut.Lock()
	if t.id == "" {
		t.mut.Unlock()
		return nil
	}

	err := t.channel.Cancel(t.id, false)
	t.mut.Unlock()

	if err != nil {
		if errors.Is(err, amqp.ErrClosed) {
			return ErrMessageMiddlewareDisconnected
		}
		return ErrMessageMiddlewareClose
	}

	return nil
}

func consumeLoop(ch *amqp.Channel, msgCh <-chan amqp.Delivery, callbackFunc func(msg Message, ack func(), nack func())) error {
	for msgD := range msgCh {
		msg := Message{Body: string(msgD.Body)}
		progress.Enter()

		ack := func() {
			if err := msgD.Ack(false); err == nil {
				progress.Complete()
			} else {
				progress.Leave()
			}
		}

		nack := func() {
			progress.Leave()
			_ = msgD.Nack(false, true)
		}

		callbackFunc(msg, ack, nack)
	}

	if ch.IsClosed() {
		return ErrMessageMiddlewareDisconnected
	}

	return nil
}

func bindKeys(channel *amqp.Channel, queue string, exchange string, keys []string) error {
	for _, key := range keys {
		err := channel.QueueBind(
			queue,
			key,
			exchange,
			false,
			nil)
		if err != nil {
			if errors.Is(err, amqp.ErrClosed) {
				return ErrMessageMiddlewareDisconnected
			}
			return ErrMessageMiddlewareMessage
		}
	}
	return nil
}

func closeChAndConn(channel *amqp.Channel, conn *amqp.Connection) error {
	chErr := channel.Close()
	conErr := conn.Close()

	if chErr != nil || conErr != nil {
		return ErrMessageMiddlewareClose
	}
	return nil
}

var (
	dupRateOnce      sync.Once
	dupInjectRate    float64
	dupInjectedCount atomic.Uint64
)

func getDupInjectRate() float64 {
	dupRateOnce.Do(func() {
		raw := strings.TrimSpace(os.Getenv("DUP_INJECT_RATE"))
		if raw == "" {
			return
		}
		if v, err := strconv.ParseFloat(raw, 64); err == nil && v > 0 {
			dupInjectRate = v
			log.Printf("[DUP_INJECT] enabled with DUP_INJECT_RATE=%.3f", dupInjectRate)
		}
	})
	return dupInjectRate
}

func publishConfirmedOnce(ch *amqp.Channel, exchange string, routingKey string, msg Message) error {
	ctx, cancel := context.WithTimeout(context.Background(), publishTimeout)
	defer cancel()

	confirm, err := ch.PublishWithDeferredConfirmWithContext(ctx,
		exchange,
		routingKey,
		false,
		false,
		amqp.Publishing{
			ContentType: "text/plain",
			Body:        []byte(msg.Body),
		})
	if err != nil {
		return classifyError(err)
	}
	acked, err := confirm.WaitContext(ctx)
	if err != nil {
		return classifyError(err)
	}
	if !acked {
		return ErrMessageMiddlewareMessage
	}
	return nil
}

// returns only once the broker has accepted msg, so callers
// can ack their input knowing the output is not lost if the process dies
func publishConfirmed(ch *amqp.Channel, exchange string, routingKey string, msg Message) error {
	if err := publishConfirmedOnce(ch, exchange, routingKey, msg); err != nil {
		return err
	}
	if rate := getDupInjectRate(); rate > 0 && rand.Float64() < rate {
		if err := publishConfirmedOnce(ch, exchange, routingKey, msg); err != nil {
			return err
		}
		n := dupInjectedCount.Add(1)
		if n == 1 || n%100 == 0 {
			log.Printf("[DUP_INJECT] event=DUP_INJECTED total=%d exchange=%s key=%s", n, exchange, routingKey)
		}
	}
	return nil
}

func classifyError(err error) error {
	if errors.Is(err, amqp.ErrClosed) {
		return ErrMessageMiddlewareDisconnected
	}
	return ErrMessageMiddlewareMessage
}

func dialAndConnectCh(hostname string, port int) (*amqp.Connection, *amqp.Channel, error) {
	url := fmt.Sprintf("amqp://guest:guest@%s:%d/", hostname, port)
	const maxRetries = 30
	const retryDelay = 2 * time.Second

	var conn *amqp.Connection
	var err error

	for attempt := 1; attempt <= maxRetries; attempt++ {
		conn, err = amqp.Dial(url)
		if err == nil {
			break
		}
		if attempt < maxRetries {
			log.Printf("[Middleware] Failed to connect to %s (attempt %d/%d): %v. Retrying in %v...",
				url, attempt, maxRetries, err, retryDelay)
			time.Sleep(retryDelay)
		}
	}

	if err != nil {
		return nil, nil, ErrCreateMiddlewareConn
	}

	ch, err := conn.Channel()
	if err != nil {
		_ = conn.Close()
		return nil, nil, ErrCreateMiddlewareChannel
	}
	if err := ch.Confirm(false); err != nil {
		_ = ch.Close()
		_ = conn.Close()
		return nil, nil, ErrCreateMiddlewareChannel
	}

	return conn, ch, nil
}
