package middleware

import "errors"

// Message encapsulates message body.
type Message struct {
	Body string
}

// ConnSettings holds RabbitMQ connection parameters.
type ConnSettings struct {
	Hostname string
	Port     int
}

// Middleware defines the messaging interface contract as documented in MOM.md.
type Middleware interface {
	StartConsuming(callbackFunc func(msg Message, ack func(), nack func())) error
	StopConsuming() error
	Send(msg Message) error
	// SendWithKey publishes msg with an explicit routing key, so a single exchange
	// middleware can reach every partition. Queues ignore the key.
	SendWithKey(msg Message, routingKey string) error
	Close() error
}

var (
	ErrMessageMiddlewareDisconnected = errors.New("message middleware: disconnected")
	ErrMessageMiddlewareMessage      = errors.New("message middleware: message error")
	ErrMessageMiddlewareClose        = errors.New("message middleware: close error")
)
