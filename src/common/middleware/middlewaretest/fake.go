package middlewaretest

import (
	"sync"
	"testing"
	"time"
	"tp-wikimedia/common/middleware"
)

type FakeMiddleware struct {
	deliveries  chan middleware.Message
	sent        []Sent
	mu          sync.Mutex
	stop        sync.Once
	subscribers []*FakeMiddleware
	failSends   int
	sendSeq     int
	failAtSeq   int
	failAfter   int
	deleted     bool
}

func (f *FakeMiddleware) Delete() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deleted = true
	return nil
}

func (f *FakeMiddleware) IsDeleted() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.deleted
}

type Sent struct {
	Msg middleware.Message
	Key string
}

func New() *FakeMiddleware {
	return &FakeMiddleware{
		deliveries:  make(chan middleware.Message, 100),
		sent:        make([]Sent, 0),
		subscribers: make([]*FakeMiddleware, 0),
	}
}

func (f *FakeMiddleware) GetSent() []Sent {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]Sent(nil), f.sent...)
}

func (f *FakeMiddleware) Subscribe(sub *FakeMiddleware) {
	f.subscribers = append(f.subscribers, sub)
}

func (f *FakeMiddleware) Deliver(msg middleware.Message) {
	f.deliveries <- msg
}

func (f *FakeMiddleware) SendWithKey(m middleware.Message, key string) error {
	sent := Sent{Msg: m, Key: key}
	f.mu.Lock()
	f.sendSeq++
	if f.failAtSeq == f.sendSeq {
		f.failAtSeq = 0
		f.mu.Unlock()
		return middleware.ErrMessageMiddlewareMessage
	}
	if f.failSends > 0 {
		f.failSends--
		f.mu.Unlock()
		return middleware.ErrMessageMiddlewareMessage
	}
	f.sent = append(f.sent, sent)
	failAfter := f.failAfter == f.sendSeq
	if failAfter {
		f.failAfter = 0
	}
	f.mu.Unlock()
	for _, sub := range f.subscribers {
		sub.Deliver(m)
	}
	if failAfter {
		return middleware.ErrMessageMiddlewareMessage
	}
	return nil
}

func (f *FakeMiddleware) StartConsuming(callback func(middleware.Message, func(), func())) error {
	for m := range f.deliveries {
		callback(m, func() {}, func() { f.deliveries <- m })
	}
	return nil
}

func (f *FakeMiddleware) StopConsuming() error {
	f.stop.Do(func() {
		close(f.deliveries)
	})
	return nil
}

func (f *FakeMiddleware) Close() error {
	return nil
}

func (f *FakeMiddleware) Send(msg middleware.Message) error {
	return f.SendWithKey(msg, "")
}

func WaitForSent(t *testing.T, f *FakeMiddleware, expected int) []Sent {
	t.Helper()
	timeout := time.Now().Add(2 * time.Second)
	m := f.GetSent()
	for len(m) < expected {
		if time.Now().After(timeout) {
			t.Fatal("timeout waiting for sent messages")
		}
		time.Sleep(10 * time.Millisecond)
		m = f.GetSent()
	}
	return m
}

func (f *FakeMiddleware) FailSends(n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failSends = n
}

// FailSendAt makes the n-th SendWithKey call (1-based) fail, so tests can
// force a failure at an exact position inside a batch. Only one call fails;
// later calls succeed.
func (f *FakeMiddleware) FailSendAt(n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failAtSeq = n
}

// the n-th send reaches the broker but fails anyway, as when the node dies
// before seeing the confirm
func (f *FakeMiddleware) FailAfterSendAt(n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failAfter = n
}

// FakeQueues returns the same fake for the same name, like the broker does with a declared queue
type FakeQueues struct {
	mu     sync.Mutex
	queues map[string]*FakeMiddleware
}

func NewQueues() *FakeQueues {
	return &FakeQueues{queues: make(map[string]*FakeMiddleware)}
}

func (f *FakeQueues) Get(name string) *FakeMiddleware {
	f.mu.Lock()
	defer f.mu.Unlock()
	q, ok := f.queues[name]
	if !ok {
		q = New()
		f.queues[name] = q
	}
	return q
}

func (f *FakeQueues) Create(name string) (middleware.Middleware, error) {
	return f.Get(name), nil
}
