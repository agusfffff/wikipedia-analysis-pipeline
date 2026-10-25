package sum

import (
	"fmt"
	"hash/fnv"
	"log/slog"
	"strconv"
	"sync"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/shutdown"
)

const controlEOFKey = "eof"

type SumConfig struct {
	Id           int
	MomHost      string
	MomPort      int
	InputQueue   string
	SumAmount    int
	SumPrefix    string
	JoinerAmount int
	JoinerPrefix string
}

type partial struct {
	sum      int64
	n        int64
	received uint32
	closed   bool
	expected uint32
	reports  map[int]uint32
}

type Sum struct {
	id              int
	sumAmount       int
	joinerAmount    int
	joinerPrefix    string
	inputQueue      middleware.Middleware
	controlExchange middleware.Middleware
	joinersExchange middleware.Middleware
	mu              sync.Mutex
	clientPartials  map[string]*partial
	finishedClients map[string]struct{}
}

func NewSum(config SumConfig) (*Sum, error) {
	connSettings := middleware.ConnSettings{Hostname: config.MomHost, Port: config.MomPort}

	inputQueue, err := middleware.CreateQueueMiddleware(config.InputQueue, connSettings)
	if err != nil {
		return nil, err
	}

	controlKeys := []string{controlEOFKey, strconv.Itoa(config.Id)}
	controlExchange, err := middleware.CreateExchangeMiddleware(config.SumPrefix+"_control", controlKeys, connSettings)
	if err != nil {
		inputQueue.Close()
		return nil, err
	}

	joinersExchange, err := middleware.CreateExchangeMiddleware(config.JoinerPrefix, nil, connSettings)
	if err != nil {
		inputQueue.Close()
		controlExchange.Close()
		return nil, err
	}

	return &Sum{
		id:              config.Id,
		sumAmount:       config.SumAmount,
		joinerAmount:    config.JoinerAmount,
		joinerPrefix:    config.JoinerPrefix,
		inputQueue:      inputQueue,
		controlExchange: controlExchange,
		joinersExchange: joinersExchange,
		clientPartials:  make(map[string]*partial),
		finishedClients: make(map[string]struct{}),
	}, nil
}

func (sum *Sum) Run() error {
	defer sum.closeAll()
	shutdown.StopConsumingOnSignal(sum.inputQueue)
	shutdown.StopConsumingOnSignal(sum.controlExchange)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		err := sum.controlExchange.StartConsuming(func(msg middleware.Message, ack, nack func()) {
			sum.handleControlMessage(msg, ack, nack)
		})
		if err != nil {
			slog.Error("While consuming control exchange", "err", err)
		}
	}()

	err := sum.inputQueue.StartConsuming(func(msg middleware.Message, ack, nack func()) {
		sum.handleMessage(msg, ack, nack)
	})

	if stopErr := sum.controlExchange.StopConsuming(); stopErr != nil {
		slog.Error("While stopping control consumer", "err", stopErr)
	}
	wg.Wait()
	return err
}

func (sum *Sum) handleMessage(msg middleware.Message, ack func(), nack func()) {
	defer ack()

	clientId, _, items, isEOF, expected, err := inner.DeserializeCountWordsBatch(&msg)
	if err != nil {
		slog.Error("While deserializing count words batch", "err", err)
		return
	}

	if isEOF {
		err = sum.handleEndOfRecordMessage(clientId, expected)
		if err != nil {
			slog.Error("While handling EOF", "client", clientId, "err", err)
		}
		return
	}

	err = sum.handleDataMessage(clientId, items)
	if err != nil {
		slog.Error("While handling data", "client", clientId, "err", err)
	}
}

// handleControlMessage receives the reports that every replica publishes with its received count
func (sum *Sum) handleControlMessage(msg middleware.Message, ack func(), nack func()) {
	defer ack()

	err := sum.handleReport(&msg)
	if err != nil {
		slog.Error("While handling control message", "err", err)
	}
}

// handleEndOfRecordMessage marks the client as closed and reports the count to all of them
// The report tells the other replicas that the client was closed
func (sum *Sum) handleEndOfRecordMessage(clientId string, expected uint32) error {
	slog.Info("Received EOF message", "client", clientId, "expected", expected)

	sum.mu.Lock()
	defer sum.mu.Unlock()

	if sum.isFinished(clientId) {
		slog.Warn("EOF for an already finished client", "client", clientId)
		return nil
	}

	p := sum.getPartial(clientId)
	p.closed = true
	p.expected = expected
	return sum.sendReport(clientId, p)
}

// handleReport keeps the last count of each replica and when they add up to expected, every
// batch of the client was processed: this replica flushes and sets client as finished
func (sum *Sum) handleReport(msg *middleware.Message) error {
	clientId, replicaId, received, expected, err := inner.DeserializeStageEOF(msg)
	if err != nil {
		return err
	}

	sum.mu.Lock()
	defer sum.mu.Unlock()

	if sum.isFinished(clientId) {
		return nil
	}

	p := sum.getPartial(clientId)
	p.reports[replicaId] = received

	if !p.closed {
		p.closed = true
		p.expected = expected
		if err := sum.sendReport(clientId, p); err != nil {
			return err
		}
	}

	var total uint32
	for _, count := range p.reports {
		total += count
	}
	if total != p.expected {
		return nil
	}

	slog.Info("All batches processed, flushing", "client", clientId, "expected", expected)
	if err := sum.sendToJoiner(clientId, p); err != nil {
		return err
	}
	delete(sum.clientPartials, clientId)
	sum.finishedClients[clientId] = struct{}{}
	return nil
}

// sendReport publishes the running count to every replica (including this one)
func (sum *Sum) sendReport(clientId string, p *partial) error {
	message, err := inner.SerializeStageEOF(clientId, sum.id, p.received, p.expected)
	if err != nil {
		return err
	}

	return sum.controlExchange.SendWithKey(*message, controlEOFKey)
}

// sendToJoiner sends final partial of this replica: each replica sends one per client
func (sum *Sum) sendToJoiner(clientId string, p *partial) error {
	message, err := inner.SerializeSumQ5Partial(clientId, sum.id, p.sum, p.n, true)
	if err != nil {
		return err
	}

	return sum.joinersExchange.SendWithKey(*message, sum.joinerKey(clientId))
}

func (sum *Sum) joinerKey(clientId string) string {
	h := fnv.New32a()
	h.Write([]byte(clientId))
	return fmt.Sprintf("%s_%d", sum.joinerPrefix, h.Sum32()%uint32(sum.joinerAmount))
}

func (sum *Sum) handleDataMessage(clientId string, items []inner.CountWordsPair) error {
	sum.mu.Lock()
	defer sum.mu.Unlock()

	if sum.isFinished(clientId) {
		slog.Warn("Data for an already finished client", "client", clientId)
		return nil
	}

	p := sum.getPartial(clientId)
	for _, item := range items {
		p.sum += int64(item.WordCount)
		p.n++
	}
	p.received++

	if p.closed {
		return sum.sendReport(clientId, p)
	}
	return nil
}

// isFinished must be called with mu held
func (sum *Sum) isFinished(clientId string) bool {
	_, ok := sum.finishedClients[clientId]
	return ok
}

// getPartial must be called with mu held
func (sum *Sum) getPartial(clientId string) *partial {
	p, ok := sum.clientPartials[clientId]
	if !ok {
		p = &partial{reports: make(map[int]uint32)}
		sum.clientPartials[clientId] = p
	}
	return p
}

func (sum *Sum) closeAll() {
	middlewares := []middleware.Middleware{sum.inputQueue, sum.controlExchange, sum.joinersExchange}

	for _, m := range middlewares {
		err := m.Close()
		if err != nil {
			slog.Error("Closing sum middleware", "err", err)
		}
	}
}
