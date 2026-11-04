package sum

import (
	"fmt"
	"hash/fnv"
	"log/slog"
	"sync"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/shutdown"
	"tp-wikimedia/common/stageeof"
)

// ControlEOFKey is the key every replica binds its control queue to, so each report reaches all of them
const ControlEOFKey = "eof"

type SumConfig struct {
	Id                 int
	MomHost            string
	MomPort            int
	InputQueue         string
	SumPrefix          string
	JoinQuantity       int
	JoinPrefix         string
	CountWordsQuantity int
}

type partial struct {
	sum int64
	n   int64
	eof stageeof.Client
}

type Sum struct {
	id                 int
	joinQuantity       int
	joinPrefix         string
	countWordsQuantity int
	inputQueue         middleware.Middleware
	controlExchange    middleware.Middleware
	joinsExchange      middleware.Middleware
	mu                 sync.Mutex
	clientPartials     map[string]*partial
	finishedClients    map[string]struct{}
}

func NewSum(config SumConfig, inputQueue, controlExchange, joinsExchange middleware.Middleware) *Sum {
	return &Sum{
		id:                 config.Id,
		joinQuantity:       config.JoinQuantity,
		joinPrefix:         config.JoinPrefix,
		countWordsQuantity: config.CountWordsQuantity,
		inputQueue:         inputQueue,
		controlExchange:    controlExchange,
		joinsExchange:      joinsExchange,
		clientPartials:     make(map[string]*partial),
		finishedClients:    make(map[string]struct{}),
	}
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
	clientId, origin, batchSum, n, isEOF, expected, err := inner.DeserializeCountWordsSum(&msg)
	if err != nil {
		slog.Error("While deserializing count words sum", "client", clientId, "err", err)
		ack()
		return
	}
	slog.Debug("batch received", "client", clientId, "origin", origin, "eof", isEOF, "sum", batchSum, "articles", n)

	if isEOF {
		err = sum.handleEndOfRecordMessage(clientId, expected)
	} else {
		err = sum.handleDataMessage(clientId, batchSum, n)
	}
	if err != nil {
		slog.Error("While handling count words batch", "client", clientId, "err", err)
		nack()
		return
	}
	ack()
}

// handle the reports that every replica publishes with its received count
func (sum *Sum) handleControlMessage(msg middleware.Message, ack func(), nack func()) {
	clientId, replicaId, received, eofs, expected, err := inner.DeserializeStageEOF(&msg)
	if err != nil {
		slog.Error("While deserializing eof", "client", clientId, "err", err)
		ack()
		return
	}
	slog.Debug("report received", "client", clientId, "origin", replicaId, "received", received, "eofs", eofs, "expected", expected)
	report := stageeof.Report{Received: received, EOFs: eofs, Expected: expected}
	err = sum.handleReport(clientId, replicaId, report)
	if err != nil {
		slog.Error("While handling control message", "client", clientId, "err", err)
		nack()
		return
	}
	ack()
}

// marks the client as closed and reports the count to all of them
// the report tells the other replicas that the client was closed.
// each CountWords replica sends its own EOF, so a replica may consume several of them (or none)
func (sum *Sum) handleEndOfRecordMessage(clientId string, expected uint32) error {
	slog.Info("EOF received", "client", clientId, "expected", expected)

	sum.mu.Lock()
	defer sum.mu.Unlock()

	if sum.isFinished(clientId) {
		slog.Warn("EOF for an already finished client", "client", clientId)
		return nil
	}

	p := sum.getPartial(clientId)
	next := p.eof.EOF(expected)
	if err := sum.sendReport(clientId, next.Report()); err != nil {
		return fmt.Errorf("while sending report: %w", err)
	}
	p.eof = next
	return nil
}

// When every batch of the client was processed: this replica flushes and sets client as finished
func (sum *Sum) handleReport(clientId string, replicaId int, report stageeof.Report) error {
	sum.mu.Lock()
	defer sum.mu.Unlock()

	if sum.isFinished(clientId) {
		return nil
	}

	p := sum.getPartial(clientId)
	next, publish, done := p.eof.Merge(replicaId, report)
	if publish {
		if err := sum.sendReport(clientId, next.Report()); err != nil {
			return err
		}
	}
	p.eof = next
	if !done {
		return nil
	}

	slog.Info("client flushed", "client", clientId, "report", p.eof.Report(), "sum", p.sum, "n", p.n)
	if err := sum.sendToJoin(clientId, p); err != nil {
		return err
	}
	delete(sum.clientPartials, clientId)
	sum.finishedClients[clientId] = struct{}{}
	return nil
}

// publishes the count to every replica (including this one)
func (sum *Sum) sendReport(clientId string, r stageeof.Report) error {
	message, err := inner.SerializeStageEOF(clientId, sum.id, r.Received, r.EOFs, r.Expected)
	if err != nil {
		return err
	}

	return sum.controlExchange.SendWithKey(*message, ControlEOFKey)
}

// sends final partial of this replica: each replica sends one per client
func (sum *Sum) sendToJoin(clientId string, p *partial) error {
	message, err := inner.SerializeSumQ5Partial(clientId, sum.id, p.sum, p.n)
	if err != nil {
		return err
	}

	return sum.joinsExchange.SendWithKey(*message, sum.joinKey(clientId))
}

// routing client with hash: join ids go from 1 to joinQuantity so
// each join listens to the key with its own id
func (sum *Sum) joinKey(clientId string) string {
	h := fnv.New32a()
	h.Write([]byte(clientId))
	return fmt.Sprintf("%s_%d", sum.joinPrefix, h.Sum32()%uint32(sum.joinQuantity)+1)
}

func (sum *Sum) handleDataMessage(clientId string, batchSum int64, n int64) error {
	sum.mu.Lock()
	defer sum.mu.Unlock()

	if sum.isFinished(clientId) {
		slog.Warn("Data for an already finished client", "client", clientId)
		return nil
	}

	p := sum.getPartial(clientId)
	next := *p

	next.sum += batchSum
	next.n += n
	eof, publish := next.eof.Received()
	if publish {
		if err := sum.sendReport(clientId, eof.Report()); err != nil {
			return err
		}
	}
	next.eof = eof

	*p = next
	return nil
}

// must be called with mu held
func (sum *Sum) isFinished(clientId string) bool {
	_, ok := sum.finishedClients[clientId]
	return ok
}

// must be called with mu held
func (sum *Sum) getPartial(clientId string) *partial {
	p, ok := sum.clientPartials[clientId]
	if !ok {
		p = &partial{eof: stageeof.New(sum.countWordsQuantity)}
		sum.clientPartials[clientId] = p
	}
	return p
}

func (sum *Sum) closeAll() {
	middlewares := []middleware.Middleware{sum.inputQueue, sum.controlExchange, sum.joinsExchange}

	for _, m := range middlewares {
		err := m.Close()
		if err != nil {
			slog.Error("Closing sum middleware", "err", err)
		}
	}
}
