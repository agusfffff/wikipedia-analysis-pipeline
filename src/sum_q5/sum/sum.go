package sum

import (
	"fmt"
	"hash/fnv"
	"log/slog"
	"sync"

	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/shutdown"
	"tp-wikimedia/common/stagesync"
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

// partial holds the accumulated word statistics of one client on this replica
type partial struct {
	sum int64
	n   int64
}

type Sum struct {
	id                 int
	joinQuantity       int
	joinPrefix         string
	countWordsQuantity int
	inputQueue         middleware.Middleware
	controlExchange    middleware.Middleware
	joinsExchange      middleware.Middleware
	tracker            *stagesync.Tracker
	mu                 sync.Mutex
	clientPartials     map[string]*partial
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
		tracker:            stagesync.New(config.Id, config.CountWordsQuantity),
		clientPartials:     make(map[string]*partial),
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
	clientId, _, items, isEOF, expected, sourceID, err := inner.DeserializeCountWordsBatch(&msg)
	if err != nil {
		slog.Error("While deserializing count words batch", "client", clientId, "err", err)
		ack()
		return
	}
	slog.Debug("batch received", "client", clientId, "eof", isEOF, "articles", len(items), "source", sourceID)

	if isEOF {
		slog.Info("EOF received", "client", clientId, "expected", expected, "source", sourceID)
		res := sum.tracker.RecordUpstreamEOF(clientId, sourceID, expected)
		err = sum.act(clientId, res)
	} else {
		sum.accumulate(clientId, items)
		res := sum.tracker.RecordData(clientId)
		err = sum.act(clientId, res)
	}
	if err != nil {
		slog.Error("While handling count words batch", "client", clientId, "err", err)
		nack()
		return
	}
	ack()
}

func (sum *Sum) handleControlMessage(msg middleware.Message, ack func(), nack func()) {
	clientId, replicaId, received, eofs, expected, err := inner.DeserializeStageEOF(&msg)
	if err != nil {
		slog.Error("While deserializing eof", "client", clientId, "err", err)
		ack()
		return
	}
	slog.Debug("report received", "client", clientId, "origin", replicaId, "received", received, "eofs", eofs, "expected", expected)

	res := sum.tracker.HandleReport(clientId, stagesync.Report{ReplicaID: replicaId, Received: received, Eofs: eofs, Expected: expected})
	if err := sum.act(clientId, res); err != nil {
		slog.Error("While handling control message", "err", err)
		nack()
		return
	}
	ack()
}

// act publishes the report broadcast and, when the tracker closed the client,
// this replica's partial towards its joiner.
func (sum *Sum) act(clientId string, res stagesync.Result) error {
	if res.Broadcast != nil {
		if err := sum.publishReport(clientId, res.Broadcast); err != nil {
			return fmt.Errorf("while sending report: %w", err)
		}
	}
	if !res.Closed {
		return nil
	}

	sum.mu.Lock()
	p := sum.clientPartials[clientId]
	delete(sum.clientPartials, clientId)
	sum.mu.Unlock()

	var total, n int64
	if p != nil {
		total, n = p.sum, p.n
	}
	slog.Info("client closed, sending partial to joiner", "client", clientId, "sum", total, "n", n)
	return sum.sendToJoin(clientId, total, n)
}

// accumulate keeps the last count of each article of the client
func (sum *Sum) accumulate(clientId string, items []inner.CountWordsPair) {
	sum.mu.Lock()
	defer sum.mu.Unlock()

	if sum.tracker.IsFinished(clientId) {
		slog.Warn("Data for an already finished client", "client", clientId)
		return
	}
	p, ok := sum.clientPartials[clientId]
	if !ok {
		p = &partial{}
		sum.clientPartials[clientId] = p
	}
	for _, item := range items {
		p.sum += int64(item.WordCount)
		p.n++
	}
}

func (sum *Sum) publishReport(clientId string, r *stagesync.Report) error {
	message, err := inner.SerializeStageEOF(clientId, r.ReplicaID, r.Received, r.Eofs, r.Expected)
	if err != nil {
		return err
	}

	return sum.controlExchange.SendWithKey(*message, ControlEOFKey)
}

// sends final partial of this replica: each replica sends one per client
func (sum *Sum) sendToJoin(clientId string, total, n int64) error {
	message, err := inner.SerializeSumQ5Partial(clientId, sum.id, total, n)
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

func (sum *Sum) closeAll() {
	middlewares := []middleware.Middleware{sum.inputQueue, sum.controlExchange, sum.joinsExchange}

	for _, m := range middlewares {
		err := m.Close()
		if err != nil {
			slog.Error("Closing sum middleware", "err", err)
		}
	}
}
