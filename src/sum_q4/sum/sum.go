package sum

import (
	"fmt"
	"hash/fnv"
	"log/slog"
	"sync"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/stageeof"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/shutdown"
)

// ControlEOFKey is the key every replica binds its control queue to, so each report reaches all of them
const ControlEOFKey = "eof"

type SumConfig struct {
	Id              int
	MomHost         string
	MomPort         int
	WordsExchange   string
	WordsQueue      string
	Top20Exchange   string
	Top20Amount     int
	SumPrefix       string
	TokenizerAmount int
	Top20Prefix     string
}

// partial is the state of a client
type partial struct {
	// batches sent to each top20 partition, counted on every successful send
	sentPartition map[int]uint32
	eof           stageeof.Client
}

type Sum struct {
	id              int
	tokenizerAmount int
	inputExchange   middleware.Middleware
	controlExchange middleware.Middleware
	top20Exchange   middleware.Middleware
	top20Amount     int
	top20Prefix     string
	mu              sync.Mutex
	clientPartials  map[string]*partial
	finishedClients map[string]struct{}
}

func NewSum(config SumConfig, inputExchange, controlExchange, top20Exchange middleware.Middleware) *Sum {
	return &Sum{
		id:              config.Id,
		tokenizerAmount: config.TokenizerAmount,
		inputExchange:   inputExchange,
		controlExchange: controlExchange,
		top20Exchange:   top20Exchange,
		top20Amount:     config.Top20Amount,
		top20Prefix:     config.Top20Prefix,
		clientPartials:  make(map[string]*partial),
		finishedClients: make(map[string]struct{}),
	}
}

func (sum *Sum) Run() error {
	defer sum.closeAll()
	shutdown.StopConsumingOnSignal(sum.inputExchange)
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

	err := sum.inputExchange.StartConsuming(func(msg middleware.Message, ack, nack func()) {
		sum.handleMessage(msg, ack, nack)
	})

	if stopErr := sum.controlExchange.StopConsuming(); stopErr != nil {
		slog.Error("While stopping control consumer", "err", stopErr)
	}
	wg.Wait()
	return err
}

func (sum *Sum) handleMessage(msg middleware.Message, ack func(), nack func()) {
	clientId, items, isEOF, expected, err := inner.DeserializeWordsBatch(&msg)
	if err != nil {
		slog.Error("While deserializing words batch", "client", clientId, "err", err)
		ack()
		return
	}
	slog.Debug("batch received", "client", clientId, "eof", isEOF, "articles", len(items))

	if isEOF {
		err = sum.handleEndOfRecordMessage(clientId, expected)
	} else {
		err = sum.handleDataMessage(clientId, items)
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

// marks the client as closed and reports the count to every replica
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

// When every batch of the client was processed: this replica sends its own EOF
// to every top20 partition and sets client as finished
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

	slog.Info("client flushed", "client", clientId, "report", p.eof.Report(), "sent", p.sentPartition)
	if err := sum.sendEOFs(clientId, p); err != nil {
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

// sends the EOF of this replica to every partition, even the ones it sent nothing to:
// each reducer waits for one EOF per sum replica
func (sum *Sum) sendEOFs(clientId string, p *partial) error {
	for partition := 1; partition <= sum.top20Amount; partition++ {
		partitionKey := sum.partitionKey(partition)
		msg, err := inner.SerializeSumQ4Batch(clientId, sum.id, []inner.WordCountPair{}, true, p.sentPartition[partition])
		if err != nil {
			return err
		}
		err = sum.top20Exchange.SendWithKey(*msg, partitionKey)
		if err != nil {
			return err
		}
	}
	return nil
}

func (sum *Sum) handleDataMessage(clientId string, items []inner.TokenizedArticle) error {
	sum.mu.Lock()
	defer sum.mu.Unlock()

	if sum.isFinished(clientId) {
		slog.Warn("Data for an already finished client", "client", clientId)
		return nil
	}

	p := sum.getPartial(clientId)
	counts := make(map[int]map[string]uint32)
	for _, item := range items {
		for _, word := range item.Words {
			partition := sum.getPartition(word, clientId)

			if counts[partition] == nil {
				counts[partition] = make(map[string]uint32)
			}
			counts[partition][word]++
		}
	}

	for partition, wordCounts := range counts {
		var items []inner.WordCountPair
		for word, count := range wordCounts {
			items = append(items, inner.WordCountPair{Word: word, Count: count})
		}
		msg, err := inner.SerializeSumQ4Batch(clientId, sum.id, items, false, 0)
		if err != nil {
			return err
		}
		if err := sum.top20Exchange.SendWithKey(*msg, sum.partitionKey(partition)); err != nil {
			return err
		}
		p.sentPartition[partition]++
	}

	next, publish := p.eof.Received()
	if publish {
		if err := sum.sendReport(clientId, next.Report()); err != nil {
			return err
		}
	}
	p.eof = next
	return nil
}

func (sum *Sum) getPartition(word string, clientId string) int {
	h := fnv.New32a()
	h.Write([]byte(word + ":" + clientId))
	return int(h.Sum32()%uint32(sum.top20Amount) + 1)
}

func (sum *Sum) partitionKey(p int) string {
	return fmt.Sprintf("%s_%d", sum.top20Prefix, p)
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
		p = &partial{sentPartition: make(map[int]uint32), eof: stageeof.New(sum.tokenizerAmount)}
		sum.clientPartials[clientId] = p
	}

	return p
}

func (sum *Sum) closeAll() {
	middlewares := []middleware.Middleware{sum.inputExchange, sum.controlExchange, sum.top20Exchange}
	for _, m := range middlewares {
		err := m.Close()
		if err != nil {
			slog.Error("Closing sum middleware", "err", err)
		}
	}
}
