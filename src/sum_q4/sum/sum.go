package sum

import (
	"fmt"
	"hash/fnv"
	"log/slog"
	"path/filepath"
	"strconv"
	"sync"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/shutdown"
	"tp-wikimedia/common/stagesync"
	"tp-wikimedia/common/state"
)

// ControlEOFKey is the key every replica binds its control queue to, so each report reaches all of them
const ControlEOFKey = "eof"

type SumConfig struct {
	Id            int
	MomHost       string
	MomPort       int
	WordsExchange string
	WordsQueue    string
	Top20Amount   int
	SumPrefix     string
	Parsers       int
	Top20Prefix   string
}

// partial is the state of a client
type partial struct {
	// batches sent to each top20 partition, counted on every successful send
	sentPartition map[int]uint32
	dirty         uint32
}

type Sum struct {
	id              int
	tracker         *stagesync.Tracker
	partialsStore   *state.ClientStore[map[int]uint32]
	aborted         *state.ExpiringSet
	inputExchange   middleware.Middleware
	controlExchange middleware.Middleware
	top20Exchange   middleware.Middleware
	top20Amount     int
	top20Prefix     string
	mu              sync.Mutex
	clientPartials  map[string]*partial
}

func NewSum(config SumConfig, inputExchange, controlExchange, top20Exchange middleware.Middleware) *Sum {
	dir := state.ResolveDir("sum_q4", config.Id)
	tracker, err := stagesync.NewPersistent(config.Id, config.Parsers, filepath.Join(dir, "tracker"), stagesync.DefaultFlushEvery)
	if err != nil {
		slog.Error("failed to load stagesync state, starting fresh", "err", err)
		tracker = stagesync.New(config.Id, config.Parsers)
	}
	partialsStore := state.NewClientStore[map[int]uint32](filepath.Join(dir, "partials"), state.EncodeMapIntUint32, state.DecodeMapIntUint32)
	clientPartials := make(map[string]*partial)
	if loaded, err := partialsStore.LoadAll(); err == nil {
		for cid, sp := range loaded {
			clientPartials[cid] = &partial{sentPartition: sp}
		}
		if len(clientPartials) > 0 {
			slog.Info("recovered sum_q4 partials from disk", "clients", len(clientPartials))
		}
	}
	aborted, err := state.NewExpiringSet(filepath.Join(dir, "aborted_clients.bin"), state.DefaultEntryTTL)
	if err != nil {
		aborted, _ = state.NewExpiringSet("", state.DefaultEntryTTL)
	}
	return &Sum{
		id:              config.Id,
		tracker:         tracker,
		partialsStore:   partialsStore,
		aborted:         aborted,
		inputExchange:   inputExchange,
		controlExchange: controlExchange,
		top20Exchange:   top20Exchange,
		top20Amount:     config.Top20Amount,
		top20Prefix:     config.Top20Prefix,
		clientPartials:  clientPartials,
	}
}

func (sum *Sum) Run() error {
	defer sum.closeAll()
	defer sum.flushState()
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
	if inner.MessageType(&msg) == inner.MsgClientAbort {
		clientId, err := inner.DeserializeClientAbort(&msg)
		if err != nil {
			slog.Error("While deserializing ClientAbort", "err", err)
			ack()
			return
		}
		if err := sum.abortClient(clientId); err != nil {
			slog.Error("While aborting client", "client", clientId, "err", err)
			nack()
			return
		}
		ack()
		return
	}

	clientId, origin, seqNum, items, isEOF, expected, err := inner.DeserializeWordsBatchWithSeq(&msg)
	if err != nil {
		slog.Error("While deserializing words batch", "client", clientId, "err", err)
		ack()
		return
	}
	if sum.aborted != nil && sum.aborted.Has(clientId) {
		ack()
		return
	}
	slog.Debug("batch received", "client", clientId, "origin", origin, "eof", isEOF, "articles", len(items))

	if isEOF {
		slog.Info("EOF received", "client", clientId, "expected", expected, "origin", origin)
		// each tokenizer replica sends its own EOF, so origin deduplicates redeliveries
		err = sum.act(clientId, sum.tracker.RecordUpstreamEOF(clientId, strconv.Itoa(origin), expected))
	} else {
		err = sum.handleDataMessage(clientId, seqNum, items)
	}
	if err != nil {
		slog.Error("While handling words batch", "client", clientId, "err", err)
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

	res := sum.tracker.HandleReport(clientId, stagesync.Report{ReplicaID: replicaId, Received: received, Eofs: eofs, Expected: expected})
	if err := sum.act(clientId, res); err != nil {
		slog.Error("While handling control message", "client", clientId, "err", err)
		nack()
		return
	}
	ack()
}

// act publishes the report broadcast and, when the tracker closed the client,
// this replica's EOF to every top20 partition.
func (sum *Sum) act(clientId string, res stagesync.Result) error {
	if res.Broadcast != nil {
		if err := sum.sendReport(clientId, res.Broadcast); err != nil {
			return fmt.Errorf("while sending report: %w", err)
		}
	}
	if !res.Closed {
		return nil
	}

	sum.mu.Lock()
	defer sum.mu.Unlock()

	p := sum.getPartial(clientId)
	slog.Info("client flushed", "client", clientId, "sent", p.sentPartition)
	if err := sum.sendEOFs(clientId, p); err != nil {
		return err
	}
	_ = sum.partialsStore.Drop(clientId)
	delete(sum.clientPartials, clientId)
	sum.tracker.Finish(clientId)
	return nil
}

func (sum *Sum) abortClient(clientId string) error {
	if sum.aborted != nil && !sum.aborted.Add(clientId) {
		return nil
	}
	slog.Info("aborting client in sum_q4", "client", clientId)
	sum.mu.Lock()
	delete(sum.clientPartials, clientId)
	_ = sum.partialsStore.Drop(clientId)
	sum.mu.Unlock()
	sum.tracker.Drop(clientId)

	abortMsg, err := inner.SerializeClientAbort(clientId)
	if err != nil {
		return err
	}
	for j := 1; j <= sum.top20Amount; j++ {
		key := fmt.Sprintf("%s_%d", sum.top20Prefix, j)
		if err := sum.top20Exchange.SendWithKey(*abortMsg, key); err != nil {
			return err
		}
	}
	return nil
}

// publishes the count to every replica (including this one)
func (sum *Sum) sendReport(clientId string, r *stagesync.Report) error {
	message, err := inner.SerializeStageEOF(clientId, r.ReplicaID, r.Received, r.Eofs, r.Expected)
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

func (sum *Sum) handleDataMessage(clientId string, seqNum uint32, items []inner.TokenizedArticle) error {
	if err := sum.sendCounts(clientId, seqNum, items); err != nil {
		return err
	}
	return sum.act(clientId, sum.tracker.RecordData(clientId))
}

// counts the words of the batch and sends them to their top20 partitions
func (sum *Sum) sendCounts(clientId string, seqNum uint32, items []inner.TokenizedArticle) error {
	sum.mu.Lock()
	defer sum.mu.Unlock()

	if sum.tracker.IsFinished(clientId) {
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
		msg, err := inner.SerializeSumQ4BatchWithSeq(clientId, sum.id, seqNum, items, false, 0)
		if err != nil {
			return err
		}
		if err := sum.top20Exchange.SendWithKey(*msg, sum.partitionKey(partition)); err != nil {
			return err
		}
		p.sentPartition[partition]++
	}
	p.dirty++
	if p.dirty >= stagesync.DefaultFlushEvery {
		_ = sum.partialsStore.Save(clientId, p.sentPartition)
		p.dirty = 0
	}
	return nil
}

func (sum *Sum) flushState() {
	sum.mu.Lock()
	for cid, p := range sum.clientPartials {
		if p.dirty == 0 {
			continue
		}
		if err := sum.partialsStore.Save(cid, p.sentPartition); err != nil {
			slog.Error("while saving sum_q4 partial", "client", cid, "err", err)
		}
		p.dirty = 0
	}
	sum.mu.Unlock()
	if err := sum.tracker.Flush(); err != nil {
		slog.Error("while flushing tracker state", "err", err)
	}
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
func (sum *Sum) getPartial(clientId string) *partial {
	p, ok := sum.clientPartials[clientId]
	if !ok {
		p = &partial{sentPartition: make(map[int]uint32)}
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
