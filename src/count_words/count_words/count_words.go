package count_words

import (
	"fmt"
	"log/slog"
	"path/filepath"
	"strconv"
	"sync"

	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/model"
	"tp-wikimedia/common/shutdown"
	"tp-wikimedia/common/stagesync"
	"tp-wikimedia/common/state"
)

// ControlEOFKey is the key every replica binds its control queue to, so each report reaches all of them
const ControlEOFKey = "eof"

type CountWordsConfig struct {
	Id               int
	MomHost          string
	MomPort          int
	WordsExchange    string
	WordsQueue       string
	Queue2020        string
	Queue2021        string
	CountWordsPrefix string
	Parsers          int
	SumQ5Quantity    int
	FilterQ5Quantity int
}

type persistedCount struct {
	Sent2020 uint32
	Sent2021 uint32
}

func encodePersistedCount(w *state.Writer, p persistedCount) {
	w.WriteUint32(p.Sent2020)
	w.WriteUint32(p.Sent2021)
}

func decodePersistedCount(r *state.Reader) persistedCount {
	return persistedCount{
		Sent2020: r.ReadUint32(),
		Sent2021: r.ReadUint32(),
	}
}

// partial is the state of a client
type partial struct {
	sent2020 uint32
	sent2021 uint32
	dirty    uint32
}

type CountWords struct {
	id               int
	parsers          int
	sumQ5Quantity    int
	filterQ5Quantity int
	inputExchange    middleware.Middleware
	controlExchange  middleware.Middleware
	queue2020        middleware.Middleware
	queue2021        middleware.Middleware
	mu               sync.Mutex
	tracker          *stagesync.Tracker
	partialsStore    *state.ClientStore[persistedCount]
	aborted          *state.ExpiringSet
	clientPartials   map[string]*partial
}

func NewCountWords(config CountWordsConfig, inputExchange, controlExchange, queue2020, queue2021 middleware.Middleware) *CountWords {
	sumQ5Qty := config.SumQ5Quantity
	if sumQ5Qty <= 0 {
		sumQ5Qty = 1
	}
	filterQ5Qty := config.FilterQ5Quantity
	if filterQ5Qty <= 0 {
		filterQ5Qty = 1
	}
	dir := state.ResolveDir("count_words", config.Id)
	tracker, err := stagesync.NewPersistent(config.Id, config.Parsers, filepath.Join(dir, "tracker"), stagesync.DefaultFlushEvery)
	if err != nil {
		slog.Error("failed to load stagesync state, starting fresh", "err", err)
		tracker = stagesync.New(config.Id, config.Parsers)
	}
	partialsStore := state.NewClientStore[persistedCount](filepath.Join(dir, "partials"), encodePersistedCount, decodePersistedCount)
	clientPartials := make(map[string]*partial)
	if loaded, err := partialsStore.LoadAll(); err == nil {
		for cid, snap := range loaded {
			clientPartials[cid] = &partial{
				sent2020: snap.Sent2020,
				sent2021: snap.Sent2021,
			}
		}
		if len(clientPartials) > 0 {
			slog.Info("recovered count_words partials from disk", "clients", len(clientPartials))
		}
	}
	aborted, err := state.NewExpiringSet(filepath.Join(dir, "aborted_clients.bin"), state.DefaultEntryTTL)
	if err != nil {
		aborted, _ = state.NewExpiringSet("", state.DefaultEntryTTL)
	}
	return &CountWords{
		id:               config.Id,
		parsers:          config.Parsers,
		sumQ5Quantity:    sumQ5Qty,
		filterQ5Quantity: filterQ5Qty,
		inputExchange:    inputExchange,
		controlExchange:  controlExchange,
		queue2020:        queue2020,
		queue2021:        queue2021,
		tracker:          tracker,
		partialsStore:    partialsStore,
		aborted:          aborted,
		clientPartials:   clientPartials,
	}
}

func (countwords *CountWords) Run() error {
	defer countwords.closeAll()
	defer countwords.flushState()
	shutdown.StopConsumingOnSignal(countwords.inputExchange)
	shutdown.StopConsumingOnSignal(countwords.controlExchange)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		err := countwords.controlExchange.StartConsuming(func(msg middleware.Message, ack, nack func()) {
			countwords.handleControlMessage(msg, ack, nack)
		})
		if err != nil {
			slog.Error("While consuming control exchange", "err", err)
		}
	}()

	err := countwords.inputExchange.StartConsuming(func(msg middleware.Message, ack, nack func()) {
		countwords.handleMessage(msg, ack, nack)
	})

	if stopErr := countwords.controlExchange.StopConsuming(); stopErr != nil {
		slog.Error("While stopping control consumer", "err", stopErr)
	}
	wg.Wait()
	return err
}

func (countwords *CountWords) handleMessage(msg middleware.Message, ack func(), nack func()) {
	if inner.MessageType(&msg) == inner.MsgClientAbort {
		clientId, err := inner.DeserializeClientAbort(&msg)
		if err != nil {
			slog.Error("While deserializing ClientAbort", "err", err)
			ack()
			return
		}
		if err := countwords.abortClient(clientId); err != nil {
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
	if countwords.aborted != nil && countwords.aborted.Has(clientId) {
		ack()
		return
	}
	slog.Debug("batch received", "client", clientId, "origin", origin, "eof", isEOF, "articles", len(items))

	if isEOF {
		slog.Info("EOF received", "client", clientId, "expected", expected, "origin", origin)
		// each Tokenizer replica sends its own EOF, so origin deduplicates redeliveries
		res := countwords.tracker.RecordUpstreamEOF(clientId, strconv.Itoa(origin), expected)
		err = countwords.act(clientId, res)
	} else {
		err = countwords.handleDataMessage(clientId, seqNum, items)
		if err == nil {
			res := countwords.tracker.RecordData(clientId)
			err = countwords.act(clientId, res)
		}
	}
	if err != nil {
		slog.Error("While handling count words batch", "client", clientId, "err", err)
		nack()
		return
	}
	ack()
}

// handle the reports that every replica publishes with its received count
func (countwords *CountWords) handleControlMessage(msg middleware.Message, ack func(), nack func()) {
	clientId, replicaId, received, eofs, expected, err := inner.DeserializeStageEOF(&msg)
	if err != nil {
		slog.Error("While deserializing eof", "client", clientId, "err", err)
		ack()
		return
	}
	slog.Debug("report received", "client", clientId, "origin", replicaId, "received", received, "eofs", eofs, "expected", expected)

	res := countwords.tracker.HandleReport(clientId, stagesync.Report{ReplicaID: replicaId, Received: received, Eofs: eofs, Expected: expected})
	if err := countwords.act(clientId, res); err != nil {
		slog.Error("While handling control message", "err", err)
		nack()
		return
	}
	ack()
}

// act publishes the report broadcast and, when the tracker closed the client,
// this replica's EOFs to both queues with its batch counts.
func (countwords *CountWords) act(clientId string, res stagesync.Result) error {
	if res.Broadcast != nil {
		if err := countwords.sendReport(clientId, res.Broadcast); err != nil {
			return fmt.Errorf("while sending report: %w", err)
		}
	}
	if !res.Closed {
		return nil
	}

	countwords.mu.Lock()
	p := countwords.getPartial(clientId)
	slog.Info("client flushed", "client", clientId, "sent2020", p.sent2020, "sent2021", p.sent2021)
	sent2020, sent2021 := p.sent2020, p.sent2021
	countwords.mu.Unlock()

	if err := countwords.sendEOFs(clientId, sent2020, sent2021); err != nil {
		return err
	}

	countwords.mu.Lock()
	_ = countwords.partialsStore.Drop(clientId)
	delete(countwords.clientPartials, clientId)
	countwords.mu.Unlock()
	countwords.tracker.Finish(clientId)
	return nil
}

func (countwords *CountWords) abortClient(clientId string) error {
	if countwords.aborted != nil && !countwords.aborted.Add(clientId) {
		return nil
	}
	slog.Info("aborting client in count_words", "client", clientId)

	countwords.mu.Lock()
	delete(countwords.clientPartials, clientId)
	_ = countwords.partialsStore.Drop(clientId)
	countwords.mu.Unlock()
	countwords.tracker.Drop(clientId)

	abortMsg, err := inner.SerializeClientAbort(clientId)
	if err != nil {
		return err
	}
	for r := 1; r <= countwords.sumQ5Quantity; r++ {
		if err := countwords.queue2020.SendWithKey(*abortMsg, strconv.Itoa(r)); err != nil {
			return err
		}
	}
	return nil
}

// publishes the count to every replica (including this one)
func (countwords *CountWords) sendReport(clientId string, r *stagesync.Report) error {
	message, err := inner.SerializeStageEOF(clientId, r.ReplicaID, r.Received, r.Eofs, r.Expected)
	if err != nil {
		return err
	}

	return countwords.controlExchange.SendWithKey(*message, ControlEOFKey)
}

// sends the EOF of this replica to both queues with the number of batches sent to each one
func (countwords *CountWords) sendEOFs(clientId string, sent2020, sent2021 uint32) error {
	msg, err := inner.SerializeCountWordsSum(clientId, countwords.id, 0, 0, true, sent2020)
	if err != nil {
		return err
	}
	if err := countwords.queue2020.SendWithKey(*msg, "1"); err != nil {
		return err
	}

	msg, err = inner.SerializeCountWordsBatch(clientId, countwords.id, "2021", nil, true, sent2021)
	if err != nil {
		return err
	}
	return countwords.queue2021.SendWithKey(*msg, "1")
}

func (countwords *CountWords) handleDataMessage(clientId string, seqNum uint32, items []inner.TokenizedArticle) error {
	countwords.mu.Lock()
	defer countwords.mu.Unlock()

	if countwords.tracker.IsFinished(clientId) {
		slog.Warn("Data for an already finished client", "client", clientId)
		return nil
	}

	p := countwords.getPartial(clientId)

	var sum2020 uint64
	var cant2020 uint64
	var items2021 []inner.CountWordsPair
	for _, item := range items {
		words := item.Words
		cant_words := uint32(len(words))
		period, ok := model.YearOf(item.DateModified)
		if !ok {
			slog.Warn("Skipping article with invalid date", "client", clientId, "url", item.URL, "date", item.DateModified)
			continue
		}
		if period <= 2020 {
			sum2020 = sum2020 + uint64(cant_words)
			cant2020 = cant2020 + 1
		} else {
			pair := inner.CountWordsPair{URL: item.URL, WordCount: cant_words}
			items2021 = append(items2021, pair)
		}
	}

	if cant2020 > 0 {
		msg, err := inner.SerializeCountWordsSumWithSeq(clientId, countwords.id, seqNum, int64(sum2020), int64(cant2020), false, 0)
		if err != nil {
			return err
		}
		target := 1
		if seqNum > 0 && countwords.sumQ5Quantity > 1 {
			target = int((seqNum-1)%uint32(countwords.sumQ5Quantity)) + 1
		}
		if err := countwords.queue2020.SendWithKey(*msg, strconv.Itoa(target)); err != nil {
			return err
		}
		p.sent2020++
	}

	if len(items2021) > 0 {
		msg, err := inner.SerializeCountWordsBatchWithSeq(clientId, countwords.id, seqNum, "2021", items2021, false, 0)
		if err != nil {
			return err
		}
		target := 1
		if seqNum > 0 && countwords.filterQ5Quantity > 1 {
			target = int((seqNum-1)%uint32(countwords.filterQ5Quantity)) + 1
		}
		if err := countwords.queue2021.SendWithKey(*msg, strconv.Itoa(target)); err != nil {
			return err
		}
		p.sent2021++
	}
	p.dirty++
	if p.dirty >= stagesync.DefaultFlushEvery {
		_ = countwords.partialsStore.Save(clientId, persistedCount{Sent2020: p.sent2020, Sent2021: p.sent2021})
		p.dirty = 0
	}

	return nil
}

func (countwords *CountWords) flushState() {
	countwords.mu.Lock()
	for cid, p := range countwords.clientPartials {
		if p.dirty == 0 {
			continue
		}
		if err := countwords.partialsStore.Save(cid, persistedCount{Sent2020: p.sent2020, Sent2021: p.sent2021}); err != nil {
			slog.Error("while saving count_words partial", "client", cid, "err", err)
		}
		p.dirty = 0
	}
	countwords.mu.Unlock()
	if err := countwords.tracker.Flush(); err != nil {
		slog.Error("while flushing tracker state", "err", err)
	}
}

// must be called with mu held
func (countwords *CountWords) getPartial(clientId string) *partial {
	p, ok := countwords.clientPartials[clientId]
	if !ok {
		p = &partial{}
		countwords.clientPartials[clientId] = p
	}
	return p
}

func (countwords *CountWords) closeAll() {
	middlewares := []middleware.Middleware{countwords.inputExchange, countwords.controlExchange, countwords.queue2020, countwords.queue2021}

	for _, m := range middlewares {
		err := m.Close()
		if err != nil {
			slog.Error("Closing countwords middleware", "err", err)
		}
	}
}
