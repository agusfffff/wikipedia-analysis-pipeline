package join

import (
	"fmt"
	"hash/fnv"
	"log/slog"
	"path/filepath"
	"slices"
	"strconv"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/model"
	"tp-wikimedia/common/shutdown"
	"tp-wikimedia/common/stagesync"
	"tp-wikimedia/common/state"
)

type ReducerConfig struct {
	Id            int
	MomHost       string
	MomPort       int
	ReducerPrefix string
	SumAmount     int
	JoinPrefix    string
	JoinAmount    int
}

type partial struct {
	wordsCount map[string]uint32
	dirty      uint32
}

type Reducer struct {
	id             int
	tracker        *stagesync.Tracker
	partialsStore  *state.ClientStore[map[string]uint32]
	aborted        *state.ExpiringSet
	inputExchange  middleware.Middleware
	joinExchange   middleware.Middleware
	joinPrefix     string
	joinAmount     int
	clientPartials map[string]*partial
}

func NewReducer(config ReducerConfig, inputExchange, joinExchange middleware.Middleware) *Reducer {
	dir := state.ResolveDir("top20_reducer", config.Id)
	tracker, err := stagesync.NewPersistent(config.Id, config.SumAmount, filepath.Join(dir, "tracker"), stagesync.DefaultFlushEvery)
	if err != nil {
		slog.Error("failed to load stagesync state, starting fresh", "err", err)
		tracker = stagesync.New(config.Id, config.SumAmount)
	}
	partialsStore := state.NewClientStore[map[string]uint32](filepath.Join(dir, "partials"), state.EncodeMapStringUint32, state.DecodeMapStringUint32)
	clientPartials := make(map[string]*partial)
	if loaded, err := partialsStore.LoadAll(); err == nil {
		for cid, wc := range loaded {
			clientPartials[cid] = &partial{wordsCount: wc}
		}
		if len(clientPartials) > 0 {
			slog.Info("recovered top20_reducer partials from disk", "clients", len(clientPartials))
		}
	}
	aborted, err := state.NewExpiringSet(filepath.Join(dir, "aborted_clients.bin"), state.DefaultEntryTTL)
	if err != nil {
		aborted, _ = state.NewExpiringSet("", state.DefaultEntryTTL)
	}
	return &Reducer{
		id:             config.Id,
		tracker:        tracker,
		partialsStore:  partialsStore,
		aborted:        aborted,
		inputExchange:  inputExchange,
		joinExchange:   joinExchange,
		joinPrefix:     config.JoinPrefix,
		joinAmount:     config.JoinAmount,
		clientPartials: clientPartials,
	}
}

func (reducer *Reducer) Run() error {
	defer reducer.closeAll()
	defer reducer.flushState()
	shutdown.StopConsumingOnSignal(reducer.inputExchange)
	return reducer.inputExchange.StartConsuming(func(msg middleware.Message, ack, nack func()) {
		reducer.handleMessage(msg, ack, nack)
	})
}

func (reducer *Reducer) handleMessage(msg middleware.Message, ack func(), nack func()) {
	if inner.MessageType(&msg) == inner.MsgClientAbort {
		clientId, err := inner.DeserializeClientAbort(&msg)
		if err != nil {
			slog.Error("While deserializing ClientAbort", "err", err)
			ack()
			return
		}
		if err := reducer.abortClient(clientId); err != nil {
			slog.Error("While aborting client", "client", clientId, "err", err)
			nack()
			return
		}
		ack()
		return
	}

	clientId, replicaId, wordPair, isEOF, expected, err := inner.DeserializeSumQ4Batch(&msg)
	if err != nil {
		slog.Error("While deserializing sum q4 batch", "err", err)
		ack()
		return
	}
	if reducer.aborted != nil && reducer.aborted.Has(clientId) {
		ack()
		return
	}
	slog.Debug("batch received", "client", clientId, "origin", replicaId, "wordPair", wordPair)

	if isEOF {
		// each sum replica sends its own EOF, so its id deduplicates redeliveries
		err = reducer.closeIfDone(clientId, reducer.tracker.RecordUpstreamEOF(clientId, strconv.Itoa(replicaId), expected))
	} else {
		err = reducer.handleDataMessage(clientId, wordPair)
	}
	if err != nil {
		slog.Error("While handling sum q4 batch", "client", clientId, "err", err)
		nack()
		return
	}
	ack()
}

// this partition has a single reducer, so its own report is the only one:
// merging it tells if every sum EOF and every batch they announced arrived
func (reducer *Reducer) closeIfDone(clientId string, res stagesync.Result) error {
	if res.Broadcast == nil {
		return nil
	}
	own := *res.Broadcast
	if !reducer.tracker.HandleReport(clientId, own).Closed {
		slog.Debug("waiting for more data", "client", clientId, "report", own)
		return nil
	}

	if err := reducer.sendTop20(clientId, reducer.getPartial(clientId)); err != nil {
		return err
	}
	slog.Info("client flushed", "client", clientId)
	_ = reducer.partialsStore.Drop(clientId)
	delete(reducer.clientPartials, clientId)
	reducer.tracker.Finish(clientId)
	return nil
}

func (reducer *Reducer) abortClient(clientId string) error {
	if reducer.aborted != nil && !reducer.aborted.Add(clientId) {
		return nil
	}
	slog.Info("aborting client in top20_reducer", "client", clientId)
	delete(reducer.clientPartials, clientId)
	_ = reducer.partialsStore.Drop(clientId)
	reducer.tracker.Drop(clientId)

	abortMsg, err := inner.SerializeClientAbort(clientId)
	if err != nil {
		return err
	}
	for j := 1; j <= reducer.joinAmount; j++ {
		key := fmt.Sprintf("%s_%d", reducer.joinPrefix, j)
		if err := reducer.joinExchange.SendWithKey(*abortMsg, key); err != nil {
			return err
		}
	}
	return nil
}

func (reducer *Reducer) sendTop20(clientId string, p *partial) error {
	const topSize = 20
	words := p.wordsCount
	top := make([]model.Q4Result, 0, topSize+1)
	for word, count := range words {
		if len(top) == topSize && isSmaller(top[topSize-1], word, count) {
			continue
		}
		i := slices.IndexFunc(top, func(e model.Q4Result) bool { return !isSmaller(e, word, count) })
		if i == -1 {
			i = len(top)
		}

		top = slices.Insert(top, i, model.Q4Result{Word: word, Count: count})

		if len(top) > topSize {
			top = top[:topSize]
		}
	}

	msg, err := inner.SerializeTop20LocalBatch(clientId, reducer.id, top, true)
	if err != nil {
		return err
	}

	return reducer.joinExchange.SendWithKey(*msg, reducer.joinKey(clientId))
}

// routing client with hash: join ids go from 1 to joinAmount so
// each join listens to the key with its own id
func (reducer *Reducer) joinKey(clientId string) string {
	h := fnv.New32a()
	h.Write([]byte(clientId))
	return fmt.Sprintf("%s_%d", reducer.joinPrefix, h.Sum32()%uint32(reducer.joinAmount)+1)
}

func isSmaller(a model.Q4Result, bWord string, bCount uint32) bool {
	if a.Count != bCount {
		return a.Count > bCount
	}
	return a.Word < bWord
}

func (reducer *Reducer) handleDataMessage(clientId string, wordPair []inner.WordCountPair) error {
	if reducer.tracker.IsFinished(clientId) {
		slog.Warn("Data for an already finished client", "client", clientId)
		return nil
	}

	p := reducer.getPartial(clientId)
	for _, pair := range wordPair {
		p.wordsCount[pair.Word] += pair.Count
	}
	p.dirty++
	if p.dirty >= stagesync.DefaultFlushEvery {
		_ = reducer.partialsStore.Save(clientId, p.wordsCount)
		p.dirty = 0
	}
	return reducer.closeIfDone(clientId, reducer.tracker.RecordData(clientId))
}

func (reducer *Reducer) flushState() {
	for cid, p := range reducer.clientPartials {
		if p.dirty == 0 {
			continue
		}
		if err := reducer.partialsStore.Save(cid, p.wordsCount); err != nil {
			slog.Error("while saving top20_reducer partial", "client", cid, "err", err)
		}
		p.dirty = 0
	}
	if err := reducer.tracker.Flush(); err != nil {
		slog.Error("while flushing tracker state", "err", err)
	}
}

func (reducer *Reducer) getPartial(clientId string) *partial {
	p, ok := reducer.clientPartials[clientId]
	if !ok {
		p = &partial{wordsCount: make(map[string]uint32)}
		reducer.clientPartials[clientId] = p
	}
	return p
}

func (reducer *Reducer) closeAll() {
	middlewares := []middleware.Middleware{reducer.inputExchange, reducer.joinExchange}

	for _, m := range middlewares {
		err := m.Close()
		if err != nil {
			slog.Error("Closing middleware", "err", err)
		}
	}
}
