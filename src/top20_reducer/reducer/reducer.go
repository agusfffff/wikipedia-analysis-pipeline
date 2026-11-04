package join

import (
	"fmt"
	"hash/fnv"
	"log/slog"
	"slices"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/model"
	"tp-wikimedia/common/shutdown"
	"tp-wikimedia/common/stageeof"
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
	eof        stageeof.Client
}

type Reducer struct {
	id              int
	inputExchange   middleware.Middleware
	joinExchange    middleware.Middleware
	joinPrefix      string
	joinAmount      int
	sumAmount       int
	clientPartials  map[string]*partial
	finishedClients map[string]struct{}
}

func NewReducer(config ReducerConfig, inputExchange, joinExchange middleware.Middleware) *Reducer {
	return &Reducer{
		id:              config.Id,
		inputExchange:   inputExchange,
		joinExchange:    joinExchange,
		joinPrefix:      config.JoinPrefix,
		joinAmount:      config.JoinAmount,
		sumAmount:       config.SumAmount,
		clientPartials:  make(map[string]*partial),
		finishedClients: make(map[string]struct{}),
	}
}

func (reducer *Reducer) Run() error {
	defer reducer.closeAll()
	shutdown.StopConsumingOnSignal(reducer.inputExchange)
	return reducer.inputExchange.StartConsuming(func(msg middleware.Message, ack, nack func()) {
		reducer.handleMessage(msg, ack, nack)
	})
}

func (reducer *Reducer) handleMessage(msg middleware.Message, ack func(), nack func()) {
	clientId, replicaId, wordPair, isEOF, expected, err := inner.DeserializeSumQ4Batch(&msg)
	if err != nil {
		slog.Error("While deserializing sum q4 batch", "err", err)
		ack()
		return
	}
	slog.Debug("batch received", "client", clientId, "origin", replicaId, "wordPair", wordPair)

	if isEOF {
		err = reducer.handleEndOfRecordMessage(clientId, expected)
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

// each sum replica sends its own EOF with the batches it sent to this partition
func (reducer *Reducer) handleEndOfRecordMessage(clientId string, expected uint32) error {
	if reducer.isFinished(clientId) {
		slog.Warn("EOF for an already finished client", "client", clientId)
		return nil
	}

	p := reducer.getPartial(clientId)
	return reducer.closeIfDone(clientId, p, p.eof.EOF(expected))
}

// merge its own report -> if every sum EOF and every batch they announced arrived
func (reducer *Reducer) closeIfDone(clientId string, p *partial, next stageeof.Client) error {
	next, _, done := next.Merge(reducer.id, next.Report())
	if !done {
		slog.Debug("waiting for more data", "client", clientId, "report", next.Report(), "expected", reducer.sumAmount)
		p.eof = next
		return nil
	}

	if err := reducer.sendTop20(clientId, p); err != nil {
		return err
	}
	slog.Info("client flushed", "client", clientId, "report", next.Report())
	delete(reducer.clientPartials, clientId)
	reducer.finishedClients[clientId] = struct{}{}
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
	if reducer.isFinished(clientId) {
		slog.Warn("Data for an already finished client", "client", clientId)
		return nil
	}

	p := reducer.getPartial(clientId)
	for _, pair := range wordPair {
		p.wordsCount[pair.Word] += pair.Count
	}
	next, _ := p.eof.Received()
	return reducer.closeIfDone(clientId, p, next)
}

func (reducer *Reducer) isFinished(clientId string) bool {
	_, ok := reducer.finishedClients[clientId]
	return ok
}

func (reducer *Reducer) getPartial(clientId string) *partial {
	p, ok := reducer.clientPartials[clientId]
	if !ok {
		p = &partial{wordsCount: make(map[string]uint32), eof: stageeof.New(reducer.sumAmount)}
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
