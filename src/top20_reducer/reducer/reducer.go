package join

import (
	"log/slog"
	"slices"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/model"
	"tp-wikimedia/common/shutdown"
)

type ReducerConfig struct {
	Id            int
	MomHost       string
	MomPort       int
	ReducerPrefix string
	Top20Exchange string
	SumAmount     int
	JoinPrefix    string
	JoinAmount    int
}

type partial struct {
	wordsCount  map[string]uint32
	received    int
	replicasEof map[int]uint32
}

type Reducer struct {
	id             int
	inputExchange  middleware.Middleware
	joinExchange   middleware.Middleware
	joinPrefix     string
	joinAmount     int
	sumAmount      int
	clientPartials map[string]*partial
}

func NewReducer(config ReducerConfig, inputExchange, joinExchange middleware.Middleware) *Reducer {
	return &Reducer{
		id:             config.Id,
		inputExchange:  inputExchange,
		joinExchange:   joinExchange,
		joinPrefix:     config.JoinPrefix,
		joinAmount:     config.JoinAmount,
		sumAmount:      config.SumAmount,
		clientPartials: make(map[string]*partial),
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
		err = reducer.handleEndOfRecordMessage(clientId, replicaId, expected)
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

func (reducer *Reducer) handleEndOfRecordMessage(clientId string, replicaId int, expected uint32) error {
	p, ok := reducer.clientPartials[clientId]
	if !ok {
		p = &partial{wordsCount: make(map[string]uint32), replicasEof: make(map[int]uint32)}
		reducer.clientPartials[clientId] = p
	}
	p.replicasEof[replicaId] = expected

	if len(p.replicasEof) < reducer.sumAmount {
		slog.Debug("waiting for more replicas", "client", clientId, "replicas", len(p.replicasEof), "expected", reducer.sumAmount)
		return nil
	}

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

	err = reducer.joinExchange.Send(*msg)
	if err != nil {
		return err
	}
	return nil
}

func isSmaller(a model.Q4Result, bWord string, bCount uint32) bool {
	if a.Count != bCount {
		return a.Count > bCount
	}
	return a.Word < bWord
}

func (reducer *Reducer) handleDataMessage(clientId string, wordPair []inner.WordCountPair) error {
	reducer.addPartial(clientId, wordPair)
	return nil
}

func (reducer *Reducer) addPartial(clientId string, wordPair []inner.WordCountPair) {
	p, ok := reducer.clientPartials[clientId]
	if !ok {
		p = &partial{wordsCount: make(map[string]uint32), replicasEof: make(map[int]uint32)}
		reducer.clientPartials[clientId] = p
	}

	for _, pair := range wordPair {
		p.wordsCount[pair.Word] += pair.Count
	}
	p.received++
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
