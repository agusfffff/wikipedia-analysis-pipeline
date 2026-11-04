package join

import (
	"bytes"
	"log/slog"
	"slices"
	"tp-wikimedia/common/messageprotocol/external"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/model"
	"tp-wikimedia/common/shutdown"
)

type JoinConfig struct {
	Id             int
	MomHost        string
	MomPort        int
	JoinPrefix     string
	SinkExchange   string
	ReducersAmount int
}

type partial struct {
	wordsCount map[string]uint32
	replicates []int
}

type Join struct {
	inputExchange   middleware.Middleware
	sinkExchange    middleware.Middleware
	reducersAmount  int
	clientPartials  map[string]*partial
	finishedClients map[string]struct{}
}

func NewJoin(config JoinConfig, inputExchange, sinkExchange middleware.Middleware) *Join {
	return &Join{
		inputExchange:   inputExchange,
		sinkExchange:    sinkExchange,
		reducersAmount:  config.ReducersAmount,
		clientPartials:  make(map[string]*partial),
		finishedClients: make(map[string]struct{}),
	}
}

func (join *Join) Run() error {
	defer join.closeAll()
	shutdown.StopConsumingOnSignal(join.inputExchange)
	return join.inputExchange.StartConsuming(func(msg middleware.Message, ack, nack func()) {
		join.handleMessage(msg, ack, nack)
	})
}

func (join *Join) isFinished(clientId string) bool {
	_, ok := join.finishedClients[clientId]
	return ok
}

func (join *Join) handleMessage(msg middleware.Message, ack func(), nack func()) {
	clientId, replicaId, wordsCount, isEof, err := inner.DeserializeTop20LocalBatch(&msg)
	if err != nil {
		slog.Error("While deserializing sum partial", "err", err)
		ack()
		return
	}
	slog.Debug("partial received", "client", clientId, "origin", replicaId, "wordsCount", wordsCount, "isEof", isEof)

	if join.isFinished(clientId) {
		slog.Warn("Data for an already finished client", "client", clientId)
		ack()
		return
	}
	p := join.getPartial(clientId, replicaId, wordsCount)

	if err := join.closeIfDone(clientId, p); err != nil {
		slog.Error("While closing client", "client", clientId, "err", err)
		nack()
		return
	}

	ack()
}

func (join *Join) getPartial(clientId string, replicaId int, wordsCount []model.Q4Result) *partial {
	p, ok := join.clientPartials[clientId]
	if !ok {
		p = &partial{wordsCount: make(map[string]uint32)}
		join.clientPartials[clientId] = p
	}

	if !slices.Contains(p.replicates, replicaId) {
		p.replicates = append(p.replicates, replicaId)
		for _, wc := range wordsCount {
			p.wordsCount[wc.Word] = wc.Count
		}
	}
	return p
}

func (join *Join) closeIfDone(clientId string, p *partial) error {
	if len(p.replicates) < join.reducersAmount {
		return nil
	}

	if err := join.sendTop20(clientId, p); err != nil {
		return err
	}
	slog.Info("client flushed", "client", clientId)
	delete(join.clientPartials, clientId)
	join.finishedClients[clientId] = struct{}{}
	return nil
}

func (join *Join) sendTop20(clientId string, p *partial) error {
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

	var payload bytes.Buffer
	for _, item := range top {
		if err := external.WriteResultQ4(&payload, &item); err != nil {
			return err
		}
	}

	msg, err := inner.SerializeQueryResult(clientId, model.Query4, false, payload.String())
	if err != nil {
		return err
	}

	return join.sinkExchange.Send(*msg)
}

func isSmaller(a model.Q4Result, bWord string, bCount uint32) bool {
	if a.Count != bCount {
		return a.Count > bCount
	}
	return a.Word < bWord
}

func (join *Join) closeAll() {
	middlewares := []middleware.Middleware{join.inputExchange, join.sinkExchange}

	for _, m := range middlewares {
		err := m.Close()
		if err != nil {
			slog.Error("Closing middleware", "err", err)
		}
	}
}
