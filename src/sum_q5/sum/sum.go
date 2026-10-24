package sum

import (
	"fmt"
	"hash/fnv"
	"log/slog"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/shutdown"
)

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
	sum int64
	n   int64
}

type Sum struct {
	id              int
	sumAmount       int
	joinerAmount    int
	joinerPrefix    string
	inputQueue      middleware.Middleware
	joinersExchange middleware.Middleware
	clientPartials  map[string]*partial
}

func NewSum(config SumConfig) (*Sum, error) {
	connSettings := middleware.ConnSettings{Hostname: config.MomHost, Port: config.MomPort}

	inputQueue, err := middleware.CreateQueueMiddleware(config.InputQueue, connSettings)
	if err != nil {
		return nil, err
	}

	joinersExchange, err := middleware.CreateExchangeMiddleware(config.JoinerPrefix, nil, connSettings)
	if err != nil {
		inputQueue.Close()
		return nil, err
	}

	return &Sum{
		id:              config.Id,
		sumAmount:       config.SumAmount,
		joinerAmount:    config.JoinerAmount,
		joinerPrefix:    config.JoinerPrefix,
		inputQueue:      inputQueue,
		joinersExchange: joinersExchange,
		clientPartials:  make(map[string]*partial),
	}, nil
}

func (sum *Sum) Run() error {
	defer sum.closeAll()
	shutdown.StopConsumingOnSignal(sum.inputQueue)
	return sum.inputQueue.StartConsuming(func(msg middleware.Message, ack, nack func()) {
		sum.handleMessage(msg, ack, nack)
	})
}

func (sum *Sum) handleMessage(msg middleware.Message, ack func(), nack func()) {
	defer ack()

	clientId, _, items, isEOF, err := inner.DeserializeCountWordsBatch(&msg)
	if err != nil {
		slog.Error("While deserializing count words batch", "err", err)
		return
	}

	sum.handleDataMessage(clientId, items)

	if isEOF {
		err = sum.handleEndOfRecordMessage(clientId)
		if err != nil {
			slog.Error("While handling EOF", "client", clientId, "err", err)
		}
	}
}

func (sum *Sum) handleEndOfRecordMessage(clientId string) error {
	slog.Info("Received EOF message", "client", clientId)

	err := sum.sendToJoiner(clientId)
	if err != nil {
		return err
	}

	delete(sum.clientPartials, clientId)
	return nil
}

func (sum *Sum) sendToJoiner(clientId string) error {
	p, ok := sum.clientPartials[clientId]
	if !ok {
		p = &partial{}
	}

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

func (sum *Sum) handleDataMessage(clientId string, items []inner.CountWordsPair) {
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

func (sum *Sum) closeAll() {
	middlewares := append([]middleware.Middleware{sum.inputQueue}, sum.joinersExchange)

	for _, m := range middlewares {
		err := m.Close()
		if err != nil {
			slog.Error("Closing sum middleware", "err", err)
		}
	}
}
