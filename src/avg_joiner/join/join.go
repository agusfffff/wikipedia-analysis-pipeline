package join

import (
	"fmt"
	"log/slog"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/shutdown"
)

// promedioKey is the routing key every FilterQ5 replica binds to, so each one gets the average
const promedioKey = "promedio"

type JoinConfig struct {
	// Id goes from 1 to the amount of joiners: this joiner reads partition Id-1 of the joiners
	// exchange, the one sum sends with hash(client) mod amount
	Id               int
	MomHost          string
	MomPort          int
	JoinerPrefix     string
	PromedioExchange string
	// ExpectedPartials is the amount of sum replicas: each one sends one partial per client
	ExpectedPartials int
}

type partial struct {
	sum      int64
	n        int64
	received int
}

type Join struct {
	inputExchange    middleware.Middleware
	promedioExchange middleware.Middleware
	expectedPartials int
	clientPartials   map[string]*partial
}

func NewJoin(config JoinConfig) (*Join, error) {
	connSettings := middleware.ConnSettings{Hostname: config.MomHost, Port: config.MomPort}

	partitionKey := fmt.Sprintf("%s_%d", config.JoinerPrefix, config.Id-1)
	inputExchange, err := middleware.CreateExchangeMiddleware(config.JoinerPrefix, []string{partitionKey}, connSettings)
	if err != nil {
		return nil, err
	}

	promedioExchange, err := middleware.CreateExchangeMiddleware(config.PromedioExchange, nil, connSettings)
	if err != nil {
		inputExchange.Close()
		return nil, err
	}

	return &Join{
		inputExchange:    inputExchange,
		promedioExchange: promedioExchange,
		expectedPartials: config.ExpectedPartials,
		clientPartials:   make(map[string]*partial),
	}, nil
}

func (join *Join) Run() error {
	defer join.closeAll()
	shutdown.StopConsumingOnSignal(join.inputExchange)
	return join.inputExchange.StartConsuming(func(msg middleware.Message, ack, nack func()) {
		join.handleMessage(msg, ack, nack)
	})
}

func (join *Join) handleMessage(msg middleware.Message, ack func(), nack func()) {
	defer ack()

	clientId, _, sum, n, _, err := inner.DeserializeSumQ5Partial(&msg)
	if err != nil {
		slog.Error("While deserializing sum partial", "err", err)
		return
	}

	join.addPartial(clientId, sum, n)

	if !join.partialsComplete(clientId) {
		return
	}

	if err := join.sendAverage(clientId); err != nil {
		slog.Error("While sending average", "client", clientId, "err", err)
	}

}

func (join *Join) addPartial(clientId string, sum int64, n int64) {
	p, ok := join.clientPartials[clientId]
	if !ok {
		p = &partial{}
		join.clientPartials[clientId] = p
	}

	p.sum += sum
	p.n += n
	p.received++
}

// partialsComplete is true when every sum replica sent its partial: each one sends one per client
func (join *Join) partialsComplete(clientId string) bool {
	return join.clientPartials[clientId].received == join.expectedPartials
}

func (join *Join) sendAverage(clientId string) error {
	p := join.clientPartials[clientId]
	average := float64(p.sum) / float64(p.n)

	message, err := inner.SerializeAverageBroadcast(clientId, average)
	if err != nil {
		return err
	}

	if err := join.promedioExchange.SendWithKey(*message, promedioKey); err != nil {
		return err
	}

	delete(join.clientPartials, clientId)
	return nil
}

func (join *Join) closeAll() {
	middlewares := []middleware.Middleware{join.inputExchange, join.promedioExchange}

	for _, m := range middlewares {
		err := m.Close()
		if err != nil {
			slog.Error("Closing middleware", "err", err)
		}
	}
}
