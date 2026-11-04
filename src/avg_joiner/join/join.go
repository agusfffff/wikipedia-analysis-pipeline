package join

import (
	"log/slog"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/shutdown"
)

// promedioKey is the routing key every FilterQ5 replica binds to, so each one gets the average
const promedioKey = "promedio"

type JoinConfig struct {
	Id               int
	MomHost          string
	MomPort          int
	JoinPrefix       string
	PromedioExchange string
	SumQuantity      int
}

type partial struct {
	sum      int64
	n        int64
	replicas map[int]struct{}
}

type Join struct {
	inputExchange   middleware.Middleware
	filtersExchange middleware.Middleware
	sumQuantity     int
	clientPartials  map[string]*partial
}

func NewJoin(config JoinConfig, inputExchange, filtersExchange middleware.Middleware) *Join {
	return &Join{
		inputExchange:   inputExchange,
		filtersExchange: filtersExchange,
		sumQuantity:     config.SumQuantity,
		clientPartials:  make(map[string]*partial),
	}
}

func (join *Join) Run() error {
	defer join.closeAll()
	shutdown.StopConsumingOnSignal(join.inputExchange)
	return join.inputExchange.StartConsuming(func(msg middleware.Message, ack, nack func()) {
		join.handleMessage(msg, ack, nack)
	})
}

func (join *Join) handleMessage(msg middleware.Message, ack func(), nack func()) {
	clientId, replicaId, sum, n, err := inner.DeserializeSumQ5Partial(&msg)
	if err != nil {
		slog.Error("While deserializing sum partial", "err", err)
		ack()
		return
	}
	slog.Debug("partial received", "client", clientId, "origin", replicaId, "sum", sum, "n", n)

	join.addPartial(clientId, replicaId, sum, n)

	if !join.partialsComplete(clientId) {
		ack()
		return
	}

	if err := join.sendToFilters(clientId); err != nil {
		slog.Error("While sending average", "client", clientId, "err", err)
		nack()
		return
	}
	ack()
}

// a repeated partial from the same sum replica is ignored
func (join *Join) addPartial(clientId string, replicaId int, sum int64, n int64) {
	p, ok := join.clientPartials[clientId]
	if !ok {
		p = &partial{replicas: make(map[int]struct{})}
		join.clientPartials[clientId] = p
	}

	if _, seen := p.replicas[replicaId]; seen {
		return
	}
	p.replicas[replicaId] = struct{}{}
	p.sum += sum
	p.n += n
}

// true when every sum replica sent its partial -> each one sends one per client
func (join *Join) partialsComplete(clientId string) bool {
	return len(join.clientPartials[clientId].replicas) == join.sumQuantity
}

// a client without articles up to 2020 has average 0
func (join *Join) sendToFilters(clientId string) error {
	p := join.clientPartials[clientId]
	var average float64
	if p.n > 0 {
		average = float64(p.sum) / float64(p.n)
	}

	slog.Info("client flushed", "client", clientId, "partials", len(p.replicas), "sum", p.sum, "n", p.n, "average", average)

	message, err := inner.SerializeAverageBroadcast(clientId, average)
	if err != nil {
		return err
	}

	if err := join.filtersExchange.SendWithKey(*message, promedioKey); err != nil {
		return err
	}

	delete(join.clientPartials, clientId)
	return nil
}

func (join *Join) closeAll() {
	middlewares := []middleware.Middleware{join.inputExchange, join.filtersExchange}

	for _, m := range middlewares {
		err := m.Close()
		if err != nil {
			slog.Error("Closing middleware", "err", err)
		}
	}
}
