package join

import (
	"log/slog"
	"path/filepath"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/shutdown"
	"tp-wikimedia/common/state"
)

type JoinConfig struct {
	Id               int
	MomHost          string
	MomPort          int
	JoinPrefix       string
	PromedioExchange string
	SumQuantity      int
}

type partial struct {
	Sum      int64
	N        int64
	Replicas map[int]bool
}

func encodePartial(w *state.Writer, p partial) {
	w.WriteInt64(p.Sum)
	w.WriteInt64(p.N)
	w.WriteMapIntBool(p.Replicas)
}

func decodePartial(r *state.Reader) partial {
	return partial{
		Sum:      r.ReadInt64(),
		N:        r.ReadInt64(),
		Replicas: r.ReadMapIntBool(),
	}
}

type Join struct {
	inputExchange   middleware.Middleware
	filtersExchange middleware.Middleware
	sumQuantity     int
	partialsStore   *state.ClientStore[partial]
	aborted         *state.ExpiringSet
	clientPartials  map[string]*partial
}

func NewJoin(config JoinConfig, inputExchange, filtersExchange middleware.Middleware) *Join {
	dir := state.ResolveDir("avg_joiner", config.Id)
	partialsStore := state.NewClientStore[partial](filepath.Join(dir, "partials"), encodePartial, decodePartial)
	aborted, err := state.NewExpiringSet(filepath.Join(dir, "aborted_clients.bin"), state.DefaultEntryTTL)
	if err != nil {
		aborted, _ = state.NewExpiringSet("", state.DefaultEntryTTL)
	}
	clientPartials := make(map[string]*partial)
	if loaded, err := partialsStore.LoadAll(); err == nil {
		for cid, snap := range loaded {
			s := snap
			if s.Replicas == nil {
				s.Replicas = make(map[int]bool)
			}
			clientPartials[cid] = &s
		}
		if len(clientPartials) > 0 {
			slog.Info("recovered avg_joiner partials from disk", "clients", len(clientPartials))
		}
	}
	return &Join{
		inputExchange:   inputExchange,
		filtersExchange: filtersExchange,
		sumQuantity:     config.SumQuantity,
		partialsStore:   partialsStore,
		aborted:         aborted,
		clientPartials:  clientPartials,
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
	if inner.MessageType(&msg) == inner.MsgClientAbort {
		clientId, err := inner.DeserializeClientAbort(&msg)
		if err != nil {
			slog.Error("While deserializing ClientAbort", "err", err)
			ack()
			return
		}
		if err := join.abortClient(clientId); err != nil {
			slog.Error("While aborting client", "client", clientId, "err", err)
			nack()
			return
		}
		ack()
		return
	}

	clientId, replicaId, sum, n, err := inner.DeserializeSumQ5Partial(&msg)
	if err != nil {
		slog.Error("While deserializing sum partial", "err", err)
		ack()
		return
	}
	if join.aborted != nil && join.aborted.Has(clientId) {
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
		p = &partial{Replicas: make(map[int]bool)}
		join.clientPartials[clientId] = p
	}

	if p.Replicas[replicaId] {
		return
	}
	p.Replicas[replicaId] = true
	p.Sum += sum
	p.N += n
	_ = join.partialsStore.Save(clientId, *p)
}

// true when every sum replica sent its partial -> each one sends one per client
func (join *Join) partialsComplete(clientId string) bool {
	return len(join.clientPartials[clientId].Replicas) == join.sumQuantity
}

// a client without articles up to 2020 has average 0
func (join *Join) sendToFilters(clientId string) error {
	p := join.clientPartials[clientId]
	var average float64
	if p.N > 0 {
		average = float64(p.Sum) / float64(p.N)
	}

	slog.Info("client flushed", "client", clientId, "partials", len(p.Replicas), "sum", p.Sum, "n", p.N, "average", average)

	message, err := inner.SerializeAverageBroadcast(clientId, average)
	if err != nil {
		return err
	}

	if err := join.filtersExchange.Send(*message); err != nil {
		return err
	}

	_ = join.partialsStore.Drop(clientId)
	delete(join.clientPartials, clientId)
	return nil
}

func (join *Join) abortClient(clientId string) error {
	if join.aborted != nil && !join.aborted.Add(clientId) {
		return nil
	}
	slog.Info("aborting client in avg_joiner", "client", clientId)
	delete(join.clientPartials, clientId)
	_ = join.partialsStore.Drop(clientId)

	abortMsg, err := inner.SerializeClientAbort(clientId)
	if err != nil {
		return err
	}
	return join.filtersExchange.Send(*abortMsg)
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
