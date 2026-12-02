package join

import (
	"errors"
	"fmt"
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
	finished        *state.ExpiringSet // average sent or aborted: a late partial is dropped
	clientPartials  map[string]*partial
}

func NewJoin(config JoinConfig, inputExchange, filtersExchange middleware.Middleware) (*Join, error) {
	dir := state.ResolveDir("avg_joiner", config.Id)
	partialsStore := state.NewClientStore(filepath.Join(dir, "partials"), encodePartial, decodePartial)
	finished, err := state.NewExpiringSet(filepath.Join(dir, "finished_clients.bin"), state.DefaultEntryTTL)
	if err != nil {
		return nil, fmt.Errorf("loading finished clients: %w", err)
	}
	loaded, err := partialsStore.LoadAll()
	if err != nil {
		return nil, fmt.Errorf("loading partials: %w", err)
	}

	clientPartials := make(map[string]*partial)
	for cid, snap := range loaded {
		// died before between the tombstone and dropping them
		if finished.Has(cid) {
			_ = partialsStore.Drop(cid)
			continue
		}
		s := snap
		if s.Replicas == nil {
			s.Replicas = make(map[int]bool)
		}
		clientPartials[cid] = &s
	}
	if len(clientPartials) > 0 {
		slog.Info("recovered avg_joiner partials from disk", "clients", len(clientPartials))
	}
	return &Join{
		inputExchange:   inputExchange,
		filtersExchange: filtersExchange,
		sumQuantity:     config.SumQuantity,
		partialsStore:   partialsStore,
		finished:        finished,
		clientPartials:  clientPartials,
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
	err := join.process(msg)
	switch {
	case err == nil:
		ack()
	case errors.Is(err, inner.ErrMalformed):
		slog.Error("malformed message, dropping", "err", err)
		ack()
	default:
		slog.Error("processing message, will be requeued", "err", err)
		nack()
	}
}

func (join *Join) process(msg middleware.Message) error {
	if len(msg.Body) == 0 {
		return fmt.Errorf("%w: empty", inner.ErrMalformed)
	}

	switch msg.Body[0] {
	case inner.MsgSumQ5Partial:
		return join.handlePartial(msg)
	case inner.MsgClientAbort:
		clientId, err := inner.DeserializeClientAbort(&msg)
		if err != nil {
			return fmt.Errorf("%w: deserializing ClientAbort: %w", inner.ErrMalformed, err)
		}
		return join.abortClient(clientId)
	default:
		slog.Warn("unknown message type, dropping", "type", msg.Body[0])
		return nil
	}
}

// the partial of a sum_q5 replica: once every replica sent its own, the
// average goes to the filters
func (join *Join) handlePartial(msg middleware.Message) error {
	clientId, replicaId, sum, n, err := inner.DeserializeSumQ5Partial(&msg)
	if err != nil {
		return fmt.Errorf("%w: deserializing sum partial: %w", inner.ErrMalformed, err)
	}
	if join.finished.Has(clientId) {
		return nil
	}
	slog.Debug("partial received", "client", clientId, "origin", replicaId, "sum", sum, "n", n)

	if err := join.addPartial(clientId, replicaId, sum, n); err != nil {
		return fmt.Errorf("saving partial of client %s: %w", clientId, err)
	}
	if !join.partialsComplete(clientId) {
		return nil
	}
	if err := join.sendToFilters(clientId); err != nil {
		return fmt.Errorf("sending average of client %s: %w", clientId, err)
	}
	return nil
}

// a repeated partial from the same sum replica is ignored. it is saved before
// it counts: if saving fails the partial is requeued and counted when it comes again
func (join *Join) addPartial(clientId string, replicaId int, sum int64, n int64) error {
	p := partial{Replicas: make(map[int]bool)}
	if current, ok := join.clientPartials[clientId]; ok {
		if current.Replicas[replicaId] {
			return nil
		}
		p.Sum, p.N = current.Sum, current.N
		for r := range current.Replicas {
			p.Replicas[r] = true
		}
	}
	p.Replicas[replicaId] = true
	p.Sum += sum
	p.N += n

	if err := join.partialsStore.Save(clientId, p); err != nil {
		return err
	}
	join.clientPartials[clientId] = &p
	return nil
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
	if err := join.finished.AddPersisted(clientId); err != nil {
		return err
	}

	_ = join.partialsStore.Drop(clientId)
	delete(join.clientPartials, clientId)
	return nil
}

// filter_q5 gets the abort from count_words: here the client is only dropped
func (join *Join) abortClient(clientId string) error {
	slog.Info("aborting client in avg_joiner", "client", clientId)
	if err := join.finished.AddPersisted(clientId); err != nil {
		return err
	}
	_ = join.partialsStore.Drop(clientId)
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
