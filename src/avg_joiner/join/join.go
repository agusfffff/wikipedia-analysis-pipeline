package join

import (
	"errors"
	"fmt"
	"log/slog"
	"tp-wikimedia/common/batchlog"
	"tp-wikimedia/common/binio"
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

// sum and articles of the sum_q5 replicas that sent their partial
type partial struct {
	Sum int64
	N   int64
}

// Join is the avg_joiner of a group of clients (sum_q5 picks it by hash of
// the client): it gets the partial of every sum_q5 replica (the sum of words
// and the articles of its batches) and saves it in batchlog with k = the
// replica id. once every replica sent its own, it broadcasts the average of
// the client to the filters.
// the partials are rebuilt from the log after a restart.
type Join struct {
	inputExchange   middleware.Middleware
	filtersExchange middleware.Middleware
	log             *batchlog.Log
	clientPartials  map[string]*partial
}

func NewJoin(config JoinConfig, inputExchange, filtersExchange middleware.Middleware) (*Join, error) {
	join := &Join{
		inputExchange:   inputExchange,
		filtersExchange: filtersExchange,
		clientPartials:  make(map[string]*partial),
	}
	log, err := batchlog.OpenOnePerUpstream(state.ResolveDir("avg_joiner", config.Id), config.SumQuantity, join.add)
	if err != nil {
		return nil, fmt.Errorf("opening batchlog: %w", err)
	}
	join.log = log
	return join, nil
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
	slog.Debug("partial received", "client", clientId, "origin", replicaId, "sum", sum, "n", n)

	effect := encodeEffect(sum, n)
	res, err := join.log.Batch(clientId, uint32(replicaId), effect)
	if err != nil {
		return fmt.Errorf("saving partial of client %s: %w", clientId, err)
	}
	if !res.Duplicate {
		join.add(clientId, effect)
	}
	if !res.Complete {
		return nil
	}
	if err := join.sendToFilters(clientId); err != nil {
		return fmt.Errorf("sending average of client %s: %w", clientId, err)
	}
	return nil
}

// effect of a partial: its sum of words and its articles
func encodeEffect(sum, n int64) []byte {
	w := binio.NewWriter()
	w.WriteInt64(sum)
	w.WriteInt64(n)
	return w.Bytes()
}

// adds a saved partial to the client
func (join *Join) add(clientId string, effect []byte) {
	r := binio.NewReader(effect)
	sum := r.ReadInt64()
	n := r.ReadInt64()
	if err := r.Err(); err != nil {
		slog.Error("corrupt avg_joiner effect, skipping", "client", clientId, "err", err)
		return
	}

	p, ok := join.clientPartials[clientId]
	if !ok {
		p = &partial{}
		join.clientPartials[clientId] = p
	}
	p.Sum += sum
	p.N += n
}

// a client without articles up to 2020 has average 0
func (join *Join) sendToFilters(clientId string) error {
	p := join.clientPartials[clientId]
	var average float64
	if p.N > 0 {
		average = float64(p.Sum) / float64(p.N)
	}

	slog.Info("client flushed", "client", clientId, "sum", p.Sum, "n", p.N, "average", average)

	message, err := inner.SerializeAverageBroadcast(clientId, average)
	if err != nil {
		return err
	}

	if err := join.filtersExchange.Send(*message); err != nil {
		return err
	}
	return join.finish(clientId)
}

// filter_q5 gets the abort from count_words: here the client is only dropped
func (join *Join) abortClient(clientId string) error {
	slog.Info("aborting client in avg_joiner", "client", clientId)
	return join.finish(clientId)
}

// tombstones the client and drops its log: a late partial is a duplicate
func (join *Join) finish(clientId string) error {
	if err := join.log.Finish(clientId); err != nil {
		return err
	}
	delete(join.clientPartials, clientId)
	return nil
}

func (join *Join) closeAll() {
	if err := join.log.Close(); err != nil {
		slog.Error("Closing batchlog", "err", err)
	}
	middlewares := []middleware.Middleware{join.inputExchange, join.filtersExchange}

	for _, m := range middlewares {
		err := m.Close()
		if err != nil {
			slog.Error("Closing middleware", "err", err)
		}
	}
}
