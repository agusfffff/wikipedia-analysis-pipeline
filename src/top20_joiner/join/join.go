package join

import (
	"bytes"
	"fmt"
	"log/slog"
	"maps"
	"path/filepath"
	"slices"
	"tp-wikimedia/common/messageprotocol/external"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/model"
	"tp-wikimedia/common/shutdown"
	"tp-wikimedia/common/state"
)

type JoinConfig struct {
	Id              int
	MomHost         string
	MomPort         int
	JoinPrefix      string
	ResultsExchange string
	ReducersAmount  int
}

type partial struct {
	WordsCount map[string]uint32
	Replicates []int
}

func encodePartial(w *state.Writer, p partial) {
	w.WriteMapStringUint32(p.WordsCount)
	w.WriteUint32(uint32(len(p.Replicates)))
	for _, rep := range p.Replicates {
		w.WriteInt(rep)
	}
}

func decodePartial(r *state.Reader) partial {
	p := partial{WordsCount: r.ReadMapStringUint32()}
	nReps := r.ReadCount()
	p.Replicates = make([]int, nReps)
	for i := range nReps {
		p.Replicates[i] = r.ReadInt()
	}
	return p
}

type Join struct {
	inputExchange   middleware.Middleware
	resultsExchange middleware.Middleware
	reducersAmount  int
	partialsStore   *state.ClientStore[partial]
	finished        *state.ExpiringSet // top sent or aborted: a late top is dropped
	clientPartials  map[string]*partial
}

func NewJoin(config JoinConfig, inputExchange, resultsExchange middleware.Middleware) (*Join, error) {
	dir := state.ResolveDir("top20_joiner", config.Id)
	partialsStore := state.NewClientStore[partial](filepath.Join(dir, "partials"), encodePartial, decodePartial)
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
		// died between the tombstone and dropping them
		if finished.Has(cid) {
			_ = partialsStore.Drop(cid)
			continue
		}
		s := snap
		if s.WordsCount == nil {
			s.WordsCount = make(map[string]uint32)
		}
		clientPartials[cid] = &s
	}
	if len(clientPartials) > 0 {
		slog.Info("recovered top20_joiner partials from disk", "clients", len(clientPartials))
	}
	return &Join{
		inputExchange:   inputExchange,
		resultsExchange: resultsExchange,
		reducersAmount:  config.ReducersAmount,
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

	clientId, replicaId, wordsCount, isEof, err := inner.DeserializeTop20LocalBatch(&msg)
	if err != nil {
		slog.Error("While deserializing sum partial", "err", err)
		ack()
		return
	}
	if join.finished.Has(clientId) {
		ack()
		return
	}
	slog.Debug("partial received", "client", clientId, "origin", replicaId, "wordsCount", wordsCount, "isEof", isEof)

	p, err := join.addTop(clientId, replicaId, wordsCount)
	if err != nil {
		slog.Error("While saving top", "client", clientId, "err", err)
		nack()
		return
	}

	if err := join.closeIfDone(clientId, p); err != nil {
		slog.Error("While closing client", "client", clientId, "err", err)
		nack()
		return
	}

	ack()
}

// a repeated top from the same reducer is ignored. it is saved before it
// counts: if saving fails the top is requeued and counted when it comes again
func (join *Join) addTop(clientId string, replicaId int, wordsCount []model.Q4Result) (*partial, error) {
	current, ok := join.clientPartials[clientId]
	if ok && slices.Contains(current.Replicates, replicaId) {
		return current, nil
	}
	p := partial{WordsCount: make(map[string]uint32)}
	if ok {
		maps.Copy(p.WordsCount, current.WordsCount)
		p.Replicates = slices.Clone(current.Replicates)
	}
	p.Replicates = append(p.Replicates, replicaId)
	for _, wc := range wordsCount {
		p.WordsCount[wc.Word] = wc.Count
	}

	if err := join.partialsStore.Save(clientId, p); err != nil {
		return nil, err
	}
	join.clientPartials[clientId] = &p
	return &p, nil
}

func (join *Join) closeIfDone(clientId string, p *partial) error {
	if len(p.Replicates) < join.reducersAmount {
		return nil
	}

	if err := join.sendTop20(clientId, p); err != nil {
		return err
	}
	slog.Info("client flushed", "client", clientId)
	return join.dropClient(clientId)
}

func (join *Join) abortClient(clientId string) error {
	slog.Info("aborting client in top20_joiner", "client", clientId)
	return join.dropClient(clientId)
}

// tombstones the client before dropping its partial: if the tombstone fails
// the message is nacked and nothing is lost
func (join *Join) dropClient(clientId string) error {
	if err := join.finished.AddPersisted(clientId); err != nil {
		return err
	}
	_ = join.partialsStore.Drop(clientId)
	delete(join.clientPartials, clientId)
	return nil
}

func (join *Join) sendTop20(clientId string, p *partial) error {
	const topSize = 20
	words := p.WordsCount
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

	msg, err := inner.SerializeQueryResultWithSeq(clientId, model.Query4, 1, 1, false, payload.String())
	if err != nil {
		return err
	}
	endMsg, err := inner.SerializeQueryEnd(clientId, model.Query4, 1, 1) // a client goes to a single joiner
	if err != nil {
		return err
	}

	if err := join.resultsExchange.SendWithKey(*msg, clientId); err != nil {
		return err
	}
	return join.resultsExchange.SendWithKey(*endMsg, clientId)
}

func isSmaller(a model.Q4Result, bWord string, bCount uint32) bool {
	if a.Count != bCount {
		return a.Count > bCount
	}
	return a.Word < bWord
}

func (join *Join) closeAll() {
	middlewares := []middleware.Middleware{join.inputExchange, join.resultsExchange}

	for _, m := range middlewares {
		err := m.Close()
		if err != nil {
			slog.Error("Closing middleware", "err", err)
		}
	}
}
