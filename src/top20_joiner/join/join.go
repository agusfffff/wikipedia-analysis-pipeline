package join

import (
	"bytes"
	"log/slog"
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
	Finished   bool
}

func encodePartial(w *state.Writer, p partial) {
	w.WriteBool(p.Finished)
	w.WriteMapStringUint32(p.WordsCount)
	w.WriteUint32(uint32(len(p.Replicates)))
	for _, rep := range p.Replicates {
		w.WriteInt(rep)
	}
}

func decodePartial(r *state.Reader) partial {
	p := partial{
		Finished:   r.ReadBool(),
		WordsCount: r.ReadMapStringUint32(),
	}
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
	recentFinished  *state.ExpiringSet
	aborted         *state.ExpiringSet
	clientPartials  map[string]*partial
	finishedClients map[string]struct{}
}

func NewJoin(config JoinConfig, inputExchange, resultsExchange middleware.Middleware) *Join {
	dir := state.ResolveDir("top20_joiner", config.Id)
	partialsStore := state.NewClientStore[partial](filepath.Join(dir, "partials"), encodePartial, decodePartial)
	recentFinished, err := state.NewExpiringSet(filepath.Join(dir, "finished_clients.bin"), state.DefaultEntryTTL)
	if err != nil {
		recentFinished, _ = state.NewExpiringSet("", state.DefaultEntryTTL)
	}
	aborted, err := state.NewExpiringSet(filepath.Join(dir, "aborted_clients.bin"), state.DefaultEntryTTL)
	if err != nil {
		aborted, _ = state.NewExpiringSet("", state.DefaultEntryTTL)
	}
	clientPartials := make(map[string]*partial)
	finishedClients := make(map[string]struct{})
	if loaded, err := partialsStore.LoadAll(); err == nil {
		for cid, snap := range loaded {
			if snap.Finished {
				recentFinished.Add(cid)
				_ = partialsStore.Drop(cid)
				continue
			}
			s := snap
			if s.WordsCount == nil {
				s.WordsCount = make(map[string]uint32)
			}
			clientPartials[cid] = &s
		}
		if len(clientPartials) > 0 || len(finishedClients) > 0 {
			slog.Info("recovered top20_joiner state from disk", "active_clients", len(clientPartials), "finished_clients", len(finishedClients))
		}
	}
	return &Join{
		inputExchange:   inputExchange,
		resultsExchange: resultsExchange,
		reducersAmount:  config.ReducersAmount,
		partialsStore:   partialsStore,
		recentFinished:  recentFinished,
		aborted:         aborted,
		clientPartials:  clientPartials,
		finishedClients: finishedClients,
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
	if _, ok := join.finishedClients[clientId]; ok {
		return true
	}
	return join.recentFinished != nil && join.recentFinished.Has(clientId)
}

func (join *Join) handleMessage(msg middleware.Message, ack func(), nack func()) {
	if inner.MessageType(&msg) == inner.MsgClientAbort {
		clientId, err := inner.DeserializeClientAbort(&msg)
		if err != nil {
			slog.Error("While deserializing ClientAbort", "err", err)
			ack()
			return
		}
		join.abortClient(clientId)
		ack()
		return
	}

	clientId, replicaId, wordsCount, isEof, err := inner.DeserializeTop20LocalBatch(&msg)
	if err != nil {
		slog.Error("While deserializing sum partial", "err", err)
		ack()
		return
	}
	if join.aborted != nil && join.aborted.Has(clientId) {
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
		p = &partial{WordsCount: make(map[string]uint32)}
		join.clientPartials[clientId] = p
	}

	if !slices.Contains(p.Replicates, replicaId) {
		p.Replicates = append(p.Replicates, replicaId)
		for _, wc := range wordsCount {
			p.WordsCount[wc.Word] = wc.Count
		}
		_ = join.partialsStore.Save(clientId, *p)
	}
	return p
}

func (join *Join) closeIfDone(clientId string, p *partial) error {
	if len(p.Replicates) < join.reducersAmount {
		return nil
	}

	if err := join.sendTop20(clientId, p); err != nil {
		return err
	}
	slog.Info("client flushed", "client", clientId)
	delete(join.clientPartials, clientId)
	if join.recentFinished != nil {
		join.recentFinished.Add(clientId)
	} else {
		join.finishedClients[clientId] = struct{}{}
	}
	_ = join.partialsStore.Drop(clientId)
	return nil
}

func (join *Join) abortClient(clientId string) {
	if join.aborted != nil && !join.aborted.Add(clientId) {
		return
	}
	slog.Info("aborting client in top20_joiner", "event", "CLIENT_ABORT_APPLIED", "client", clientId)
	delete(join.clientPartials, clientId)
	delete(join.finishedClients, clientId)
	if join.recentFinished != nil {
		join.recentFinished.Remove(clientId)
	}
	_ = join.partialsStore.Drop(clientId)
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
