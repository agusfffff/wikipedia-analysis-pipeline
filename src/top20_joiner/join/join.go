package join

import (
	"bytes"
	"log/slog"
	"path/filepath"
	"slices"
	"strings"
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

func decodePartial(r *state.Reader) (partial, error) {
	finished, err := r.ReadBool()
	if err != nil {
		return partial{}, err
	}
	wordsCount, err := r.ReadMapStringUint32()
	if err != nil {
		return partial{}, err
	}
	nReps, err := r.ReadUint32()
	if err != nil {
		return partial{}, err
	}
	replicates := make([]int, 0, nReps)
	for range nReps {
		rep, err := r.ReadInt()
		if err != nil {
			return partial{}, err
		}
		replicates = append(replicates, rep)
	}
	return partial{
		WordsCount: wordsCount,
		Replicates: replicates,
		Finished:   finished,
	}, nil
}

type Join struct {
	inputExchange   middleware.Middleware
	resultsExchange middleware.Middleware
	reducersAmount  int
	partialsStore   *state.ClientStore[partial]
	clientPartials  map[string]*partial
	finishedClients map[string]struct{}
}

func NewJoin(config JoinConfig, inputExchange, resultsExchange middleware.Middleware) *Join {
	dir := state.ResolveDir("top20_joiner", config.Id)
	partialsStore := state.NewClientStore[partial](filepath.Join(dir, "partials"), encodePartial, decodePartial)
	clientPartials := make(map[string]*partial)
	finishedClients := make(map[string]struct{})
	if loaded, err := partialsStore.LoadAll(); err == nil {
		for cid, snap := range loaded {
			if snap.Finished {
				finishedClients[cid] = struct{}{}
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
	join.finishedClients[clientId] = struct{}{}
	_ = join.partialsStore.Save(clientId, partial{Finished: true})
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

	msg, err := inner.SerializeQueryResult(clientId, model.Query4, false, payload.String())
	if err != nil {
		return err
	}
	endMsg, err := inner.SerializeQueryEnd(clientId, model.Query4, 1, 1) // a client goes to a single joiner
	if err != nil {
		return err
	}

	key := gatewayKey(clientId)
	if err := join.resultsExchange.SendWithKey(*msg, key); err != nil {
		return err
	}
	return join.resultsExchange.SendWithKey(*endMsg, key)
}

// gatewayKey routes the result to the gateway that owns the client: the
// prefix of the client ID up to the first ":"
func gatewayKey(clientId string) string {
	if before, _, ok := strings.Cut(clientId, ":"); ok {
		return before
	}
	return clientId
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
