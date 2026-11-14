package words_shared

import (
	"bytes"
	"fmt"
	"log/slog"
	"path/filepath"
	"strings"
	"sync"

	"tp-wikimedia/common/client_record"
	"tp-wikimedia/common/messageprotocol/external"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/model"
	"tp-wikimedia/common/shutdown"
	"tp-wikimedia/common/stagesync"
	"tp-wikimedia/common/state"
)

type WordsSharedConfig struct {
	PartitionID        int
	PartitionsR        int
	SplitWordsAmount   int
	MomHost            string
	MomPort            int
	SplitWordsExchange string
	SplitWordsPrefix   string
	QueueName          string
	ResultsExchange    string
}

type wordState struct {
	HasEn   bool
	HasFr   bool
	Emitted bool
}

type partial struct {
	Words         map[string]wordState
	Received      uint32
	ReplicasEOF   map[int]uint32 // split_words replicaID -> expected batches
	TotalExpected uint32
	Finished      bool
	dirty         uint32
}

func encodePartial(w *state.Writer, p partial) {
	w.WriteBool(p.Finished)
	w.WriteUint32(p.Received)
	w.WriteUint32(p.TotalExpected)
	w.WriteMapIntUint32(p.ReplicasEOF)
	w.WriteUint32(uint32(len(p.Words)))
	for word, st := range p.Words {
		w.WriteString(word)
		w.WriteBool(st.HasEn)
		w.WriteBool(st.HasFr)
		w.WriteBool(st.Emitted)
	}
}

func decodePartial(r *state.Reader) (partial, error) {
	finished, err := r.ReadBool()
	if err != nil {
		return partial{}, err
	}
	received, err := r.ReadUint32()
	if err != nil {
		return partial{}, err
	}
	totalExpected, err := r.ReadUint32()
	if err != nil {
		return partial{}, err
	}
	replicasEOF, err := r.ReadMapIntUint32()
	if err != nil {
		return partial{}, err
	}
	nWords, err := r.ReadUint32()
	if err != nil {
		return partial{}, err
	}
	words := make(map[string]wordState, nWords)
	for range nWords {
		word, err := r.ReadString()
		if err != nil {
			return partial{}, err
		}
		hasEn, err := r.ReadBool()
		if err != nil {
			return partial{}, err
		}
		hasFr, err := r.ReadBool()
		if err != nil {
			return partial{}, err
		}
		emitted, err := r.ReadBool()
		if err != nil {
			return partial{}, err
		}
		words[word] = wordState{HasEn: hasEn, HasFr: hasFr, Emitted: emitted}
	}
	return partial{
		Words:         words,
		Received:      received,
		ReplicasEOF:   replicasEOF,
		TotalExpected: totalExpected,
		Finished:      finished,
	}, nil
}

type WordsShared struct {
	partitionID      int
	partitionsR      int
	splitWordsAmount int
	inputExchange    middleware.Middleware
	resultsExchange  middleware.Middleware
	results          *client_record.ClientRecord
	partialsStore    *state.ClientStore[partial]
	mu               sync.Mutex
	clientPartials   map[string]*partial
	finishedClients  map[string]struct{}
}

func NewWordsShared(
	config WordsSharedConfig,
	inputExchange, resultsExchange middleware.Middleware,
) *WordsShared {
	partitionsR := config.PartitionsR
	if partitionsR <= 0 {
		partitionsR = 2
	}
	splitWordsAmount := config.SplitWordsAmount
	if splitWordsAmount <= 0 {
		splitWordsAmount = 1
	}

	dir := state.ResolveDir("words_shared", config.PartitionID)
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
			if s.Words == nil {
				s.Words = make(map[string]wordState)
			}
			if s.ReplicasEOF == nil {
				s.ReplicasEOF = make(map[int]uint32)
			}
			clientPartials[cid] = &s
		}
		if len(clientPartials) > 0 || len(finishedClients) > 0 {
			slog.Info("recovered words_shared state from disk", "active_clients", len(clientPartials), "finished_clients", len(finishedClients))
		}
	}

	return &WordsShared{
		partitionID:      config.PartitionID,
		partitionsR:      partitionsR,
		splitWordsAmount: splitWordsAmount,
		inputExchange:    inputExchange,
		resultsExchange:  resultsExchange,
		results:          client_record.New(dir),
		partialsStore:    partialsStore,
		clientPartials:   clientPartials,
		finishedClients:  finishedClients,
	}
}

func (ws *WordsShared) Run() error {
	defer ws.closeAll()
	defer ws.flushState()
	shutdown.StopConsumingOnSignal(ws.inputExchange)

	return ws.inputExchange.StartConsuming(func(msg middleware.Message, ack, nack func()) {
		ws.handleMessage(msg, ack, nack)
	})
}

func (ws *WordsShared) handleMessage(msg middleware.Message, ack func(), nack func()) {
	clientId, origin, pairs, isEOF, expected, err := inner.DeserializeSplitWordsBatch(&msg)
	if err != nil {
		slog.Error("While deserializing split words batch", "client", clientId, "err", err)
		ack()
		return
	}
	slog.Debug("batch received", "client", clientId, "origin", origin, "pairs", len(pairs), "isEOF", isEOF)

	if isEOF {
		err = ws.handleEndOfRecordMessage(clientId, origin, expected)
	} else {
		err = ws.handleDataMessage(clientId, origin, pairs)
	}
	if err != nil {
		slog.Error("While handling split words batch", "client", clientId, "err", err)
		nack()
		return
	}
	ack()
}

func (ws *WordsShared) handleDataMessage(clientId string, origin int, pairs []inner.WordLanguagesPair) error {
	ws.mu.Lock()
	defer ws.mu.Unlock()

	if ws.isFinished(clientId) {
		slog.Warn("Data for already finished client", "client", clientId)
		return nil
	}

	p := ws.getPartial(clientId)
	p.Received++
	p.dirty++

	var matches []string
	for _, pair := range pairs {
		st := p.Words[pair.Word]
		if st.Emitted {
			continue
		}
		for _, lang := range pair.Languages {
			if lang == "en" {
				st.HasEn = true
			} else if lang == "fr" {
				st.HasFr = true
			}
		}
		if st.HasEn && st.HasFr {
			st.Emitted = true
			matches = append(matches, pair.Word)
		}
		p.Words[pair.Word] = st
	}

	if len(matches) > 0 {
		var buf bytes.Buffer
		for _, word := range matches {
			res := model.Q3Result{Word: word}
			if err := external.WriteResultQ3(&buf, &res); err != nil {
				return err
			}
		}
		if err := ws.results.Append(clientId, buf.Bytes()); err != nil {
			return fmt.Errorf("storing Q3 results for client %s: %w", clientId, err)
		}
	}

	if p.dirty >= stagesync.DefaultFlushEvery {
		_ = ws.partialsStore.Save(clientId, *p)
		p.dirty = 0
	}

	return ws.checkLocalFinish(clientId, p)
}

func (ws *WordsShared) handleEndOfRecordMessage(clientId string, origin int, expected uint32) error {
	ws.mu.Lock()
	defer ws.mu.Unlock()

	if ws.isFinished(clientId) {
		return nil
	}

	p := ws.getPartial(clientId)
	if _, already := p.ReplicasEOF[origin]; !already {
		p.ReplicasEOF[origin] = expected
		p.TotalExpected += expected
		_ = ws.partialsStore.Save(clientId, *p)
		p.dirty = 0
	}

	return ws.checkLocalFinish(clientId, p)
}

func (ws *WordsShared) checkLocalFinish(clientId string, p *partial) error {
	if len(p.ReplicasEOF) == ws.splitWordsAmount && p.Received == p.TotalExpected {
		slog.Info("partition finished locally", "client", clientId, "partition", ws.partitionID, "received", p.Received)
		return ws.finishClient(clientId)
	}
	return nil
}

func (ws *WordsShared) finishClient(clientId string) error {
	gatewayId, _, _ := strings.Cut(clientId, ":")
	err := ws.results.ForEach(clientId, func(payload []byte) error {
		msg, err := inner.SerializeQueryResult(clientId, model.Query3, false, string(payload))
		if err != nil {
			return err
		}
		return ws.resultsExchange.SendWithKey(*msg, gatewayId)
	})
	if err != nil {
		return err
	}

	msg, err := inner.SerializeQueryEnd(clientId, model.Query3, ws.partitionID, ws.partitionsR)
	if err != nil {
		return err
	}
	if err := ws.resultsExchange.SendWithKey(*msg, gatewayId); err != nil {
		return err
	}
	slog.Info("query 3 completed and EOF sent to results", "client", clientId, "partition", ws.partitionID)

	if err := ws.results.Drop(clientId); err != nil {
		slog.Error("while dropping Q3 results", "client", clientId, "err", err)
	}
	delete(ws.clientPartials, clientId)
	ws.finishedClients[clientId] = struct{}{}
	_ = ws.partialsStore.Save(clientId, partial{Finished: true})
	return nil
}

func (ws *WordsShared) flushState() {
	ws.mu.Lock()
	defer ws.mu.Unlock()
	for cid, p := range ws.clientPartials {
		if err := ws.partialsStore.Save(cid, *p); err != nil {
			slog.Error("while saving words_shared state", "client", cid, "err", err)
		}
		p.dirty = 0
	}
}

func (ws *WordsShared) isFinished(clientId string) bool {
	_, ok := ws.finishedClients[clientId]
	return ok
}

func (ws *WordsShared) getPartial(clientId string) *partial {
	p, ok := ws.clientPartials[clientId]
	if !ok {
		p = &partial{
			Words:       make(map[string]wordState),
			ReplicasEOF: make(map[int]uint32),
		}
		ws.clientPartials[clientId] = p
	}
	return p
}

func (ws *WordsShared) closeAll() {
	middlewares := []middleware.Middleware{ws.inputExchange, ws.resultsExchange}
	for _, m := range middlewares {
		if m != nil {
			if err := m.Close(); err != nil {
				slog.Error("Closing words_shared middleware", "err", err)
			}
		}
	}
}
