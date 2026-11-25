package words_shared

import (
	"bytes"
	"fmt"
	"log/slog"
	"path/filepath"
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

func decodePartial(r *state.Reader) partial {
	p := partial{
		Finished:      r.ReadBool(),
		Received:      r.ReadUint32(),
		TotalExpected: r.ReadUint32(),
		ReplicasEOF:   r.ReadMapIntUint32(),
	}
	nWords := r.ReadCount()
	p.Words = make(map[string]wordState, nWords)
	for range nWords {
		word := r.ReadString()
		p.Words[word] = wordState{
			HasEn:   r.ReadBool(),
			HasFr:   r.ReadBool(),
			Emitted: r.ReadBool(),
		}
	}
	return p
}

type WordsShared struct {
	partitionID      int
	partitionsR      int
	splitWordsAmount int
	inputExchange    middleware.Middleware
	resultsExchange  middleware.Middleware
	results          *client_record.ClientRecord
	partialsStore    *state.ClientStore[partial]
	recentFinished   *state.ExpiringSet
	aborted          *state.ExpiringSet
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
		recentFinished:   recentFinished,
		aborted:          aborted,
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
	if inner.MessageType(&msg) == inner.MsgClientAbort {
		clientId, err := inner.DeserializeClientAbort(&msg)
		if err != nil {
			slog.Error("While deserializing ClientAbort", "err", err)
			ack()
			return
		}
		ws.abortClient(clientId)
		ack()
		return
	}

	clientId, origin, pairs, isEOF, expected, err := inner.DeserializeSplitWordsBatch(&msg)
	if err != nil {
		slog.Error("While deserializing split words batch", "client", clientId, "err", err)
		ack()
		return
	}
	if ws.aborted != nil && ws.aborted.Has(clientId) {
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
	var seq uint32
	err := ws.results.ForEach(clientId, func(payload []byte) error {
		seq++
		msg, err := inner.SerializeQueryResultWithSeq(clientId, model.Query3, ws.partitionID, seq, false, string(payload))
		if err != nil {
			return err
		}
		return ws.resultsExchange.SendWithKey(*msg, clientId)
	})
	if err != nil {
		return err
	}

	msg, err := inner.SerializeQueryEnd(clientId, model.Query3, ws.partitionID, ws.partitionsR)
	if err != nil {
		return err
	}
	if err := ws.resultsExchange.SendWithKey(*msg, clientId); err != nil {
		return err
	}
	slog.Info("query 3 completed and EOF sent to results", "client", clientId, "partition", ws.partitionID)

	if err := ws.results.Drop(clientId); err != nil {
		slog.Error("while dropping Q3 results", "client", clientId, "err", err)
	}
	delete(ws.clientPartials, clientId)
	if ws.recentFinished != nil {
		ws.recentFinished.Add(clientId)
	} else {
		ws.finishedClients[clientId] = struct{}{}
	}
	_ = ws.partialsStore.Drop(clientId)
	return nil
}

func (ws *WordsShared) abortClient(clientId string) {
	if ws.aborted != nil && !ws.aborted.Add(clientId) {
		return
	}
	slog.Info("aborting client in words_shared", "client", clientId)
	ws.mu.Lock()
	_ = ws.results.Drop(clientId)
	_ = ws.partialsStore.Drop(clientId)
	delete(ws.clientPartials, clientId)
	delete(ws.finishedClients, clientId)
	if ws.recentFinished != nil {
		ws.recentFinished.Remove(clientId)
	}
	ws.mu.Unlock()
}

func (ws *WordsShared) flushState() {
	ws.mu.Lock()
	defer ws.mu.Unlock()
	for cid, p := range ws.clientPartials {
		if p.dirty == 0 {
			continue
		}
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
