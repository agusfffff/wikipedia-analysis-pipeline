package words_shared

import (
	"bytes"
	"fmt"
	"log/slog"
	"strings"
	"sync"

	"tp-wikimedia/common/client_record"
	"tp-wikimedia/common/messageprotocol/external"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/model"
	"tp-wikimedia/common/shutdown"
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
	hasEn   bool
	hasFr   bool
	emitted bool
}

type partial struct {
	words         map[string]wordState
	received      uint32
	replicasEOF   map[int]uint32 // split_words replicaID -> expected batches
	totalExpected uint32
}

type WordsShared struct {
	partitionID        int
	partitionsR        int
	splitWordsAmount   int
	inputExchange      middleware.Middleware
	resultsExchange    middleware.Middleware
	results            *client_record.ClientRecord
	mu                 sync.Mutex
	clientPartials     map[string]*partial
	finishedClients    map[string]struct{}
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

	return &WordsShared{
		partitionID:        config.PartitionID,
		partitionsR:        partitionsR,
		splitWordsAmount:   splitWordsAmount,
		inputExchange:      inputExchange,
		resultsExchange:    resultsExchange,
		results:            client_record.New(state.ResolveDir("words_shared", config.PartitionID)),
		clientPartials:     make(map[string]*partial),
		finishedClients:    make(map[string]struct{}),
	}
}

func (ws *WordsShared) Run() error {
	defer ws.closeAll()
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
	p.received++

	var matches []string
	for _, pair := range pairs {
		st := p.words[pair.Word]
		if st.emitted {
			continue
		}
		for _, lang := range pair.Languages {
			if lang == "en" {
				st.hasEn = true
			} else if lang == "fr" {
				st.hasFr = true
			}
		}
		if st.hasEn && st.hasFr {
			st.emitted = true
			matches = append(matches, pair.Word)
		}
		p.words[pair.Word] = st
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

	return ws.checkLocalFinish(clientId, p)
}

func (ws *WordsShared) handleEndOfRecordMessage(clientId string, origin int, expected uint32) error {
	ws.mu.Lock()
	defer ws.mu.Unlock()

	if ws.isFinished(clientId) {
		return nil
	}

	p := ws.getPartial(clientId)
	if _, already := p.replicasEOF[origin]; !already {
		p.replicasEOF[origin] = expected
		p.totalExpected += expected
	}

	return ws.checkLocalFinish(clientId, p)
}

func (ws *WordsShared) checkLocalFinish(clientId string, p *partial) error {
	if len(p.replicasEOF) == ws.splitWordsAmount && p.received == p.totalExpected {
		slog.Info("partition finished locally", "client", clientId, "partition", ws.partitionID, "received", p.received)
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
	return nil
}

func (ws *WordsShared) isFinished(clientId string) bool {
	_, ok := ws.finishedClients[clientId]
	return ok
}

func (ws *WordsShared) getPartial(clientId string) *partial {
	p, ok := ws.clientPartials[clientId]
	if !ok {
		p = &partial{
			words:       make(map[string]wordState),
			replicasEOF: make(map[int]uint32),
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
