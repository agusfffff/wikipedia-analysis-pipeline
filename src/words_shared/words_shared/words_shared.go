package words_shared

import (
	"bytes"
	"log/slog"
	"strings"
	"sync"

	"tp-wikimedia/common/messageprotocol/external"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/model"
	"tp-wikimedia/common/shutdown"
)

// ControlEOFKey is the key every replica binds its control queue to.
const ControlEOFKey = "eof"

type WordsSharedConfig struct {
	PartitionID        int
	PartitionsR        int
	SplitWordsAmount   int
	MomHost            string
	MomPort            int
	SplitWordsExchange string
	SplitWordsPrefix   string
	QueueName          string
	WordsSharedPrefix  string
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
	localFinished bool
	peerReports   map[int]struct{} // partitionID -> completed
}

type WordsShared struct {
	partitionID        int
	partitionsR        int
	splitWordsAmount   int
	inputExchange      middleware.Middleware
	controlExchange    middleware.Middleware
	resultsExchange    middleware.Middleware
	mu                 sync.Mutex
	clientPartials     map[string]*partial
	finishedClients    map[string]struct{}
}

func NewWordsShared(
	config WordsSharedConfig,
	inputExchange, controlExchange, resultsExchange middleware.Middleware,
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
		controlExchange:    controlExchange,
		resultsExchange:    resultsExchange,
		clientPartials:     make(map[string]*partial),
		finishedClients:    make(map[string]struct{}),
	}
}

func (ws *WordsShared) Run() error {
	defer ws.closeAll()
	shutdown.StopConsumingOnSignal(ws.inputExchange)
	if ws.controlExchange != nil {
		shutdown.StopConsumingOnSignal(ws.controlExchange)
	}

	var wg sync.WaitGroup
	if ws.controlExchange != nil && ws.partitionsR > 1 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			err := ws.controlExchange.StartConsuming(func(msg middleware.Message, ack, nack func()) {
				ws.handleControlMessage(msg, ack, nack)
			})
			if err != nil {
				slog.Error("While consuming control exchange", "err", err)
			}
		}()
	}

	err := ws.inputExchange.StartConsuming(func(msg middleware.Message, ack, nack func()) {
		ws.handleMessage(msg, ack, nack)
	})

	if ws.controlExchange != nil && ws.partitionsR > 1 {
		if stopErr := ws.controlExchange.StopConsuming(); stopErr != nil {
			slog.Error("While stopping control consumer", "err", stopErr)
		}
	}
	wg.Wait()
	return err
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
		msg, err := inner.SerializeQueryResult(clientId, model.Query3, false, buf.String())
		if err != nil {
			return err
		}
		gatewayId, _, _ := strings.Cut(clientId, ":")
		if err := ws.resultsExchange.SendWithKey(*msg, gatewayId); err != nil {
			return err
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
	if p.localFinished {
		return nil
	}

	if len(p.replicasEOF) == ws.splitWordsAmount && p.received == p.totalExpected {
		p.localFinished = true
		slog.Info("partition finished locally", "client", clientId, "partition", ws.partitionID, "received", p.received)

		if ws.partitionsR <= 1 {
			return ws.finishClient(clientId, p)
		}

		if ws.controlExchange != nil {
			reportMsg, err := inner.SerializeStageEOF(clientId, ws.partitionID, p.received, 1, p.totalExpected)
			if err != nil {
				return err
			}
			if err := ws.controlExchange.SendWithKey(*reportMsg, ControlEOFKey); err != nil {
				return err
			}
		}

		p.peerReports[ws.partitionID] = struct{}{}
		if len(p.peerReports) == ws.partitionsR {
			return ws.finishClient(clientId, p)
		}
	}

	return nil
}

func (ws *WordsShared) handleControlMessage(msg middleware.Message, ack func(), nack func()) {
	clientId, partitionId, _, _, _, err := inner.DeserializeStageEOF(&msg)
	if err != nil {
		slog.Error("While deserializing control eof", "err", err)
		ack()
		return
	}
	slog.Debug("peer partition report received", "client", clientId, "partition", partitionId)

	ws.mu.Lock()
	defer ws.mu.Unlock()

	if ws.isFinished(clientId) {
		ack()
		return
	}

	p := ws.getPartial(clientId)
	p.peerReports[partitionId] = struct{}{}

	if p.localFinished && len(p.peerReports) == ws.partitionsR {
		if err := ws.finishClient(clientId, p); err != nil {
			slog.Error("While finishing client from control report", "client", clientId, "err", err)
			nack()
			return
		}
	}
	ack()
}

func (ws *WordsShared) finishClient(clientId string, p *partial) error {
	if ws.partitionID == 0 {
		msg, err := inner.SerializeQueryEnd(clientId, model.Query3, 1, 1) // only partition 0 ends Q3
		if err != nil {
			return err
		}
		gatewayId, _, _ := strings.Cut(clientId, ":")
		if err := ws.resultsExchange.SendWithKey(*msg, gatewayId); err != nil {
			return err
		}
		slog.Info("query 3 completed and EOF sent to results", "client", clientId)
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
			peerReports: make(map[int]struct{}),
		}
		ws.clientPartials[clientId] = p
	}
	return p
}

func (ws *WordsShared) closeAll() {
	middlewares := []middleware.Middleware{ws.inputExchange, ws.controlExchange, ws.resultsExchange}
	for _, m := range middlewares {
		if m != nil {
			if err := m.Close(); err != nil {
				slog.Error("Closing words_shared middleware", "err", err)
			}
		}
	}
}
