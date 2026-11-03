package split_words

import (
	"fmt"
	"hash/fnv"
	"log/slog"
	"sort"
	"strings"
	"sync"

	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/shutdown"
	"tp-wikimedia/common/stageeof"
)

// ControlEOFKey is the key every replica binds its control queue to, so each report reaches all of them.
const ControlEOFKey = "eof"

type SplitWordsConfig struct {
	Id                 int
	MomHost            string
	MomPort            int
	WordsExchange      string
	WordsQueue         string
	SplitWordsExchange string
	SplitWordsPrefix   string
	PartitionsR        int
	TokenizerAmount    int
}

// partial holds the state of a client in this replica.
type partial struct {
	// sentPartition counts batches sent to each partition
	sentPartition map[int]uint32
	eof           stageeof.Client
}

type SplitWords struct {
	id                 int
	tokenizerAmount    int
	partitionsR        int
	splitWordsPrefix   string
	inputExchange      middleware.Middleware
	controlExchange    middleware.Middleware
	splitWordsExchange middleware.Middleware
	mu                 sync.Mutex
	clientPartials     map[string]*partial
	finishedClients    map[string]struct{}
}

func NewSplitWords(config SplitWordsConfig, inputExchange, controlExchange, splitWordsExchange middleware.Middleware) *SplitWords {
	prefix := config.SplitWordsPrefix
	if prefix == "" {
		prefix = "q3"
	}
	partitionsR := config.PartitionsR
	if partitionsR <= 0 {
		partitionsR = 2
	}

	return &SplitWords{
		id:                 config.Id,
		tokenizerAmount:    config.TokenizerAmount,
		partitionsR:        partitionsR,
		splitWordsPrefix:   prefix,
		inputExchange:      inputExchange,
		controlExchange:    controlExchange,
		splitWordsExchange: splitWordsExchange,
		clientPartials:     make(map[string]*partial),
		finishedClients:    make(map[string]struct{}),
	}
}

func (sw *SplitWords) Run() error {
	defer sw.closeAll()
	shutdown.StopConsumingOnSignal(sw.inputExchange)
	shutdown.StopConsumingOnSignal(sw.controlExchange)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		err := sw.controlExchange.StartConsuming(func(msg middleware.Message, ack, nack func()) {
			sw.handleControlMessage(msg, ack, nack)
		})
		if err != nil {
			slog.Error("While consuming control exchange", "err", err)
		}
	}()

	err := sw.inputExchange.StartConsuming(func(msg middleware.Message, ack, nack func()) {
		sw.handleMessage(msg, ack, nack)
	})

	if stopErr := sw.controlExchange.StopConsuming(); stopErr != nil {
		slog.Error("While stopping control consumer", "err", stopErr)
	}
	wg.Wait()
	return err
}

func (sw *SplitWords) handleMessage(msg middleware.Message, ack func(), nack func()) {
	clientId, items, isEOF, expected, err := inner.DeserializeWordsBatch(&msg)
	if err != nil {
		slog.Error("While deserializing words batch", "client", clientId, "err", err)
		ack()
		return
	}
	slog.Debug("batch received", "client", clientId, "eof", isEOF, "articles", len(items))

	if isEOF {
		err = sw.handleEndOfRecordMessage(clientId, expected)
	} else {
		err = sw.handleDataMessage(clientId, items)
	}
	if err != nil {
		slog.Error("While handling words batch", "client", clientId, "err", err)
		nack()
		return
	}
	ack()
}

// handleControlMessage processes reports published by replicas over the control exchange.
func (sw *SplitWords) handleControlMessage(msg middleware.Message, ack func(), nack func()) {
	clientId, replicaId, received, eofs, expected, err := inner.DeserializeStageEOF(&msg)
	if err != nil {
		slog.Error("While deserializing eof", "client", clientId, "err", err)
		ack()
		return
	}
	slog.Debug("report received", "client", clientId, "origin", replicaId, "received", received, "eofs", eofs, "expected", expected)

	report := stageeof.Report{Received: received, EOFs: eofs, Expected: expected}
	err = sw.handleReport(clientId, replicaId, report)
	if err != nil {
		slog.Error("While handling control message", "client", clientId, "err", err)
		nack()
		return
	}
	ack()
}

// handleEndOfRecordMessage marks the client as closed for this replica and broadcasts a report.
func (sw *SplitWords) handleEndOfRecordMessage(clientId string, expected uint32) error {
	slog.Info("EOF received", "client", clientId, "expected", expected)

	sw.mu.Lock()
	defer sw.mu.Unlock()

	if sw.isFinished(clientId) {
		slog.Warn("EOF for an already finished client", "client", clientId)
		return nil
	}

	p := sw.getPartial(clientId)
	next := p.eof.EOF(expected)
	if err := sw.sendReport(clientId, next.Report()); err != nil {
		return fmt.Errorf("while sending report: %w", err)
	}
	p.eof = next
	return nil
}

// handleReport merges reports from peers. When totals match, it flushes EOFs to downstream partitions.
func (sw *SplitWords) handleReport(clientId string, replicaId int, report stageeof.Report) error {
	sw.mu.Lock()
	defer sw.mu.Unlock()

	if sw.isFinished(clientId) {
		return nil
	}

	p := sw.getPartial(clientId)
	next, publish, done := p.eof.Merge(replicaId, report)
	if publish {
		if err := sw.sendReport(clientId, next.Report()); err != nil {
			return err
		}
	}
	p.eof = next
	if !done {
		return nil
	}

	slog.Info("client flushed", "client", clientId, "report", p.eof.Report(), "sent", p.sentPartition)
	if err := sw.sendEOFs(clientId, p); err != nil {
		return err
	}

	delete(sw.clientPartials, clientId)
	sw.finishedClients[clientId] = struct{}{}
	return nil
}

func (sw *SplitWords) sendReport(clientId string, r stageeof.Report) error {
	message, err := inner.SerializeStageEOF(clientId, sw.id, r.Received, r.EOFs, r.Expected)
	if err != nil {
		return err
	}

	return sw.controlExchange.SendWithKey(*message, ControlEOFKey)
}

// sendEOFs sends the EOF of this replica to every partition.
// Each partition worker expects one EOF per split_words replica with its expected batch count.
func (sw *SplitWords) sendEOFs(clientId string, p *partial) error {
	for partition := 0; partition < sw.partitionsR; partition++ {
		partitionKey := sw.partitionKey(partition)
		msg, err := inner.SerializeSplitWordsBatch(clientId, sw.id, nil, true, p.sentPartition[partition])
		if err != nil {
			return err
		}
		if err := sw.splitWordsExchange.SendWithKey(*msg, partitionKey); err != nil {
			return err
		}
	}
	return nil
}

func (sw *SplitWords) handleDataMessage(clientId string, items []inner.TokenizedArticle) error {
	sw.mu.Lock()
	defer sw.mu.Unlock()

	if sw.isFinished(clientId) {
		slog.Warn("Data for an already finished client", "client", clientId)
		return nil
	}

	pState := sw.getPartial(clientId)

	// partition -> word -> set of languages seen in this batch
	partitionWords := make(map[int]map[string]map[string]struct{})

	for _, item := range items {
		lang := strings.ToLower(strings.TrimSpace(item.Language))
		for _, word := range item.Words {
			word = strings.TrimSpace(word)
			if word == "" {
				continue
			}
			p := sw.getPartition(word, clientId)
			if partitionWords[p] == nil {
				partitionWords[p] = make(map[string]map[string]struct{})
			}
			if partitionWords[p][word] == nil {
				partitionWords[p][word] = make(map[string]struct{})
			}
			if lang != "" {
				partitionWords[p][word][lang] = struct{}{}
			}
		}
	}

	for partition := 0; partition < sw.partitionsR; partition++ {
		wordsMap, exists := partitionWords[partition]
		if !exists || len(wordsMap) == 0 {
			continue
		}

		pairs := make([]inner.WordLanguagesPair, 0, len(wordsMap))
		for word, langsSet := range wordsMap {
			langs := make([]string, 0, len(langsSet))
			for l := range langsSet {
				langs = append(langs, l)
			}
			sort.Strings(langs)
			pairs = append(pairs, inner.WordLanguagesPair{
				Word:      word,
				Languages: langs,
			})
		}
		sort.Slice(pairs, func(i, j int) bool {
			return pairs[i].Word < pairs[j].Word
		})

		msg, err := inner.SerializeSplitWordsBatch(clientId, sw.id, pairs, false, 0)
		if err != nil {
			return err
		}
		if err := sw.splitWordsExchange.SendWithKey(*msg, sw.partitionKey(partition)); err != nil {
			return err
		}
		pState.sentPartition[partition]++
	}

	next, publish := pState.eof.Received()
	if publish {
		if err := sw.sendReport(clientId, next.Report()); err != nil {
			return err
		}
	}
	pState.eof = next
	return nil
}

func (sw *SplitWords) getPartition(word string, clientId string) int {
	h := fnv.New32a()
	h.Write([]byte(word + ":" + clientId))
	return int(h.Sum32() % uint32(sw.partitionsR))
}

func (sw *SplitWords) partitionKey(p int) string {
	return fmt.Sprintf("%s_%d", sw.splitWordsPrefix, p)
}

func (sw *SplitWords) isFinished(clientId string) bool {
	_, ok := sw.finishedClients[clientId]
	return ok
}

func (sw *SplitWords) getPartial(clientId string) *partial {
	p, ok := sw.clientPartials[clientId]
	if !ok {
		p = &partial{
			sentPartition: make(map[int]uint32),
			eof:           stageeof.New(sw.tokenizerAmount),
		}
		sw.clientPartials[clientId] = p
	}
	return p
}

func (sw *SplitWords) closeAll() {
	middlewares := []middleware.Middleware{sw.inputExchange, sw.controlExchange, sw.splitWordsExchange}
	for _, m := range middlewares {
		if m != nil {
			if err := m.Close(); err != nil {
				slog.Error("Closing split_words middleware", "err", err)
			}
		}
	}
}

