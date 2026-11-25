package split_words

import (
	"fmt"
	"hash/fnv"
	"log/slog"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"

	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/shutdown"
	"tp-wikimedia/common/stagesync"
	"tp-wikimedia/common/state"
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
	Parsers            int
}

// partial holds the state of a client in this replica.
type partial struct {
	// sentPartition counts batches sent to each partition
	sentPartition map[int]uint32
	dirty         uint32
}

type SplitWords struct {
	id                 int
	parsers            int
	partitionsR        int
	splitWordsPrefix   string
	inputExchange      middleware.Middleware
	controlExchange    middleware.Middleware
	splitWordsExchange middleware.Middleware
	mu                 sync.Mutex
	tracker            *stagesync.Tracker
	partialsStore      *state.ClientStore[map[int]uint32]
	aborted            *state.ExpiringSet
	clientPartials     map[string]*partial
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
	parsers := config.Parsers
	if parsers <= 0 {
		parsers = 1
	}

	dir := state.ResolveDir("split_words", config.Id)
	tracker, err := stagesync.NewPersistent(config.Id, parsers, filepath.Join(dir, "tracker"), stagesync.DefaultFlushEvery)
	if err != nil {
		slog.Error("failed to load stagesync state, starting fresh", "err", err)
		tracker = stagesync.New(config.Id, parsers)
	}
	partialsStore := state.NewClientStore[map[int]uint32](filepath.Join(dir, "partials"), state.EncodeMapIntUint32, state.DecodeMapIntUint32)
	clientPartials := make(map[string]*partial)
	if loaded, err := partialsStore.LoadAll(); err == nil {
		for cid, sp := range loaded {
			clientPartials[cid] = &partial{sentPartition: sp}
		}
		if len(clientPartials) > 0 {
			slog.Info("recovered split_words partials from disk", "clients", len(clientPartials))
		}
	}

	aborted, err := state.NewExpiringSet(filepath.Join(dir, "aborted_clients.bin"), state.DefaultEntryTTL)
	if err != nil {
		aborted, _ = state.NewExpiringSet("", state.DefaultEntryTTL)
	}

	return &SplitWords{
		id:                 config.Id,
		parsers:            parsers,
		partitionsR:        partitionsR,
		splitWordsPrefix:   prefix,
		inputExchange:      inputExchange,
		controlExchange:    controlExchange,
		splitWordsExchange: splitWordsExchange,
		tracker:            tracker,
		partialsStore:      partialsStore,
		aborted:            aborted,
		clientPartials:     clientPartials,
	}
}

func (sw *SplitWords) Run() error {
	defer sw.closeAll()
	defer sw.flushState()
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
	if inner.MessageType(&msg) == inner.MsgClientAbort {
		clientId, err := inner.DeserializeClientAbort(&msg)
		if err != nil {
			slog.Error("While deserializing ClientAbort", "err", err)
			ack()
			return
		}
		if err := sw.abortClient(clientId); err != nil {
			slog.Error("While aborting client", "client", clientId, "err", err)
			nack()
			return
		}
		ack()
		return
	}

	clientId, origin, seqNum, items, isEOF, expected, err := inner.DeserializeWordsBatchWithSeq(&msg)
	if err != nil {
		slog.Error("While deserializing words batch", "client", clientId, "err", err)
		ack()
		return
	}
	if sw.aborted != nil && sw.aborted.Has(clientId) {
		ack()
		return
	}
	slog.Debug("batch received", "client", clientId, "origin", origin, "eof", isEOF, "articles", len(items))

	if isEOF {
		slog.Info("EOF received", "client", clientId, "expected", expected, "origin", origin)
		res := sw.tracker.RecordUpstreamEOF(clientId, strconv.Itoa(origin), expected)
		err = sw.act(clientId, res)
	} else {
		err = sw.handleDataMessage(clientId, seqNum, items)
		if err == nil {
			res := sw.tracker.RecordData(clientId)
			err = sw.act(clientId, res)
		}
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

	res := sw.tracker.HandleReport(clientId, stagesync.Report{
		ReplicaID: replicaId,
		Received:  received,
		Eofs:      eofs,
		Expected:  expected,
	})
	if err := sw.act(clientId, res); err != nil {
		slog.Error("While handling control message", "client", clientId, "err", err)
		nack()
		return
	}
	ack()
}

func (sw *SplitWords) act(clientId string, res stagesync.Result) error {
	if res.Broadcast != nil {
		if err := sw.sendReport(clientId, res.Broadcast); err != nil {
			return fmt.Errorf("while sending report: %w", err)
		}
	}
	if !res.Closed {
		return nil
	}

	sw.mu.Lock()
	p := sw.getPartial(clientId)
	sentPartition := make(map[int]uint32, len(p.sentPartition))
	for k, v := range p.sentPartition {
		sentPartition[k] = v
	}
	delete(sw.clientPartials, clientId)
	sw.mu.Unlock()

	slog.Info("client flushed", "client", clientId, "sent", sentPartition)
	if err := sw.sendEOFs(clientId, sentPartition); err != nil {
		return err
	}
	_ = sw.partialsStore.Drop(clientId)
	sw.tracker.Finish(clientId)
	return nil
}

func (sw *SplitWords) abortClient(clientId string) error {
	if sw.aborted != nil && !sw.aborted.Add(clientId) {
		return nil
	}
	slog.Info("aborting client in split_words", "client", clientId)
	sw.mu.Lock()
	delete(sw.clientPartials, clientId)
	_ = sw.partialsStore.Drop(clientId)
	sw.mu.Unlock()
	sw.tracker.Drop(clientId)

	abortMsg, err := inner.SerializeClientAbort(clientId)
	if err != nil {
		return err
	}
	for j := 0; j < sw.partitionsR; j++ {
		key := fmt.Sprintf("%s_%d", sw.splitWordsPrefix, j)
		if err := sw.splitWordsExchange.SendWithKey(*abortMsg, key); err != nil {
			return err
		}
	}
	return nil
}

func (sw *SplitWords) sendReport(clientId string, r *stagesync.Report) error {
	message, err := inner.SerializeStageEOF(clientId, r.ReplicaID, r.Received, r.Eofs, r.Expected)
	if err != nil {
		return err
	}

	return sw.controlExchange.SendWithKey(*message, ControlEOFKey)
}

// sendEOFs sends the EOF of this replica to every partition.
// Each partition worker expects one EOF per split_words replica with its expected batch count.
func (sw *SplitWords) sendEOFs(clientId string, sentPartition map[int]uint32) error {
	for partition := 0; partition < sw.partitionsR; partition++ {
		partitionKey := sw.partitionKey(partition)
		msg, err := inner.SerializeSplitWordsBatch(clientId, sw.id, nil, true, sentPartition[partition])
		if err != nil {
			return err
		}
		if err := sw.splitWordsExchange.SendWithKey(*msg, partitionKey); err != nil {
			return err
		}
	}
	return nil
}

func (sw *SplitWords) handleDataMessage(clientId string, seqNum uint32, items []inner.TokenizedArticle) error {
	sw.mu.Lock()
	defer sw.mu.Unlock()

	if sw.tracker.IsFinished(clientId) {
		slog.Warn("Data for an already finished client", "client", clientId)
		return nil
	}

	pState := sw.getPartial(clientId)

	// partition -> word -> set of languages seen in this batch
	partitionWords := make(map[int]map[string]map[string]struct{})

	for _, item := range items {
		lang := strings.ToLower(strings.TrimSpace(item.Language))
		// Q3 only queries words in en and fr
		if lang != "en" && lang != "fr" {
			continue
		}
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

		msg, err := inner.SerializeSplitWordsBatchWithSeq(clientId, sw.id, seqNum, pairs, false, 0)
		if err != nil {
			return err
		}
		if err := sw.splitWordsExchange.SendWithKey(*msg, sw.partitionKey(partition)); err != nil {
			return err
		}
		pState.sentPartition[partition]++
	}
	pState.dirty++
	if pState.dirty >= stagesync.DefaultFlushEvery {
		_ = sw.partialsStore.Save(clientId, pState.sentPartition)
		pState.dirty = 0
	}

	return nil
}

func (sw *SplitWords) flushState() {
	sw.mu.Lock()
	for cid, p := range sw.clientPartials {
		if p.dirty == 0 {
			continue
		}
		if err := sw.partialsStore.Save(cid, p.sentPartition); err != nil {
			slog.Error("while saving split_words partial", "client", cid, "err", err)
		}
		p.dirty = 0
	}
	sw.mu.Unlock()
	if err := sw.tracker.Flush(); err != nil {
		slog.Error("while flushing tracker state", "err", err)
	}
}

func (sw *SplitWords) getPartition(word string, clientId string) int {
	h := fnv.New32a()
	h.Write([]byte(word + ":" + clientId))
	return int(h.Sum32() % uint32(sw.partitionsR))
}

func (sw *SplitWords) partitionKey(p int) string {
	return fmt.Sprintf("%s_%d", sw.splitWordsPrefix, p)
}

func (sw *SplitWords) getPartial(clientId string) *partial {
	p, ok := sw.clientPartials[clientId]
	if !ok {
		p = &partial{
			sentPartition: make(map[int]uint32),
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
