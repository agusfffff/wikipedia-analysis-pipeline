package words_shared

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"strconv"

	"tp-wikimedia/common/batchlog"
	"tp-wikimedia/common/binio"
	"tp-wikimedia/common/messageprotocol/external"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/model"
	"tp-wikimedia/common/shutdown"
	"tp-wikimedia/common/state"
)

// languages of a word -> one bit each
const (
	langEn byte = 1 << iota
	langFr
	bothLanguages = langEn | langFr
)

type WordsSharedConfig struct {
	PartitionID        int
	PartitionsR        int
	ParserQuantity     int
	MomHost            string
	MomPort            int
	SplitWordsExchange string
	SplitWordsPrefix   string
	QueueName          string
	ResultsExchange    string
	StateDir           string
}

// WordsShared is one partition of Q3: it gets every batch k of Abstract (with
// the words of its partition, maybe none) and saves it in batchlog. once every
// parser replica sent its ParsedEOF and all of them arrived, it publishes
// the words seen in both languages
type WordsShared struct {
	partitionID     int
	partitionsR     int
	inputExchange   middleware.Middleware
	resultsExchange middleware.Middleware
	log             *batchlog.Log
	languages       map[string]map[string]byte // client -> word -> languages
}

func NewWordsShared(config WordsSharedConfig, inputExchange, resultsExchange middleware.Middleware) (*WordsShared, error) {
	partitionsR := config.PartitionsR
	if partitionsR <= 0 {
		partitionsR = 2
	}
	parserQuantity := config.ParserQuantity
	if parserQuantity <= 0 {
		parserQuantity = 1
	}
	dir := config.StateDir
	if dir == "" {
		dir = state.ResolveDir("words_shared", config.PartitionID)
	}

	ws := &WordsShared{
		partitionID:     config.PartitionID,
		partitionsR:     partitionsR,
		inputExchange:   inputExchange,
		resultsExchange: resultsExchange,
		languages:       make(map[string]map[string]byte),
	}

	log, err := batchlog.Open(dir, parserQuantity, 1, ws.apply)
	if err != nil {
		return nil, fmt.Errorf("opening batchlog: %w", err)
	}
	ws.log = log
	return ws, nil
}

func (ws *WordsShared) Run() error {
	defer ws.closeAll()
	shutdown.StopConsumingOnSignal(ws.inputExchange)
	return ws.inputExchange.StartConsuming(ws.handleMessage)
}

func (ws *WordsShared) handleMessage(msg middleware.Message, ack func(), nack func()) {
	err := ws.process(msg)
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

func (ws *WordsShared) process(msg middleware.Message) error {
	if len(msg.Body) == 0 {
		return fmt.Errorf("%w: empty", inner.ErrMalformed)
	}

	switch msg.Body[0] {
	case inner.MsgSplitWordsBatch:
		return ws.handleBatch(msg)
	case inner.MsgParsedEOF:
		return ws.handleParsedEOF(msg)
	case inner.MsgClientAbort:
		return ws.handleAbort(msg)
	default:
		slog.Warn("unknown message type, dropping", "type", msg.Body[0])
		return nil
	}
}

// batch k from split_words: its effect is the words whose languages changed
func (ws *WordsShared) handleBatch(msg middleware.Message) error {
	clientID, _, k, pairs, isEOF, _, err := inner.DeserializeSplitWordsBatchWithSeq(&msg)
	if err != nil {
		return fmt.Errorf("%w: deserializing split words batch: %w", inner.ErrMalformed, err)
	}

	if isEOF {
		slog.Warn("legacy batch EOF ignored, waiting for ParsedEOF", "client", clientID)
		return nil
	}

	effect := ws.changes(clientID, pairs)

	res, err := ws.log.Batch(clientID, k, effect)
	if err != nil {
		return fmt.Errorf("saving batch %d of client %s: %w", k, clientID, err)
	}

	if !res.Duplicate {
		ws.apply(clientID, effect)
	}
	return ws.closeIfComplete(clientID, res)
}

// how many abstract batches a parser replica sent (all of them reach every
// partition)
func (ws *WordsShared) handleParsedEOF(msg middleware.Message) error {
	clientID, parser, _, _, abstract, err := inner.DeserializeParsedEOF(&msg)
	if err != nil {
		return fmt.Errorf("%w: deserializing ParsedEOF: %w", inner.ErrMalformed, err)
	}

	slog.Info("ParsedEOF received", "client", clientID, "parser", parser, "abstract", abstract)

	res, err := ws.log.SentCount(clientID, strconv.Itoa(parser), abstract)
	if err != nil {
		return fmt.Errorf("saving ParsedEOF of client %s: %w", clientID, err)
	}

	return ws.closeIfComplete(clientID, res)
}

func (ws *WordsShared) handleAbort(msg middleware.Message) error {
	clientID, err := inner.DeserializeClientAbort(&msg)
	if err != nil {
		return fmt.Errorf("%w: deserializing ClientAbort: %w", inner.ErrMalformed, err)
	}

	slog.Info("aborting client in words_shared", "client", clientID)

	if err := ws.log.Finish(clientID); err != nil {
		return err
	}

	delete(ws.languages, clientID)
	return nil
}

// effect of a batch: the words whose languages it changed, each with its
// languages after the change (how many words, then word and languages). the
// a words is in a log at most twice (2 languages)
func (ws *WordsShared) changes(clientID string, pairs []inner.WordLanguagesPair) []byte {
	words := ws.languages[clientID]
	changed := make(map[string]byte)
	var order []string
	for _, pair := range pairs {
		before, seen := changed[pair.Word]
		if !seen {
			before = words[pair.Word]
		}

		after := before | languagesOf(pair)
		if after == before {
			continue
		}

		if !seen {
			order = append(order, pair.Word)
		}
		changed[pair.Word] = after
	}

	w := binio.NewWriter()
	w.WriteUint32(uint32(len(order)))

	for _, word := range order {
		w.WriteString(word)
		w.WriteByte(changed[word])
	}
	return w.Bytes()
}

// a bit per language the word appeared in
func languagesOf(pair inner.WordLanguagesPair) byte {
	var langs byte
	for _, lang := range pair.Languages {
		switch lang {
		case "en":
			langs |= langEn
		case "fr":
			langs |= langFr
		}
	}
	return langs
}

// calls function with each word of an effect and its languages
func forEachWord(effect []byte, function func(word string, langs byte)) error {
	r := binio.NewReader(effect)
	for n := r.ReadUint32(); n > 0 && r.Err() == nil; n-- {
		word := r.ReadString()
		langs := r.ReadByte()
		if r.Err() == nil {
			function(word, langs)
		}
	}
	return r.Err()
}

// sets the languages of the words of a saved batch
func (ws *WordsShared) apply(clientID string, effect []byte) {
	words, ok := ws.languages[clientID]
	if !ok {
		words = make(map[string]byte)
		ws.languages[clientID] = words
	}

	err := forEachWord(effect, func(word string, langs byte) {
		words[word] = langs
	})
	if err != nil {
		slog.Error("corrupt words_shared effect, skipping the rest", "client", clientID, "err", err)
	}
}

func (ws *WordsShared) closeIfComplete(clientID string, res batchlog.Result) error {
	if !res.Complete {
		return nil
	}
	slog.Info("client complete, publishing Q3 results", "client", clientID, "partition", ws.partitionID)
	return ws.flush(clientID)
}

// publishes, for every saved batch, the words it completed, then
// the end of query, then drops the client
// SendPending skips batches confirmed
func (ws *WordsShared) flush(clientID string) error {
	err := ws.log.SendPending(clientID, func(k uint32, effect []byte) error {
		return ws.sendResult(clientID, k, effect)
	})
	if err != nil {
		return fmt.Errorf("publishing Q3 results of client %s: %w", clientID, err)
	}
	if err := ws.sendQueryEnd(clientID); err != nil {
		return err
	}
	if err := ws.log.Finish(clientID); err != nil {
		return err
	}
	delete(ws.languages, clientID)
	return nil
}

// the words batch k completed, with seq = k. a batch that completed none is
// not published, only marked as sent. a corrupt effect is logged and what
// could be read is published: failing would retry it forever
func (ws *WordsShared) sendResult(clientID string, k uint32, effect []byte) error {
	var payload bytes.Buffer
	err := forEachWord(effect, func(word string, langs byte) {
		if langs == bothLanguages {
			_ = external.WriteResultQ3(&payload, &model.Q3Result{Word: word})
		}
	})
	if err != nil {
		slog.Error("corrupt words_shared effect, publishing what could be read", "client", clientID, "k", k, "err", err)
	}
	if payload.Len() == 0 {
		return nil
	}
	msg, err := inner.SerializeQueryResultWithSeq(clientID, model.Query3, ws.partitionID, k, false, payload.String())
	if err != nil {
		return fmt.Errorf("serializing Q3 result message: %w", err)
	}
	return ws.resultsExchange.SendWithKey(*msg, clientID)
}

func (ws *WordsShared) sendQueryEnd(clientID string) error {
	endMsg, err := inner.SerializeQueryEnd(clientID, model.Query3, ws.partitionID, ws.partitionsR)
	if err != nil {
		return fmt.Errorf("serializing end of Query3 for client %s: %w", clientID, err)
	}
	if err := ws.resultsExchange.SendWithKey(*endMsg, clientID); err != nil {
		return fmt.Errorf("publishing end of Query3 for client %s: %w", clientID, err)
	}
	return nil
}

func (ws *WordsShared) closeAll() {
	if err := ws.log.Close(); err != nil {
		slog.Error("while closing batchlog", "err", err)
	}
	middlewares := []middleware.Middleware{ws.inputExchange, ws.resultsExchange}
	for _, m := range middlewares {
		if m != nil {
			if err := m.Close(); err != nil {
				slog.Error("Closing words_shared middleware", "err", err)
			}
		}
	}
}
