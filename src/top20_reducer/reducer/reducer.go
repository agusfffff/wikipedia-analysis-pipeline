package join

import (
	"errors"
	"fmt"
	"hash/fnv"
	"log/slog"
	"slices"
	"strconv"
	"tp-wikimedia/common/batchlog"
	"tp-wikimedia/common/binio"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/model"
	"tp-wikimedia/common/shutdown"
	"tp-wikimedia/common/state"
)

type ReducerConfig struct {
	Id             int
	MomHost        string
	MomPort        int
	ReducerPrefix  string
	ParserQuantity int
	JoinPrefix     string
	JoinAmount     int
	StateDir       string
}

// log of a client before its first snapshot
// after that it snapshots when the log passes twice the last snapshot
const snapshotMinBytes = 1 << 20

type partial struct {
	wordsCount map[string]uint32
}

// Reducer is one partition of Q4: it gets every batch k of Abstract (the
// counts of the words of its partition) and saves it in batchlog.
// once every parser replica sent its ParsedEOF and all of the batches arrived,
// it sends its local top 20 to the join of the client.
// the counts are rebuilt from the last snapshot and the log after it.
type Reducer struct {
	id             int
	log            *batchlog.SnapshotLog
	inputExchange  middleware.Middleware
	joinExchange   middleware.Middleware
	joinPrefix     string
	joinAmount     int
	clientPartials map[string]*partial
}

func NewReducer(config ReducerConfig, inputExchange, joinExchange middleware.Middleware) (*Reducer, error) {
	dir := config.StateDir
	if dir == "" {
		dir = state.ResolveDir("top20_reducer", config.Id)
	}
	parserQuantity := config.ParserQuantity
	if parserQuantity <= 0 {
		parserQuantity = 1
	}

	reducer := &Reducer{
		id:             config.Id,
		inputExchange:  inputExchange,
		joinExchange:   joinExchange,
		joinPrefix:     config.JoinPrefix,
		joinAmount:     config.JoinAmount,
		clientPartials: make(map[string]*partial),
	}

	log, err := batchlog.OpenWithSnapshots(dir, parserQuantity, 1, reducer.restore, reducer.addCounts)
	if err != nil {
		return nil, fmt.Errorf("opening batchlog: %w", err)
	}
	reducer.log = log
	return reducer, nil
}

func (reducer *Reducer) Run() error {
	defer reducer.closeAll()
	shutdown.StopConsumingOnSignal(reducer.inputExchange)
	return reducer.inputExchange.StartConsuming(func(msg middleware.Message, ack, nack func()) {
		reducer.handleMessage(msg, ack, nack)
	})
}

func (reducer *Reducer) handleMessage(msg middleware.Message, ack func(), nack func()) {
	err := reducer.process(msg)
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

func (reducer *Reducer) process(msg middleware.Message) error {
	if len(msg.Body) == 0 {
		return fmt.Errorf("%w: empty", inner.ErrMalformed)
	}

	switch msg.Body[0] {
	case inner.MsgSumQ4Batch:
		return reducer.handleDataMessage(msg)
	case inner.MsgParsedEOF:
		return reducer.handleParsedEOF(msg)
	case inner.MsgClientAbort:
		clientId, err := inner.DeserializeClientAbort(&msg)
		if err != nil {
			return fmt.Errorf("%w: deserializing ClientAbort: %w", inner.ErrMalformed, err)
		}
		return reducer.abortClient(clientId)
	default:
		slog.Warn("unknown message type, dropping", "type", msg.Body[0])
		return nil
	}
}

// batch k from sum_q4 and log its effect
func (reducer *Reducer) handleDataMessage(msg middleware.Message) error {
	clientId, replicaId, k, wordPair, isEOF, _, err := inner.DeserializeSumQ4BatchWithSeq(&msg)
	if err != nil {
		return fmt.Errorf("%w: deserializing sum q4 batch: %w", inner.ErrMalformed, err)
	}

	if isEOF {
		slog.Warn("legacy batch EOF ignored, waiting for ParsedEOF", "client", clientId)
		return nil
	}

	slog.Debug("batch received", "client", clientId, "origin", replicaId, "k", k, "words", len(wordPair))

	effect := encodeCounts(wordPair)
	res, err := reducer.log.Batch(clientId, k, effect)
	if err != nil {
		return fmt.Errorf("saving batch %d of client %s: %w", k, clientId, err)
	}
	if !res.Duplicate {
		reducer.addCounts(clientId, effect)
	}
	if res.Complete {
		return reducer.closeIfDone(clientId, res)
	}
	return reducer.snapshotIfDue(clientId)
}

// saves the counts of the client and trims its log once the log passed
// twice the last snapshot
func (reducer *Reducer) snapshotIfDue(clientId string) error {
	if !reducer.log.NeedsSnapshot(clientId, snapshotMinBytes) {
		return nil
	}
	w := binio.NewWriter()
	w.WriteMapStringUint32(reducer.getPartial(clientId).wordsCount)
	if err := reducer.log.Snapshot(clientId, w.Bytes()); err != nil {
		return fmt.Errorf("snapshot of client %s: %w", clientId, err)
	}
	slog.Info("client snapshot saved", "client", clientId, "words", len(reducer.getPartial(clientId).wordsCount), "bytes", len(w.Bytes()))
	return nil
}

// the counts of a client from its snapshot, before the log after it is replayed
func (reducer *Reducer) restore(clientId string, state []byte) {
	r := binio.NewReader(state)
	counts := r.ReadMapStringUint32()
	if err := r.Err(); err != nil {
		slog.Error("corrupt top20_reducer snapshot", "client", clientId, "err", err)
		return
	}
	reducer.getPartial(clientId).wordsCount = counts
}

// how many abstract batches a parser replica sent
func (reducer *Reducer) handleParsedEOF(msg middleware.Message) error {
	clientId, parser, _, _, abstract, err := inner.DeserializeParsedEOF(&msg)
	if err != nil {
		return fmt.Errorf("%w: deserializing ParsedEOF: %w", inner.ErrMalformed, err)
	}

	slog.Info("ParsedEOF received", "client", clientId, "parser", parser, "abstract", abstract)

	res, err := reducer.log.SentCount(clientId, strconv.Itoa(parser), abstract)
	if err != nil {
		return fmt.Errorf("saving ParsedEOF of client %s: %w", clientId, err)
	}
	return reducer.closeIfDone(clientId, res)
}

// encode effect of a batch: how many words then each word with its count
func encodeCounts(wordPair []inner.WordCountPair) []byte {
	w := binio.NewWriter()
	w.WriteUint32(uint32(len(wordPair)))
	for _, pair := range wordPair {
		w.WriteString(pair.Word)
		w.WriteUint32(pair.Count)
	}
	return w.Bytes()
}

// adds the counts of a saved batch to the client partial
func (reducer *Reducer) addCounts(clientId string, effect []byte) {
	p := reducer.getPartial(clientId)
	r := binio.NewReader(effect)
	for n := r.ReadUint32(); n > 0 && r.Err() == nil; n-- {
		word := r.ReadString()
		count := r.ReadUint32()
		if r.Err() == nil {
			p.wordsCount[word] += count
		}
	}
	if err := r.Err(); err != nil {
		slog.Error("corrupt top20_reducer effect, skipping the rest", "client", clientId, "err", err)
	}
}

// all batches recv -> sends the local top 20 and drops the client
// the top is the same on a retry and the join keeps one
// per reducer (little cost)
func (reducer *Reducer) closeIfDone(clientId string, res batchlog.Result) error {
	if !res.Complete {
		return nil
	}

	if err := reducer.sendTop20(clientId, reducer.getPartial(clientId)); err != nil {
		return err
	}
	slog.Info("client flushed", "client", clientId)

	if err := reducer.log.Finish(clientId); err != nil {
		return err
	}
	delete(reducer.clientPartials, clientId)
	return nil
}

func (reducer *Reducer) abortClient(clientId string) error {
	slog.Info("aborting client in top20_reducer", "event", "CLIENT_ABORT_PROPAGATED", "client", clientId, "targets", "top20_joiner")
	if err := reducer.log.Finish(clientId); err != nil {
		return err
	}
	delete(reducer.clientPartials, clientId)

	abortMsg, err := inner.SerializeClientAbort(clientId)
	if err != nil {
		return err
	}

	for j := 1; j <= reducer.joinAmount; j++ {
		key := fmt.Sprintf("%s_%d", reducer.joinPrefix, j)
		if err := reducer.joinExchange.SendWithKey(*abortMsg, key); err != nil {
			return err
		}
	}
	return nil
}

func (reducer *Reducer) sendTop20(clientId string, p *partial) error {
	const topSize = 20
	words := p.wordsCount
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

	msg, err := inner.SerializeTop20LocalBatch(clientId, reducer.id, top, true)
	if err != nil {
		return err
	}

	return reducer.joinExchange.SendWithKey(*msg, reducer.joinKey(clientId))
}

// routing client with hash: join ids go from 1 to joinAmount so
// each join listens to the key with its own id
func (reducer *Reducer) joinKey(clientId string) string {
	h := fnv.New32a()
	h.Write([]byte(clientId))
	return fmt.Sprintf("%s_%d", reducer.joinPrefix, h.Sum32()%uint32(reducer.joinAmount)+1)
}

func isSmaller(a model.Q4Result, bWord string, bCount uint32) bool {
	if a.Count != bCount {
		return a.Count > bCount
	}
	return a.Word < bWord
}

func (reducer *Reducer) getPartial(clientId string) *partial {
	p, ok := reducer.clientPartials[clientId]
	if !ok {
		p = &partial{wordsCount: make(map[string]uint32)}
		reducer.clientPartials[clientId] = p
	}
	return p
}

func (reducer *Reducer) closeAll() {
	if err := reducer.log.Close(); err != nil {
		slog.Error("while closing batchlog", "err", err)
	}
	middlewares := []middleware.Middleware{reducer.inputExchange, reducer.joinExchange}

	for _, m := range middlewares {
		err := m.Close()
		if err != nil {
			slog.Error("Closing middleware", "err", err)
		}
	}
}
