package join

import (
	"bytes"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"tp-wikimedia/common/batchlog"
	"tp-wikimedia/common/binio"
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

// Join is the top20_joiner of a group of clients (the reducers pick it by hash
// of the client): it gets the local top 20 of every reducer (each one of its
// own partition of words) and saves it in batchlog with k = the reducer id.
// once every reducer sent its own, it merges them and sends the top 20 and the
// end of Q4 of the client to the results.
// the tops are rebuilt from the log after a restart.
type Join struct {
	inputExchange   middleware.Middleware
	resultsExchange middleware.Middleware
	log             *batchlog.Log
	clientWords     map[string]map[string]uint32 // client -> word -> count
}

func NewJoin(config JoinConfig, inputExchange, resultsExchange middleware.Middleware) (*Join, error) {
	join := &Join{
		inputExchange:   inputExchange,
		resultsExchange: resultsExchange,
		clientWords:     make(map[string]map[string]uint32),
	}
	log, err := batchlog.OpenOnePerUpstream(state.ResolveDir("top20_joiner", config.Id), config.ReducersAmount, join.add)
	if err != nil {
		return nil, fmt.Errorf("opening batchlog: %w", err)
	}
	join.log = log
	return join, nil
}

func (join *Join) Run() error {
	defer join.closeAll()
	shutdown.StopConsumingOnSignal(join.inputExchange)
	return join.inputExchange.StartConsuming(func(msg middleware.Message, ack, nack func()) {
		join.handleMessage(msg, ack, nack)
	})
}

func (join *Join) handleMessage(msg middleware.Message, ack func(), nack func()) {
	if inner.MessageType(&msg) == inner.MsgClientAbort {
		clientId, err := inner.DeserializeClientAbort(&msg)
		if err != nil {
			slog.Error("While deserializing ClientAbort", "err", err)
			ack()
			return
		}
		if err := join.abortClient(clientId); err != nil {
			slog.Error("While aborting client", "client", clientId, "err", err)
			nack()
			return
		}
		ack()
		return
	}

	clientId, replicaId, wordsCount, isEof, err := inner.DeserializeTop20LocalBatch(&msg)
	if err != nil {
		slog.Error("While deserializing sum partial", "err", err)
		ack()
		return
	}
	slog.Debug("partial received", "client", clientId, "origin", replicaId, "wordsCount", wordsCount, "isEof", isEof)

	res, err := join.addTop(clientId, replicaId, wordsCount)
	if err != nil {
		slog.Error("While saving top", "client", clientId, "err", err)
		nack()
		return
	}

	if err := join.closeIfDone(clientId, res); err != nil {
		slog.Error("While closing client", "client", clientId, "err", err)
		nack()
		return
	}

	ack()
}

// saves the top of a reducer before it counts: if saving fails the top is
// requeued and counted when it comes again. a repeated top is a duplicate
func (join *Join) addTop(clientId string, replicaId int, wordsCount []model.Q4Result) (batchlog.Result, error) {
	words := make(map[string]uint32, len(wordsCount))
	for _, wc := range wordsCount {
		words[wc.Word] = wc.Count
	}
	w := binio.NewWriter()
	w.WriteMapStringUint32(words)
	effect := w.Bytes()

	res, err := join.log.Batch(clientId, uint32(replicaId), effect)
	if err != nil {
		return res, err
	}
	if !res.Duplicate {
		join.add(clientId, effect)
	}
	return res, nil
}

// merges a saved top into the words of the client: each reducer has its own words
func (join *Join) add(clientId string, effect []byte) {
	r := binio.NewReader(effect)
	top := r.ReadMapStringUint32()
	if err := r.Err(); err != nil {
		slog.Error("corrupt top20_joiner effect, skipping", "client", clientId, "err", err)
		return
	}
	maps.Copy(join.wordsOf(clientId), top)
}

func (join *Join) wordsOf(clientId string) map[string]uint32 {
	words, ok := join.clientWords[clientId]
	if !ok {
		words = make(map[string]uint32)
		join.clientWords[clientId] = words
	}
	return words
}

func (join *Join) closeIfDone(clientId string, res batchlog.Result) error {
	if !res.Complete {
		return nil
	}

	if err := join.sendTop20(clientId, join.wordsOf(clientId)); err != nil {
		return err
	}
	slog.Info("client flushed", "client", clientId)
	return join.finish(clientId)
}

func (join *Join) abortClient(clientId string) error {
	slog.Info("aborting client in top20_joiner", "client", clientId)
	return join.finish(clientId)
}

// tombstones the client and drops its log: a late top is a duplicate
func (join *Join) finish(clientId string) error {
	if err := join.log.Finish(clientId); err != nil {
		return err
	}
	delete(join.clientWords, clientId)
	return nil
}

func (join *Join) sendTop20(clientId string, words map[string]uint32) error {
	const topSize = 20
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
	if err := join.log.Close(); err != nil {
		slog.Error("Closing batchlog", "err", err)
	}
	middlewares := []middleware.Middleware{join.inputExchange, join.resultsExchange}

	for _, m := range middlewares {
		err := m.Close()
		if err != nil {
			slog.Error("Closing middleware", "err", err)
		}
	}
}
