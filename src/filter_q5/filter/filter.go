package filter

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"strconv"
	"sync"

	"tp-wikimedia/common/batchlog"
	"tp-wikimedia/common/binio"
	"tp-wikimedia/common/messageprotocol/external"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/model"
	"tp-wikimedia/common/shutdown"
	"tp-wikimedia/common/state"
)

type FilterConfig struct {
	Id               int
	MomHost          string
	MomPort          int
	Queue2021        string
	PromedioExchange string
	ResultsExchange  string
	FilterQuantity   int
	ParserQuantity   int
	StateDir         string
}

// the average of a client, saved apart from batchlog (it comes only once)
type client struct {
	average    float64
	hasAverage bool
}

// AvgFilter: it gets batches k of articles from 2021 on, with the word count
// of each one, and saves each one in batchlog. it also gets the average of
// the client from avg_joiner.
// once every parser replica sent its ParsedEOF, all of the batches arrived
// and the average is here, it publishes the articles above the average to
// the client
type AvgFilter struct {
	id               int
	replicas         int // replicas of this stage
	inputQueue       middleware.Middleware
	promedioExchange middleware.Middleware
	output           middleware.Middleware
	mu               sync.Mutex
	log              *batchlog.Log
	averages         *state.ClientStore[float64]
	clients          map[string]*client
}

func NewFilter(config FilterConfig, inputQueue, promedioExchange, output middleware.Middleware) (*AvgFilter, error) {
	dir := config.StateDir
	if dir == "" {
		dir = state.ResolveDir("filter_q5", config.Id)
	}

	replicas := max(config.FilterQuantity, 1)
	filter := &AvgFilter{
		id:               config.Id,
		replicas:         replicas,
		inputQueue:       inputQueue,
		promedioExchange: promedioExchange,
		output:           output,
		averages:         state.NewClientStore(filepath.Join(dir, "average"), encodeAverage, decodeAverage),
		clients:          make(map[string]*client),
	}

	log, err := batchlog.Open(dir, max(config.ParserQuantity, 1), replicas, func(string, []byte) {})
	if err != nil {
		return nil, fmt.Errorf("opening batchlog: %w", err)
	}
	filter.log = log

	if err := filter.loadAverages(); err != nil {
		_ = log.Close()
		return nil, err
	}
	return filter, nil
}

func encodeAverage(w *state.Writer, average float64) {
	w.WriteFloat64(average)
}

func decodeAverage(r *state.Reader) float64 {
	return r.ReadFloat64()
}

// the averages saved before the restart. the one of a finished client is left
// over: it is dropped
func (filter *AvgFilter) loadAverages() error {
	averages, err := filter.averages.LoadAll()
	if err != nil {
		return fmt.Errorf("loading averages: %w", err)
	}

	for clientId, average := range averages {
		if filter.log.Finished(clientId) {
			_ = filter.averages.Drop(clientId)
			continue
		}
		c := filter.getClient(clientId)
		c.average, c.hasAverage = average, true
	}
	return nil
}

func (filter *AvgFilter) Run() error {
	defer filter.closeAll()
	shutdown.StopConsumingOnSignal(filter.inputQueue)
	shutdown.StopConsumingOnSignal(filter.promedioExchange)

	var wg sync.WaitGroup
	wg.Go(func() {
		if err := filter.promedioExchange.StartConsuming(filter.handleMessage); err != nil {
			slog.Error("While consuming promedio exchange", "err", err)
		}
	})

	err := filter.inputQueue.StartConsuming(filter.handleMessage)

	if stopErr := filter.promedioExchange.StopConsuming(); stopErr != nil {
		slog.Error("While stopping promedio consumer", "err", stopErr)
	}
	wg.Wait()
	return err
}

func (filter *AvgFilter) handleMessage(msg middleware.Message, ack func(), nack func()) {
	err := filter.process(msg)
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

func (filter *AvgFilter) process(msg middleware.Message) error {
	if len(msg.Body) == 0 {
		return fmt.Errorf("%w: empty", inner.ErrMalformed)
	}

	filter.mu.Lock()
	defer filter.mu.Unlock()

	switch msg.Body[0] {
	case inner.MsgCountWordsBatch:
		return filter.handleDataMessage(msg)
	case inner.MsgParsedEOF:
		return filter.handleParsedEOF(msg)
	case inner.MsgAverageBroadcast:
		return filter.handleAverage(msg)
	case inner.MsgClientAbort:
		clientId, err := inner.DeserializeClientAbort(&msg)
		if err != nil {
			return fmt.Errorf("%w: deserializing ClientAbort: %w", inner.ErrMalformed, err)
		}
		return filter.handleAbort(clientId)
	default:
		slog.Warn("unknown message type, dropping", "type", msg.Body[0])
		return nil
	}
}

// batch k from count_words: logs its 2021 articles
func (filter *AvgFilter) handleDataMessage(msg middleware.Message) error {
	clientId, origin, k, _, items, _, _, err := inner.DeserializeCountWordsBatchWithSeq(&msg)
	if err != nil {
		return fmt.Errorf("%w: deserializing count words batch: %w", inner.ErrMalformed, err)
	}

	slog.Debug("batch received", "client", clientId, "origin", origin, "k", k, "articles", len(items))

	res, err := filter.log.Batch(clientId, k, encodeEffect(items))
	if err != nil {
		return fmt.Errorf("saving batch %d of client %s: %w", k, clientId, err)
	}
	return filter.closeIfComplete(clientId, res.Complete)
}

func (filter *AvgFilter) handleParsedEOF(msg middleware.Message) error {
	clientId, parser, _, _, abstract, err := inner.DeserializeParsedEOF(&msg)
	if err != nil {
		return fmt.Errorf("%w: deserializing ParsedEOF: %w", inner.ErrMalformed, err)
	}

	slog.Info("ParsedEOF received", "client", clientId, "parser", parser, "abstract", abstract)

	res, err := filter.log.SentCount(clientId, strconv.Itoa(parser), abstract)
	if err != nil {
		return fmt.Errorf("saving ParsedEOF of client %s: %w", clientId, err)
	}
	return filter.closeIfComplete(clientId, res.Complete)
}

// the average of the client, from avg_joiner
// it comes only once, so it is saved before the ack
func (filter *AvgFilter) handleAverage(msg middleware.Message) error {
	clientId, average, err := inner.DeserializeAverageBroadcast(&msg)
	if err != nil {
		return fmt.Errorf("%w: deserializing average: %w", inner.ErrMalformed, err)
	}
	if filter.log.Finished(clientId) {
		return nil
	}

	c := filter.getClient(clientId)
	if !c.hasAverage {
		if err := filter.averages.Save(clientId, average); err != nil {
			return fmt.Errorf("saving average of client %s: %w", clientId, err)
		}
		c.average, c.hasAverage = average, true
		slog.Info("average received", "client", clientId, "average", average)
	}
	return filter.closeIfComplete(clientId, filter.log.Complete(clientId))
}

func (filter *AvgFilter) handleAbort(clientId string) error {
	slog.Info("aborting client in filter_q5", "event", "CLIENT_ABORT_APPLIED", "client", clientId)
	return filter.drop(clientId)
}

// with the average and the client complete: publishes its results
func (filter *AvgFilter) closeIfComplete(clientId string, complete bool) error {
	if filter.log.Finished(clientId) {
		return nil // a late copy: nothing to send and no state to create
	}
	c := filter.getClient(clientId)
	if !c.hasAverage || !complete {
		return nil
	}
	slog.Info("client complete, publishing Q5 results", "client", clientId, "average", c.average)
	return filter.flush(clientId, c.average)
}

// publishes one result message per saved batch, then the end of query, then
// drops the client. SendPending skips batches confirmed
func (filter *AvgFilter) flush(clientId string, average float64) error {
	err := filter.log.SendPending(clientId, func(k uint32, effect []byte) error {
		return filter.sendResult(clientId, k, average, effect)
	})
	if err != nil {
		return fmt.Errorf("publishing Q5 results of client %s: %w", clientId, err)
	}
	if err := filter.sendQueryEnd(clientId); err != nil {
		return err
	}
	return filter.drop(clientId)
}

// result of batch k, with seq = k: only its articles above the average.
// a batch left empty is not sent
func (filter *AvgFilter) sendResult(clientId string, k uint32, average float64, effect []byte) error {
	items, err := decodeEffect(effect)
	if err != nil {
		return fmt.Errorf("decoding batch %d: %w", k, err)
	}

	var above []inner.CountWordsPair
	for _, item := range items {
		if float64(item.WordCount) > average {
			above = append(above, item)
		}
	}
	if len(above) == 0 {
		return nil
	}

	payload, err := encodeResults(above)
	if err != nil {
		return err
	}

	msg, err := inner.SerializeQueryResultWithSeq(clientId, model.Query5, filter.id, k, false, string(payload))
	if err != nil {
		return fmt.Errorf("serializing Q5 result message: %w", err)
	}
	return filter.output.SendWithKey(*msg, clientId)
}

func (filter *AvgFilter) sendQueryEnd(clientId string) error {
	endMsg, err := inner.SerializeQueryEnd(clientId, model.Query5, filter.id, filter.replicas)
	if err != nil {
		return fmt.Errorf("serializing end of Query5 for client %s: %w", clientId, err)
	}

	if err := filter.output.SendWithKey(*endMsg, clientId); err != nil {
		return fmt.Errorf("publishing end of Query5 for client %s: %w", clientId, err)
	}
	return nil
}

// finishes the client in batchlog, then drops its average: if it dies in
// between, the next start drops the average of the finished client
func (filter *AvgFilter) drop(clientId string) error {
	if err := filter.log.Finish(clientId); err != nil {
		return err
	}

	if err := filter.averages.Drop(clientId); err != nil {
		slog.Error("while dropping the average", "client", clientId, "err", err)
	}
	delete(filter.clients, clientId)
	return nil
}

// effect of a batch: its 2021 articles
func encodeEffect(items []inner.CountWordsPair) []byte {
	w := binio.NewWriter()
	w.WriteUint32(uint32(len(items)))
	for _, item := range items {
		w.WriteString(item.URL)
		w.WriteUint32(item.WordCount)
	}
	return w.Bytes()
}

func decodeEffect(effect []byte) ([]inner.CountWordsPair, error) {
	r := binio.NewReader(effect)
	n := r.ReadUint32()
	var items []inner.CountWordsPair
	for ; n > 0 && r.Err() == nil; n-- {
		items = append(items, inner.CountWordsPair{URL: r.ReadString(), WordCount: r.ReadUint32()})
	}
	return items, r.Err()
}

func encodeResults(items []inner.CountWordsPair) ([]byte, error) {
	var payload bytes.Buffer
	for _, item := range items {
		if err := external.WriteResultQ5(&payload, &model.Q5Result{URL: item.URL, WordCount: item.WordCount}); err != nil {
			return nil, fmt.Errorf("serializing Q5 result: %w", err)
		}
	}
	return payload.Bytes(), nil
}

func (filter *AvgFilter) getClient(clientId string) *client {
	c, ok := filter.clients[clientId]
	if !ok {
		c = &client{}
		filter.clients[clientId] = c
	}
	return c
}

func (filter *AvgFilter) closeAll() {
	if err := filter.log.Close(); err != nil {
		slog.Error("while closing batchlog", "err", err)
	}
	middlewares := []middleware.Middleware{filter.inputQueue, filter.promedioExchange, filter.output}
	for _, m := range middlewares {
		if err := m.Close(); err != nil {
			slog.Error("Closing filter middleware", "err", err)
		}
	}
}
