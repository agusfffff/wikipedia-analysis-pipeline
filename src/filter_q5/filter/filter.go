package filter

import (
	"fmt"
	"log/slog"
	"path/filepath"
	"strconv"
	"sync"

	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/shutdown"
	"tp-wikimedia/common/stagesync"
	"tp-wikimedia/common/state"
)

const ControlEOFKey = "eof"

type FilterConfig struct {
	Id                int
	MomHost           string
	MomPort           int
	Queue2021         string
	PromedioExchange  string
	CountWordsAmount  int
	FilterPrefix      string
	ControlExchange   string
	ResultsQueue      string
	ResultsQ5Quantity int
}

type persistedClient struct {
	Average  float64
	HasAvg   bool
	Finished bool
	Sent     uint32
}

func encodePersistedClient(w *state.Writer, p persistedClient) {
	w.WriteFloat64(p.Average)
	w.WriteBool(p.HasAvg)
	w.WriteBool(p.Finished)
	w.WriteUint32(p.Sent)
}

func decodePersistedClient(r *state.Reader) persistedClient {
	return persistedClient{
		Average:  r.ReadFloat64(),
		HasAvg:   r.ReadBool(),
		Finished: r.ReadBool(),
		Sent:     r.ReadUint32(),
	}
}

type AvgFilter struct {
	id                int
	countWordsAmount  int
	resultsQ5Quantity int
	promedioExchange  middleware.Middleware
	controlExchange   middleware.Middleware
	resultsQueue      middleware.Middleware
	queueFactory      QueueFactory
	mu                sync.Mutex
	tracker           *stagesync.Tracker
	clientsStore      *state.ClientStore[persistedClient]
	clients           map[string]*client
	clientsWg         sync.WaitGroup
}

type client struct {
	inputqueue middleware.Middleware
	mu         sync.Mutex
	average    float64
	hasAvg     bool
	finished   bool
	// batches sent to results_q5, announced in the EOF
	sent  uint32
	dirty uint32
}

type QueueFactory func(clientId string) (middleware.Middleware, error)

func NewFilter(config FilterConfig, queueFactory QueueFactory, promedioExchange middleware.Middleware, controlExchange middleware.Middleware, resultsQueue middleware.Middleware) *AvgFilter {
	resultsQ5Qty := config.ResultsQ5Quantity
	if resultsQ5Qty <= 0 {
		resultsQ5Qty = 1
	}
	dir := state.ResolveDir("filter_q5", config.Id)
	tracker, err := stagesync.NewPersistent(config.Id, config.CountWordsAmount, filepath.Join(dir, "tracker"), stagesync.DefaultFlushEvery)
	if err != nil {
		slog.Error("failed to load stagesync state, starting fresh", "err", err)
		tracker = stagesync.New(config.Id, config.CountWordsAmount)
	}
	clientsStore := state.NewClientStore[persistedClient](filepath.Join(dir, "clients"), encodePersistedClient, decodePersistedClient)
	clients := make(map[string]*client)
	if loaded, err := clientsStore.LoadAll(); err == nil {
		for cid, snap := range loaded {
			clients[cid] = &client{
				average:  snap.Average,
				hasAvg:   snap.HasAvg,
				finished: snap.Finished,
				sent:     snap.Sent,
			}
		}
		if len(clients) > 0 {
			slog.Info("recovered filter_q5 clients from disk", "clients", len(clients))
		}
	}
	return &AvgFilter{
		id:                config.Id,
		countWordsAmount:  config.CountWordsAmount,
		resultsQ5Quantity: resultsQ5Qty,
		promedioExchange:  promedioExchange,
		controlExchange:   controlExchange,
		resultsQueue:      resultsQueue,
		queueFactory:      queueFactory,
		tracker:           tracker,
		clientsStore:      clientsStore,
		clients:           clients,
	}
}

func (avgfilter *AvgFilter) Run() error {
	defer avgfilter.closeAll()
	defer avgfilter.flushState()
	shutdown.StopConsumingOnSignal(avgfilter.controlExchange)
	shutdown.StopConsumingOnSignal(avgfilter.promedioExchange)

	avgfilter.resumeRecoveredClients()
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		err := avgfilter.controlExchange.StartConsuming(func(msg middleware.Message, ack, nack func()) {
			avgfilter.handleControlMessage(msg, ack, nack)
		})
		if err != nil {
			slog.Error("While consuming control exchange", "err", err)
		}
	}()

	err := avgfilter.promedioExchange.StartConsuming(func(msg middleware.Message, ack, nack func()) {
		avgfilter.handleAvgMessage(msg, ack, nack)
	})

	avgfilter.stopClients()
	if stopErr := avgfilter.controlExchange.StopConsuming(); stopErr != nil {
		slog.Error("While stopping control consumer", "err", stopErr)
	}

	wg.Wait()
	avgfilter.clientsWg.Wait()
	return err
}

func (avgfilter *AvgFilter) stopClients() {
	avgfilter.mu.Lock()
	defer avgfilter.mu.Unlock()
	for clientId, c := range avgfilter.clients {
		c.mu.Lock()
		if c.inputqueue != nil {
			if err := c.inputqueue.StopConsuming(); err != nil {
				slog.Error("While stopping queue 2021", "client", clientId, "err", err)
			}
		}
		c.mu.Unlock()
	}
}

func (avgfilter *AvgFilter) handleMessage(msg middleware.Message, ack func(), nack func()) {
	clientId, origin, seqNum, _, items, isEOF, expected, err := inner.DeserializeCountWordsBatchWithSeq(&msg)
	if err != nil {
		slog.Error("While deserializing count words batch", "client", clientId, "err", err)
		ack()
		return
	}
	slog.Debug("batch received", "client", clientId, "origin", origin, "eof", isEOF, "articles", len(items))

	if isEOF {
		slog.Info("EOF received", "client", clientId, "expected", expected, "origin", origin)
		// each CountWords replica sends its own EOF, so origin deduplicates redeliveries
		res := avgfilter.tracker.RecordUpstreamEOF(clientId, strconv.Itoa(origin), expected)
		err = avgfilter.act(clientId, res)
	} else {
		err = avgfilter.handleDataMessage(clientId, seqNum, items)
		if err == nil {
			res := avgfilter.tracker.RecordData(clientId)
			err = avgfilter.act(clientId, res)
		}
	}
	if err != nil {
		slog.Error("While handling count words batch", "client", clientId, "err", err)
		nack()
		return
	}
	ack()
}

// handle the reports that every replica publishes with its received count
func (avgfilter *AvgFilter) handleControlMessage(msg middleware.Message, ack func(), nack func()) {
	clientId, replicaId, received, eofs, expected, err := inner.DeserializeStageEOF(&msg)
	if err != nil {
		slog.Error("While deserializing eof", "client", clientId, "err", err)
		ack()
		return
	}
	slog.Debug("report received", "client", clientId, "origin", replicaId, "received", received, "eofs", eofs, "expected", expected)

	res := avgfilter.tracker.HandleReport(clientId, stagesync.Report{ReplicaID: replicaId, Received: received, Eofs: eofs, Expected: expected})
	if err := avgfilter.act(clientId, res); err != nil {
		slog.Error("While handling control message", "client", clientId, "err", err)
		nack()
		return
	}
	ack()
}

// act publishes the report broadcast and, when the tracker closed the client,
// finishes it: every replica sends results_q5 its EOF with the batches it
// sent, and the client's queue 2021 is stopped and deleted.
func (avgfilter *AvgFilter) act(clientId string, res stagesync.Result) error {
	if res.Broadcast != nil {
		if err := avgfilter.sendReport(clientId, res.Broadcast); err != nil {
			return fmt.Errorf("while sending report: %w", err)
		}
	}
	if !res.Closed {
		return nil
	}

	c := avgfilter.getClient(clientId)
	c.mu.Lock()
	defer c.mu.Unlock()

	msg, err := inner.SerializeCountWordsBatch(clientId, avgfilter.id, "", nil, true, c.sent)
	if err != nil {
		return err
	}
	if err := avgfilter.resultsQueue.SendWithKey(*msg, "1"); err != nil {
		return err
	}
	slog.Info("client finished", "client", clientId, "sent", c.sent)
	c.finish(clientId)
	_ = avgfilter.clientsStore.Save(clientId, persistedClient{
		Average:  c.average,
		HasAvg:   c.hasAvg,
		Finished: true,
		Sent:     c.sent,
	})
	avgfilter.tracker.Finish(clientId)

	return nil
}

// publishes the count to every replica (including this one)
func (avgfilter *AvgFilter) sendReport(clientId string, r *stagesync.Report) error {
	message, err := inner.SerializeStageEOF(clientId, avgfilter.id, r.Received, r.Eofs, r.Expected)
	if err != nil {
		return err
	}

	return avgfilter.controlExchange.SendWithKey(*message, ControlEOFKey)
}

// sends results_q5 the articles above the average, must be called with c.mu held
func (avgfilter *AvgFilter) filterMessage(c *client, clientId string, seqNum uint32, items []inner.CountWordsPair) error {
	var above []inner.CountWordsPair
	for _, item := range items {
		if float64(item.WordCount) > c.average {
			above = append(above, item)
		}
	}
	if len(above) == 0 {
		return nil
	}

	msg, err := inner.SerializeCountWordsBatchWithSeq(clientId, avgfilter.id, seqNum, "2021", above, false, 0)
	if err != nil {
		return err
	}
	target := 1
	if seqNum > 0 && avgfilter.resultsQ5Quantity > 1 {
		target = int((seqNum-1)%uint32(avgfilter.resultsQ5Quantity)) + 1
	}
	if err := avgfilter.resultsQueue.SendWithKey(*msg, strconv.Itoa(target)); err != nil {
		return err
	}
	c.sent++
	c.dirty++
	if c.dirty >= stagesync.DefaultFlushEvery {
		_ = avgfilter.clientsStore.Save(clientId, persistedClient{
			Average:  c.average,
			HasAvg:   c.hasAvg,
			Finished: c.finished,
			Sent:     c.sent,
		})
		c.dirty = 0
	}
	return nil
}

func (avgfilter *AvgFilter) handleDataMessage(clientId string, seqNum uint32, items []inner.CountWordsPair) error {
	c := avgfilter.getClient(clientId)
	c.mu.Lock()
	defer c.mu.Unlock()

	if avgfilter.tracker.IsFinished(clientId) {
		slog.Warn("Data for an already finished client", "client", clientId)
		return nil
	}

	return avgfilter.filterMessage(c, clientId, seqNum, items)
}

func (c *client) finish(clientId string) {
	c.finished = true
	if c.inputqueue != nil {
		if err := c.inputqueue.StopConsuming(); err != nil {
			slog.Error("While stopping queue 2021", "client", clientId, "err", err)
		}
		if err := c.inputqueue.Delete(); err != nil {
			slog.Error("While deleting queue 2021", "client", clientId, "err", err)
		}

		if err := c.inputqueue.Close(); err != nil {
			slog.Error("While closing queue 2021", "client", clientId, "err", err)
		}
		c.inputqueue = nil
	}
}

func (avgfilter *AvgFilter) closeAll() {
	middlewares := []middleware.Middleware{avgfilter.controlExchange, avgfilter.promedioExchange, avgfilter.resultsQueue}
	avgfilter.mu.Lock()
	for _, c := range avgfilter.clients {
		c.mu.Lock()
		if c.inputqueue != nil {
			middlewares = append(middlewares, c.inputqueue)
		}
		c.mu.Unlock()
	}
	avgfilter.mu.Unlock()
	for _, m := range middlewares {
		err := m.Close()
		if err != nil {
			slog.Error("Closing filter middleware", "err", err)
		}
	}
}

func (avgfilter *AvgFilter) handleAvgMessage(msg middleware.Message, ack func(), nack func()) {
	clientId, average, err := inner.DeserializeAverageBroadcast(&msg)
	if err != nil {
		ack()
		return
	}
	c := avgfilter.getClient(clientId)
	c.mu.Lock()
	if c.finished || c.hasAvg {
		c.mu.Unlock()
		ack()
		return
	}

	queue, err := avgfilter.queueFactory(clientId)
	if err != nil {
		c.mu.Unlock()
		slog.Error("While creating queue 2021", "client", clientId, "err", err)
		nack()
		return
	}
	c.inputqueue = queue
	c.average = average
	c.hasAvg = true
	_ = avgfilter.clientsStore.Save(clientId, persistedClient{
		Average:  c.average,
		HasAvg:   true,
		Finished: false,
		Sent:     c.sent,
	})
	c.mu.Unlock()

	avgfilter.startQueueConsumer(clientId, c, queue)

	ack()
}

func (avgfilter *AvgFilter) startQueueConsumer(clientId string, c *client, queue middleware.Middleware) {
	avgfilter.clientsWg.Add(1)
	go func() {
		defer avgfilter.clientsWg.Done()
		err := queue.StartConsuming(func(msg middleware.Message, ack, nack func()) {
			avgfilter.handleMessage(msg, ack, nack)
		})

		c.mu.Lock()
		finished := c.finished
		c.mu.Unlock()
		if err != nil && !finished {
			slog.Error("While consuming queue 2021", "client", clientId, "err", err)
		}
	}()
}

func (avgfilter *AvgFilter) resumeRecoveredClients() {
	avgfilter.mu.Lock()
	defer avgfilter.mu.Unlock()
	for clientId, c := range avgfilter.clients {
		c.mu.Lock()
		if c.hasAvg && !c.finished && c.inputqueue == nil {
			queue, err := avgfilter.queueFactory(clientId)
			if err != nil {
				slog.Error("While resuming queue 2021 after restart", "client", clientId, "err", err)
				c.mu.Unlock()
				continue
			}
			c.inputqueue = queue
			slog.Info("resuming queue 2021 consumer after restart", "client", clientId, "average", c.average, "sent", c.sent)
			avgfilter.startQueueConsumer(clientId, c, queue)
		}
		c.mu.Unlock()
	}
}

func (avgfilter *AvgFilter) flushState() {
	avgfilter.mu.Lock()
	for cid, c := range avgfilter.clients {
		c.mu.Lock()
		if !c.finished && c.dirty > 0 {
			if err := avgfilter.clientsStore.Save(cid, persistedClient{
				Average:  c.average,
				HasAvg:   c.hasAvg,
				Finished: c.finished,
				Sent:     c.sent,
			}); err != nil {
				slog.Error("while saving filter_q5 client state", "client", cid, "err", err)
			}
			c.dirty = 0
		}
		c.mu.Unlock()
	}
	avgfilter.mu.Unlock()
	if err := avgfilter.tracker.Flush(); err != nil {
		slog.Error("while flushing tracker state", "err", err)
	}
}

func (avgfilter *AvgFilter) getClient(clientId string) *client {
	avgfilter.mu.Lock()
	defer avgfilter.mu.Unlock()
	c, ok := avgfilter.clients[clientId]
	if !ok {
		c = &client{}
		avgfilter.clients[clientId] = c
	}
	return c
}
