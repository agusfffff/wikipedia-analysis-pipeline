package filter

import (
	"fmt"
	"log/slog"
	"path/filepath"
	"strconv"
	"sync"

	"tp-wikimedia/common/client_record"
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
	Average      float64
	HasAvg       bool
	PendingClose bool
	Sent         uint32
}

func encodePersistedClient(w *state.Writer, p persistedClient) {
	w.WriteFloat64(p.Average)
	w.WriteBool(p.HasAvg)
	w.WriteBool(p.PendingClose)
	w.WriteUint32(p.Sent)
}

func decodePersistedClient(r *state.Reader) persistedClient {
	return persistedClient{
		Average:      r.ReadFloat64(),
		HasAvg:       r.ReadBool(),
		PendingClose: r.ReadBool(),
		Sent:         r.ReadUint32(),
	}
}

type AvgFilter struct {
	id                int
	countWordsAmount  int
	resultsQ5Quantity int
	inputQueue        middleware.Middleware
	promedioExchange  middleware.Middleware
	controlExchange   middleware.Middleware
	resultsQueue      middleware.Middleware
	mu                sync.Mutex
	tracker           *stagesync.Tracker
	clientsStore      *state.ClientStore[persistedClient]
	pending           *client_record.ClientRecord
	recentFinished    *state.ExpiringSet
	aborted           *state.ExpiringSet
	clients           map[string]*client
}

type client struct {
	mu           sync.Mutex
	average      float64
	hasAvg       bool
	pendingClose bool
	sent         uint32
	dirty        uint32
}

func NewFilter(config FilterConfig, inputQueue, promedioExchange, controlExchange, resultsQueue middleware.Middleware) *AvgFilter {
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
	recentFinished, err := state.NewExpiringSet(filepath.Join(dir, "finished_clients.bin"), state.DefaultEntryTTL)
	if err != nil {
		recentFinished, _ = state.NewExpiringSet("", state.DefaultEntryTTL)
	}
	aborted, err := state.NewExpiringSet(filepath.Join(dir, "aborted_clients.bin"), state.DefaultEntryTTL)
	if err != nil {
		aborted, _ = state.NewExpiringSet("", state.DefaultEntryTTL)
	}
	clients := make(map[string]*client)
	if loaded, err := clientsStore.LoadAll(); err == nil {
		for cid, snap := range loaded {
			clients[cid] = &client{
				average:      snap.Average,
				hasAvg:       snap.HasAvg,
				pendingClose: snap.PendingClose,
				sent:         snap.Sent,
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
		inputQueue:        inputQueue,
		promedioExchange:  promedioExchange,
		controlExchange:   controlExchange,
		resultsQueue:      resultsQueue,
		tracker:           tracker,
		clientsStore:      clientsStore,
		pending:           client_record.New(filepath.Join(dir, "pending")),
		recentFinished:    recentFinished,
		aborted:           aborted,
		clients:           clients,
	}
}

func (avgfilter *AvgFilter) Run() error {
	defer avgfilter.closeAll()
	defer avgfilter.flushState()
	shutdown.StopConsumingOnSignal(avgfilter.inputQueue)
	shutdown.StopConsumingOnSignal(avgfilter.controlExchange)
	shutdown.StopConsumingOnSignal(avgfilter.promedioExchange)

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		err := avgfilter.controlExchange.StartConsuming(func(msg middleware.Message, ack, nack func()) {
			avgfilter.handleControlMessage(msg, ack, nack)
		})
		if err != nil {
			slog.Error("While consuming control exchange", "err", err)
		}
	}()
	go func() {
		defer wg.Done()
		err := avgfilter.promedioExchange.StartConsuming(func(msg middleware.Message, ack, nack func()) {
			avgfilter.handleAvgMessage(msg, ack, nack)
		})
		if err != nil {
			slog.Error("While consuming promedio exchange", "err", err)
		}
	}()

	err := avgfilter.inputQueue.StartConsuming(func(msg middleware.Message, ack, nack func()) {
		avgfilter.handleMessage(msg, ack, nack)
	})

	if stopErr := avgfilter.controlExchange.StopConsuming(); stopErr != nil {
		slog.Error("While stopping control consumer", "err", stopErr)
	}
	if stopErr := avgfilter.promedioExchange.StopConsuming(); stopErr != nil {
		slog.Error("While stopping promedio consumer", "err", stopErr)
	}
	wg.Wait()
	return err
}

func (avgfilter *AvgFilter) handleMessage(msg middleware.Message, ack func(), nack func()) {
	if inner.MessageType(&msg) == inner.MsgClientAbort {
		clientId, err := inner.DeserializeClientAbort(&msg)
		if err != nil {
			slog.Error("While deserializing ClientAbort", "err", err)
			ack()
			return
		}
		if err := avgfilter.abortClient(clientId); err != nil {
			slog.Error("While aborting client", "client", clientId, "err", err)
			nack()
			return
		}
		ack()
		return
	}

	clientId, origin, seqNum, _, items, isEOF, expected, err := inner.DeserializeCountWordsBatchWithSeq(&msg)
	if err != nil {
		slog.Error("While deserializing count words batch", "client", clientId, "err", err)
		ack()
		return
	}
	if (avgfilter.aborted != nil && avgfilter.aborted.Has(clientId)) || (avgfilter.recentFinished != nil && avgfilter.recentFinished.Has(clientId)) {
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
		err = avgfilter.handleDataMessage(clientId, seqNum, items, msg.Body)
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
// finishes it if the average already arrived (or marks pendingClose to finish
// as soon as AverageBroadcast arrives).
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
	if !c.hasAvg {
		c.pendingClose = true
		_ = avgfilter.clientsStore.Save(clientId, persistedClient{
			Average:      c.average,
			HasAvg:       c.hasAvg,
			PendingClose: true,
			Sent:         c.sent,
		})
		c.mu.Unlock()
		return nil
	}
	err := avgfilter.finishClientLocked(c, clientId)
	c.mu.Unlock()
	if err != nil {
		return err
	}
	avgfilter.cleanupFinished(clientId)
	return nil
}

// must be called with c.mu held
func (avgfilter *AvgFilter) finishClientLocked(c *client, clientId string) error {
	msg, err := inner.SerializeCountWordsBatch(clientId, avgfilter.id, "", nil, true, c.sent)
	if err != nil {
		return err
	}
	if err := avgfilter.resultsQueue.SendWithKey(*msg, "1"); err != nil {
		return err
	}
	slog.Info("client finished", "client", clientId, "sent", c.sent)
	return nil
}

func (avgfilter *AvgFilter) cleanupFinished(clientId string) {
	_ = avgfilter.clientsStore.Drop(clientId)
	_ = avgfilter.pending.Drop(clientId)
	if avgfilter.recentFinished != nil {
		avgfilter.recentFinished.Add(clientId)
	}
	avgfilter.mu.Lock()
	delete(avgfilter.clients, clientId)
	avgfilter.mu.Unlock()
	avgfilter.tracker.Finish(clientId)
}

func (avgfilter *AvgFilter) abortClient(clientId string) error {
	if avgfilter.aborted != nil && !avgfilter.aborted.Add(clientId) {
		return nil
	}
	slog.Info("aborting client in filter_q5", "client", clientId)

	avgfilter.mu.Lock()
	delete(avgfilter.clients, clientId)
	_ = avgfilter.clientsStore.Drop(clientId)
	_ = avgfilter.pending.Drop(clientId)
	avgfilter.mu.Unlock()

	if avgfilter.recentFinished != nil {
		avgfilter.recentFinished.Remove(clientId)
	}
	avgfilter.tracker.Drop(clientId)

	abortMsg, err := inner.SerializeClientAbort(clientId)
	if err != nil {
		return err
	}
	for r := 1; r <= avgfilter.resultsQ5Quantity; r++ {
		if err := avgfilter.resultsQueue.SendWithKey(*abortMsg, strconv.Itoa(r)); err != nil {
			return err
		}
	}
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
			Average:      c.average,
			HasAvg:       c.hasAvg,
			PendingClose: c.pendingClose,
			Sent:         c.sent,
		})
		c.dirty = 0
	}
	return nil
}

func (avgfilter *AvgFilter) handleDataMessage(clientId string, seqNum uint32, items []inner.CountWordsPair, rawBody string) error {
	c := avgfilter.getClient(clientId)
	c.mu.Lock()
	defer c.mu.Unlock()

	if avgfilter.tracker.IsFinished(clientId) {
		slog.Warn("Data for an already finished client", "client", clientId)
		return nil
	}

	if !c.hasAvg {
		return avgfilter.pending.Append(clientId, []byte(rawBody))
	}

	return avgfilter.filterMessage(c, clientId, seqNum, items)
}

func (avgfilter *AvgFilter) handleAvgMessage(msg middleware.Message, ack func(), nack func()) {
	if inner.MessageType(&msg) == inner.MsgClientAbort {
		clientId, err := inner.DeserializeClientAbort(&msg)
		if err != nil {
			ack()
			return
		}
		if err := avgfilter.abortClient(clientId); err != nil {
			slog.Error("While aborting client on promedioExchange", "client", clientId, "err", err)
			nack()
			return
		}
		ack()
		return
	}

	clientId, average, err := inner.DeserializeAverageBroadcast(&msg)
	if err != nil {
		ack()
		return
	}
	if (avgfilter.aborted != nil && avgfilter.aborted.Has(clientId)) || (avgfilter.recentFinished != nil && avgfilter.recentFinished.Has(clientId)) || avgfilter.tracker.IsFinished(clientId) {
		ack()
		return
	}

	c := avgfilter.getClient(clientId)
	c.mu.Lock()
	if !c.hasAvg {
		c.average = average
		c.hasAvg = true

		err := avgfilter.pending.ForEach(clientId, func(rec []byte) error {
			_, _, seqNum, _, items, _, _, err := inner.DeserializeCountWordsBatchWithSeq(&middleware.Message{Body: string(rec)})
			if err != nil {
				return err
			}
			return avgfilter.filterMessage(c, clientId, seqNum, items)
		})
		if err != nil {
			c.hasAvg = false
			c.mu.Unlock()
			slog.Error("While flushing pending 2021 batches", "client", clientId, "err", err)
			nack()
			return
		}
		_ = avgfilter.pending.Drop(clientId)
		_ = avgfilter.clientsStore.Save(clientId, persistedClient{
			Average:      c.average,
			HasAvg:       true,
			PendingClose: c.pendingClose,
			Sent:         c.sent,
		})
	}

	if c.pendingClose {
		err := avgfilter.finishClientLocked(c, clientId)
		c.mu.Unlock()
		if err != nil {
			slog.Error("While finishing client after average arrived", "client", clientId, "err", err)
			nack()
			return
		}
		avgfilter.cleanupFinished(clientId)
		ack()
		return
	}
	c.mu.Unlock()
	ack()
}

func (avgfilter *AvgFilter) closeAll() {
	middlewares := []middleware.Middleware{avgfilter.inputQueue, avgfilter.controlExchange, avgfilter.promedioExchange, avgfilter.resultsQueue}
	for _, m := range middlewares {
		if err := m.Close(); err != nil {
			slog.Error("Closing filter middleware", "err", err)
		}
	}
}

func (avgfilter *AvgFilter) flushState() {
	avgfilter.mu.Lock()
	for cid, c := range avgfilter.clients {
		c.mu.Lock()
		if c.dirty > 0 {
			if err := avgfilter.clientsStore.Save(cid, persistedClient{
				Average:      c.average,
				HasAvg:       c.hasAvg,
				PendingClose: c.pendingClose,
				Sent:         c.sent,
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
