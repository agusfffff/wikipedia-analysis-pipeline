package q2

import (
	"bytes"
	"fmt"
	"log/slog"
	"path/filepath"
	"strconv"
	"sync"

	"tp-wikimedia/common/client_record"
	"tp-wikimedia/common/messageprotocol/external"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/model"
	"tp-wikimedia/common/shutdown"
	"tp-wikimedia/common/stagesync"
	"tp-wikimedia/common/state"
)

// ControlEOFKey is the key every replica binds its control queue to, so each
// report reaches all of them.
const ControlEOFKey = "eof"

// ResultsQ2 accumulates the biography articles with their downloaded images
// of each client and flushes them as Query2 results once the parser stage
// closed the client: every parser replica's closure report passed through
// the downloader to this node's queue, and each replica of this node saw
// them all through the control broadcast. The closure reports announce how
// many batches each parser published for Q2; this node closes the client
// when every report arrived and the messages it counted match the announced
// total.
type ResultsQ2 struct {
	input     middleware.Middleware
	output    middleware.Middleware
	control   middleware.Middleware
	tracker   *stagesync.Tracker
	id        int
	total     int // replicas of this stage, announced in each query end
	mu        sync.Mutex
	results   *client_record.ClientRecord
	seenStore *state.ClientStore[map[string]bool]
	seen      map[string]map[string]struct{}
	seenDirty map[string]uint32
	aborted   *state.ExpiringSet
}

func New(input, output, control middleware.Middleware, replicaID, parserQuantity, resultsQuantity int) *ResultsQ2 {
	dir := state.ResolveDir("results_q2", replicaID)
	tracker, err := stagesync.NewPersistent(replicaID, parserQuantity, filepath.Join(dir, "tracker"), stagesync.DefaultFlushEvery)
	if err != nil {
		slog.Error("failed to load stagesync state, starting fresh", "err", err)
		tracker = stagesync.New(replicaID, parserQuantity)
	}
	seenStore := state.NewClientStore[map[string]bool](filepath.Join(dir, "seen"), state.EncodeMapStringBool, state.DecodeMapStringBool)
	seen := make(map[string]map[string]struct{})
	if loaded, err := seenStore.LoadAll(); err == nil {
		for cid, urls := range loaded {
			set := make(map[string]struct{}, len(urls))
			for u := range urls {
				set[u] = struct{}{}
			}
			seen[cid] = set
		}
	}
	aborted, err := state.NewExpiringSet(filepath.Join(dir, "aborted_clients.bin"), state.DefaultEntryTTL)
	if err != nil {
		aborted, _ = state.NewExpiringSet("", state.DefaultEntryTTL)
	}
	return &ResultsQ2{
		input:     input,
		output:    output,
		control:   control,
		tracker:   tracker,
		id:        replicaID,
		total:     resultsQuantity,
		results:   client_record.New(dir),
		seenStore: seenStore,
		seen:      seen,
		seenDirty: make(map[string]uint32),
		aborted:   aborted,
	}
}

func (r *ResultsQ2) Run() error {
	defer func() {
		r.flushState()
	}()
	shutdown.StopConsumingOnSignal(r.input)
	shutdown.StopConsumingOnSignal(r.control)

	var wg sync.WaitGroup
	wg.Go(func() {
		if err := r.control.StartConsuming(r.handleControlMessage); err != nil {
			slog.Error("while consuming control exchange", "err", err)
		}
	})

	err := r.input.StartConsuming(r.handleMessage)

	if stopErr := r.control.StopConsuming(); stopErr != nil {
		slog.Error("while stopping control consumer", "err", stopErr)
	}
	wg.Wait()
	return err
}

func (r *ResultsQ2) handleMessage(msg middleware.Message, ack func(), nack func()) {
	if err := r.process(msg); err != nil {
		slog.Error("processing message, will be requeued", "err", err)
		nack()
		return
	}
	ack()
}

// process dispatches an input message by its type: Q2 results accumulate
// towards the client's results, StageEOF messages are the downloader stage's
// closure reports.
func (r *ResultsQ2) process(msg middleware.Message) error {
	if len(msg.Body) == 0 {
		return fmt.Errorf("empty message")
	}

	switch msg.Body[0] {
	case inner.MsgQueryResult:
		clientID, queryID, isEnd, payload, err := inner.DeserializeQueryResult(&msg)
		if err != nil {
			return fmt.Errorf("deserializing query result: %w", err)
		}
		if r.aborted != nil && r.aborted.Has(clientID) {
			return nil
		}
		if queryID != model.Query2 {
			slog.Warn("result for another query, dropping", "client", clientID, "query", queryID)
			return nil
		}
		if isEnd {
			slog.Warn("end marker received upstream, ignoring", "client", clientID)
			return nil
		}
		if err := r.accumulate(clientID, payload); err != nil {
			return err
		}
		res := r.tracker.RecordData(clientID)
		return r.act(clientID, res)

	case inner.MsgParsedEOF:
		clientID, replicaID, _, bio, _, err := inner.DeserializeParsedEOF(&msg)
		if err != nil {
			return fmt.Errorf("deserializing ParsedEOF: %w", err)
		}
		if r.aborted != nil && r.aborted.Has(clientID) {
			return nil
		}
		slog.Info("ParsedEOF received", "client", clientID, "parser", replicaID, "bio", bio)
		// the closure report is forwarded to every replica through the control
		// broadcast (see act), so each one can match the announced batch
		// count against the messages it received
		res := r.tracker.RecordUpstreamEOF(clientID, strconv.Itoa(replicaID), bio)
		return r.act(clientID, res)

	case inner.MsgClientAbort:
		clientID, err := inner.DeserializeClientAbort(&msg)
		if err != nil {
			return fmt.Errorf("deserializing ClientAbort: %w", err)
		}
		r.abortClient(clientID)
		return nil

	default:
		slog.Warn("unknown message type, dropping", "type", msg.Body[0])
		return nil
	}
}

// accumulate must be idempotent under redelivery: results are keyed by URL so
// a republished result is stored only once.
func (r *ResultsQ2) accumulate(clientID, payload string) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.tracker.IsFinished(clientID) || (r.aborted != nil && r.aborted.Has(clientID)) {
		slog.Warn("data for an already finished/aborted client, dropping", "client", clientID)
		return nil
	}

	reader := bytes.NewReader([]byte(payload))
	for reader.Len() > 0 {
		if _, err := external.ReadMsgType(reader); err != nil {
			return fmt.Errorf("reading result payload: %w", err)
		}
		result, err := external.ReadResultQ2(reader)
		if err != nil {
			return fmt.Errorf("decoding Q2 result payload: %w", err)
		}
		if err := r.store(clientID, result); err != nil {
			return err
		}
	}
	if r.seenDirty[clientID] >= stagesync.DefaultFlushEvery {
		r.saveSeenLocked(clientID)
	}
	return nil
}

func (r *ResultsQ2) store(clientID string, result *model.Q2Result) error {
	seen, ok := r.seen[clientID]
	if !ok {
		seen = make(map[string]struct{})
		r.seen[clientID] = seen
	}
	if _, dup := seen[result.URL]; dup {
		return nil
	}

	var buf bytes.Buffer
	if err := external.WriteResultQ2(&buf, result); err != nil {
		return fmt.Errorf("serializing Q2 result payload: %w", err)
	}
	if err := r.results.Append(clientID, buf.Bytes()); err != nil {
		return fmt.Errorf("storing Q2 result for client %s: %w", clientID, err)
	}
	seen[result.URL] = struct{}{}
	r.seenDirty[clientID]++
	return nil
}

func (r *ResultsQ2) saveSeenLocked(clientID string) {
	urls := r.seen[clientID]
	snap := make(map[string]bool, len(urls))
	for u := range urls {
		snap[u] = true
	}
	if err := r.seenStore.Save(clientID, snap); err != nil {
		slog.Error("while saving seen state", "client", clientID, "err", err)
		return
	}
	r.seenDirty[clientID] = 0
}

func (r *ResultsQ2) handleControlMessage(msg middleware.Message, ack func(), nack func()) {
	if err := r.handleReportMessage(msg); err != nil {
		slog.Error("while handling report", "err", err)
		nack()
		return
	}
	ack()
}

func (r *ResultsQ2) handleReportMessage(msg middleware.Message) error {
	clientID, replicaID, received, eofs, expected, err := inner.DeserializeStageEOF(&msg)
	if err != nil {
		slog.Error("while deserializing report", "client", clientID, "err", err)
		return nil
	}
	slog.Debug("report received", "client", clientID, "origin", replicaID, "received", received, "eofs", eofs, "expected", expected)

	res := r.tracker.HandleReport(clientID, stagesync.Report{ReplicaID: replicaID, Received: received, Eofs: eofs, Expected: expected})
	return r.act(clientID, res)
}

// act publishes the report broadcast and, when the tracker closed the client,
// flushes the accumulated results.
func (r *ResultsQ2) act(clientID string, res stagesync.Result) error {
	if res.Broadcast != nil {
		if err := r.publishReport(clientID, res.Broadcast); err != nil {
			return err
		}
	}
	if !res.Closed {
		return nil
	}
	slog.Info("client closed, flushing Q2 results", "client", clientID)
	return r.flush(clientID)
}

// flush publishes every accumulated result of clientID to the results
// exchange followed by the end-of-query marker, then drops the client's
// state. Results are routed by clientID so any gateway currently serving the
// client can consume its queue. On publish error the state is kept and the
// error is returned so the caller requeues the triggering message.
func (r *ResultsQ2) flush(clientID string) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	var seq uint32
	err := r.results.ForEach(clientID, func(payload []byte) error {
		seq++
		msg, err := inner.SerializeQueryResultWithSeq(clientID, model.Query2, r.id, seq, false, string(payload))
		if err != nil {
			return fmt.Errorf("serializing Q2 result message: %w", err)
		}
		if err := r.output.SendWithKey(*msg, clientID); err != nil {
			return fmt.Errorf("publishing Q2 result for client %s: %w", clientID, err)
		}
		return nil
	})
	if err != nil {
		return err
	}

	endMsg, err := inner.SerializeQueryEnd(clientID, model.Query2, r.id, r.total)
	if err != nil {
		return fmt.Errorf("serializing end of Query2 for client %s: %w", clientID, err)
	}
	if err := r.output.SendWithKey(*endMsg, clientID); err != nil {
		return fmt.Errorf("publishing end of Query2 for client %s: %w", clientID, err)
	}

	if err := r.results.Drop(clientID); err != nil {
		slog.Error("while dropping Q2 results", "client", clientID, "err", err)
	}
	_ = r.seenStore.Drop(clientID)
	delete(r.seen, clientID)
	delete(r.seenDirty, clientID)
	r.tracker.Finish(clientID)
	return nil
}

func (r *ResultsQ2) flushState() {
	r.mu.Lock()
	for cid := range r.seen {
		if r.seenDirty[cid] == 0 {
			continue
		}
		r.saveSeenLocked(cid)
	}
	r.mu.Unlock()
	if err := r.tracker.Flush(); err != nil {
		slog.Error("while flushing tracker state", "err", err)
	}
}

func (r *ResultsQ2) publishReport(clientID string, rep *stagesync.Report) error {
	msg, err := inner.SerializeStageEOF(clientID, rep.ReplicaID, rep.Received, rep.Eofs, rep.Expected)
	if err != nil {
		return err
	}
	return r.control.SendWithKey(*msg, ControlEOFKey)
}

func (r *ResultsQ2) abortClient(clientID string) {
	if r.aborted != nil && !r.aborted.Add(clientID) {
		return
	}
	slog.Info("aborting client in results_q2", "client", clientID)
	r.mu.Lock()
	_ = r.results.Drop(clientID)
	_ = r.seenStore.Drop(clientID)
	delete(r.seen, clientID)
	delete(r.seenDirty, clientID)
	r.mu.Unlock()
	r.tracker.Drop(clientID)
}
