package q5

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

type ResultsQ5 struct {
	input   middleware.Middleware
	output  middleware.Middleware
	control middleware.Middleware
	tracker *stagesync.Tracker
	id      int
	total   int // replicas of this stage, announced in each query end
	mu      sync.Mutex
	results *client_record.ClientRecord
	aborted *state.ExpiringSet
}

func New(input, output, control middleware.Middleware, replicaID, filtersQuantity, resultsQuantity int) *ResultsQ5 {
	dir := state.ResolveDir("results_q5", replicaID)
	tracker, err := stagesync.NewPersistent(replicaID, filtersQuantity, filepath.Join(dir, "tracker"), stagesync.DefaultFlushEvery)
	if err != nil {
		slog.Error("failed to load stagesync state, starting fresh", "err", err)
		tracker = stagesync.New(replicaID, filtersQuantity)
	}
	aborted, err := state.NewExpiringSet(filepath.Join(dir, "aborted_clients.bin"), state.DefaultEntryTTL)
	if err != nil {
		aborted, _ = state.NewExpiringSet("", state.DefaultEntryTTL)
	}
	return &ResultsQ5{
		input:   input,
		output:  output,
		control: control,
		tracker: tracker,
		id:      replicaID,
		total:   resultsQuantity,
		results: client_record.New(dir),
		aborted: aborted,
	}
}

func (r *ResultsQ5) Run() error {
	defer func() {
		if err := r.tracker.Flush(); err != nil {
			slog.Error("while flushing tracker state", "err", err)
		}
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

func (r *ResultsQ5) handleMessage(msg middleware.Message, ack func(), nack func()) {
	if err := r.process(msg); err != nil {
		slog.Error("processing message, will be requeued", "err", err)
		nack()
		return
	}
	ack()
}

// process dispatches an input message: the filter replicas send the articles
// above the average as CountWords batches and, when the client closes, an EOF
// announcing how many batches each one sent.
func (r *ResultsQ5) process(msg middleware.Message) error {
	if len(msg.Body) == 0 {
		return fmt.Errorf("empty message")
	}

	switch msg.Body[0] {
	case inner.MsgCountWordsBatch:
		clientID, filterID, _, items, isEOF, expected, err := inner.DeserializeCountWordsBatch(&msg)
		if err != nil {
			return fmt.Errorf("deserializing count words batch: %w", err)
		}
		if r.aborted != nil && r.aborted.Has(clientID) {
			return nil
		}
		if isEOF {
			slog.Info("filter EOF received", "client", clientID, "filter", filterID, "expected", expected)
			// each filter replica sends its own EOF, so its id deduplicates redeliveries
			return r.act(clientID, r.tracker.RecordUpstreamEOF(clientID, strconv.Itoa(filterID), expected))
		}
		if err := r.accumulate(clientID, items); err != nil {
			return err
		}
		return r.act(clientID, r.tracker.RecordData(clientID))

	case inner.MsgClientAbort:
		clientID, err := inner.DeserializeClientAbort(&msg)
		if err != nil {
			return fmt.Errorf("deserializing ClientAbort: %w", err)
		}
		r.abortClient(clientID)
		return nil

	case inner.MsgStageEOF:
		return r.handleReportMessage(msg)

	default:
		slog.Warn("unknown message type, dropping", "type", msg.Body[0])
		return nil
	}
}

func (r *ResultsQ5) accumulate(clientID string, items []inner.CountWordsPair) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.tracker.IsFinished(clientID) || (r.aborted != nil && r.aborted.Has(clientID)) {
		slog.Warn("data for an already finished/aborted client, dropping", "client", clientID)
		return nil
	}
	for _, item := range items {
		var buf bytes.Buffer
		if err := external.WriteResultQ5(&buf, &model.Q5Result{URL: item.URL, WordCount: item.WordCount}); err != nil {
			return fmt.Errorf("serializing Q5 result payload: %w", err)
		}
		if err := r.results.Append(clientID, buf.Bytes()); err != nil {
			return fmt.Errorf("storing Q5 result for client %s: %w", clientID, err)
		}
	}
	return nil
}

func (r *ResultsQ5) handleControlMessage(msg middleware.Message, ack func(), nack func()) {
	if err := r.handleReportMessage(msg); err != nil {
		slog.Error("while handling report", "err", err)
		nack()
		return
	}
	ack()
}

func (r *ResultsQ5) handleReportMessage(msg middleware.Message) error {
	clientID, replicaID, received, eofs, expected, err := inner.DeserializeStageEOF(&msg)
	if err != nil {
		slog.Error("while deserializing report", "err", err)
		return nil
	}
	slog.Debug("report received", "client", clientID, "origin", replicaID, "received", received, "eofs", eofs, "expected", expected)

	res := r.tracker.HandleReport(clientID, stagesync.Report{ReplicaID: replicaID, Received: received, Eofs: eofs, Expected: expected})
	return r.act(clientID, res)
}

// act publishes the report broadcast and, when the tracker closed the client,
// flushes the accumulated results.
func (r *ResultsQ5) act(clientID string, res stagesync.Result) error {
	if res.Broadcast != nil {
		if err := r.publishReport(clientID, res.Broadcast); err != nil {
			return err
		}
	}
	if !res.Closed {
		return nil
	}
	slog.Info("client closed, flushing Q5 results", "client", clientID)
	return r.flush(clientID)
}

const resultBatchSize = 500

// flush publishes every accumulated result of clientID to the results
// exchange in batches followed by the end-of-query marker, then drops the
// client's state. Results are routed by clientID so any gateway currently
// serving the client can consume its queue. On publish error the state is
// kept and the error is returned so the caller requeues the triggering message.
func (r *ResultsQ5) flush(clientID string) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	var batch bytes.Buffer
	pending := 0
	var seq uint32
	send := func() error {
		seq++
		msg, err := inner.SerializeQueryResultWithSeq(clientID, model.Query5, r.id, seq, false, batch.String())
		if err != nil {
			return fmt.Errorf("serializing Q5 result message: %w", err)
		}
		if err := r.output.SendWithKey(*msg, clientID); err != nil {
			return fmt.Errorf("publishing Q5 batch for client %s: %w", clientID, err)
		}
		batch.Reset()
		pending = 0
		return nil
	}
	err := r.results.ForEach(clientID, func(payload []byte) error {
		batch.Write(payload)
		pending++
		if pending == resultBatchSize {
			return send()
		}
		return nil
	})
	if err == nil && pending > 0 {
		err = send()
	}
	if err != nil {
		return err
	}

	endMsg, err := inner.SerializeQueryEnd(clientID, model.Query5, r.id, r.total)
	if err != nil {
		return fmt.Errorf("serializing end of Query5 for client %s: %w", clientID, err)
	}
	if err := r.output.SendWithKey(*endMsg, clientID); err != nil {
		return fmt.Errorf("publishing end of Query5 for client %s: %w", clientID, err)
	}

	if err := r.results.Drop(clientID); err != nil {
		slog.Error("while dropping Q5 results", "client", clientID, "err", err)
	}
	r.tracker.Finish(clientID)
	return nil
}

func (r *ResultsQ5) publishReport(clientID string, rep *stagesync.Report) error {
	msg, err := inner.SerializeStageEOF(clientID, rep.ReplicaID, rep.Received, rep.Eofs, rep.Expected)
	if err != nil {
		return err
	}
	return r.control.SendWithKey(*msg, ControlEOFKey)
}

func (r *ResultsQ5) abortClient(clientID string) {
	if r.aborted != nil && !r.aborted.Add(clientID) {
		return
	}
	slog.Info("aborting client in results_q5", "client", clientID)
	r.mu.Lock()
	_ = r.results.Drop(clientID)
	r.mu.Unlock()
	r.tracker.Drop(clientID)
}
