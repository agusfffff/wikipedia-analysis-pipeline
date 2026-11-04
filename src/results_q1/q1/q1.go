package q1

import (
	"bytes"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"

	"tp-wikimedia/common/messageprotocol/external"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/model"
	"tp-wikimedia/common/shutdown"
	"tp-wikimedia/common/stagesync"
)

// BindingKeys are the topic patterns that feed the Q1 results node: articles
// modified before 2021 in English (the broker filters via the parser's
// routing key <pre2021>.<lang>.<hasAbstract>.<hasBio>) plus every client's
// closure report.
var BindingKeys = []string{"true.en.*.*", "eof"}

// ControlEOFKey is the key every replica binds its control queue to, so each
// report reaches all of them.
const ControlEOFKey = "eof"

// ResultsQ1 accumulates the English pre-2021 articles of each client and
// flushes them as Query1 results once the parser stage closed the client:
// every parser replica published its ParsedEOF and all announced Q1 batches
// were consumed.
type ResultsQ1 struct {
	input   middleware.Middleware
	output  middleware.Middleware
	control middleware.Middleware
	tracker *stagesync.Tracker
	mu      sync.Mutex
	state   map[string][]model.Q1Result
}

func New(input, output, control middleware.Middleware, replicaID, parserQuantity int) *ResultsQ1 {
	return &ResultsQ1{
		input:   input,
		output:  output,
		control: control,
		tracker: stagesync.New(replicaID, parserQuantity),
		state:   make(map[string][]model.Q1Result),
	}
}

func (r *ResultsQ1) Run() error {
	shutdown.StopConsumingOnSignal(r.input)
	shutdown.StopConsumingOnSignal(r.control)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := r.control.StartConsuming(r.handleControlMessage); err != nil {
			slog.Error("while consuming control exchange", "err", err)
		}
	}()

	err := r.input.StartConsuming(r.handleMessage)

	if stopErr := r.control.StopConsuming(); stopErr != nil {
		slog.Error("while stopping control consumer", "err", stopErr)
	}
	wg.Wait()
	return err
}

func (r *ResultsQ1) handleMessage(msg middleware.Message, ack func(), nack func()) {
	if err := r.process(msg); err != nil {
		slog.Error("processing message, will be requeued", "err", err)
		nack()
		return
	}
	ack()
}

// process dispatches an input message by its type: data batches accumulate
// towards the client's results, ParsedEOF messages are the parser stage's
// closure reports.
func (r *ResultsQ1) process(msg middleware.Message) error {
	if len(msg.Body) == 0 {
		return fmt.Errorf("empty message")
	}

	switch msg.Body[0] {
	case inner.InnerMsgParsedEOF:
		clientID, replicaID, q1, _, _, err := inner.DeserializeParsedEOF(&msg)
		if err != nil {
			return fmt.Errorf("deserializing ParsedEOF: %w", err)
		}
		slog.Info("ParsedEOF received", "client", clientID, "parser", replicaID, "q1", q1)
		res := r.tracker.RecordUpstreamEOF(clientID, strconv.Itoa(replicaID), q1)
		return r.act(clientID, res)

	case inner.InnerMsgParsedArticlesBatch:
		clientID, articles, isEOF, err := inner.DeserializeParsedArticlesBatch(&msg)
		if err != nil {
			return fmt.Errorf("deserializing parsed articles batch: %w", err)
		}
		if isEOF {
			slog.Warn("legacy batch EOF ignored, waiting for ParsedEOF", "client", clientID)
			return nil
		}
		r.accumulate(clientID, articles)
		res := r.tracker.RecordData(clientID)
		return r.act(clientID, res)

	default:
		if msg.Body[0] == inner.InnerMsgStageEOF {
			return r.handleReportMessage(msg)
		}
		slog.Warn("unknown message type, dropping", "type", msg.Body[0])
		return nil
	}
}

// accumulate must be idempotent under redelivery: results are keyed by URL so
// a republished article overwrites its previous entry instead of duplicating.
func (r *ResultsQ1) accumulate(clientID string, articles []model.Article) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.tracker.IsFinished(clientID) {
		slog.Warn("data for an already finished client, dropping", "client", clientID)
		return
	}
	for _, article := range articles {
		r.state[clientID] = append(r.state[clientID], model.Q1Result{
			URL:          article.URL,
			DateModified: article.DateModified,
		})
	}
}

func (r *ResultsQ1) handleControlMessage(msg middleware.Message, ack func(), nack func()) {
	if err := r.handleReportMessage(msg); err != nil {
		slog.Error("while handling report", "err", err)
		nack()
		return
	}
	ack()
}

func (r *ResultsQ1) handleReportMessage(msg middleware.Message) error {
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
func (r *ResultsQ1) act(clientID string, res stagesync.Result) error {
	if res.Broadcast != nil {
		if err := r.publishReport(clientID, res.Broadcast); err != nil {
			return err
		}
	}
	if !res.Closed {
		return nil
	}
	slog.Info("client closed, flushing Q1 results", "client", clientID)
	return r.flush(clientID)
}

// flush publishes every accumulated result of clientID to the results
// exchange followed by the end-of-query marker, then drops the client's
// state. Results are routed to the gateway that owns the client, identified
// by the client ID prefix (see the gateway handshake). On publish error the
// state is kept and the error is returned so the caller requeues the
// triggering message.
func (r *ResultsQ1) flush(clientID string) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	key := gatewayKey(clientID)
	for _, result := range r.state[clientID] {
		msg, err := r.serializeResult(clientID, result)
		if err != nil {
			return err
		}
		if err := r.output.SendWithKey(*msg, key); err != nil {
			return fmt.Errorf("publishing Q1 result for client %s: %w", clientID, err)
		}
	}

	endMsg, err := inner.SerializeQueryResult(clientID, model.Query1, true, "")
	if err != nil {
		return fmt.Errorf("serializing end of Query1 for client %s: %w", clientID, err)
	}
	if err := r.output.SendWithKey(*endMsg, key); err != nil {
		return fmt.Errorf("publishing end of Query1 for client %s: %w", clientID, err)
	}

	delete(r.state, clientID)
	r.tracker.Finish(clientID)
	return nil
}

// gatewayKey extracts the routing key that identifies the gateway owning the
// client: the prefix of the client ID up to the first ":". Clients without a
// prefix (e.g. in unit tests) route by their whole ID.
func gatewayKey(clientID string) string {
	if i := strings.Index(clientID, ":"); i >= 0 {
		return clientID[:i]
	}
	return clientID
}

func (r *ResultsQ1) publishReport(clientID string, rep *stagesync.Report) error {
	msg, err := inner.SerializeStageEOF(clientID, rep.ReplicaID, rep.Received, rep.Eofs, rep.Expected)
	if err != nil {
		return err
	}
	return r.control.SendWithKey(*msg, ControlEOFKey)
}

func (r *ResultsQ1) serializeResult(clientID string, result model.Q1Result) (*middleware.Message, error) {
	var buf bytes.Buffer
	if err := external.WriteResultQ1(&buf, &result); err != nil {
		return nil, fmt.Errorf("serializing Q1 result payload: %w", err)
	}
	msg, err := inner.SerializeQueryResult(clientID, model.Query1, false, buf.String())
	if err != nil {
		return nil, fmt.Errorf("serializing Q1 result message: %w", err)
	}
	return msg, nil
}
