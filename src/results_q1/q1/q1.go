package q1

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"strconv"

	"tp-wikimedia/common/batchlog"
	"tp-wikimedia/common/messageprotocol/external"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/model"
	"tp-wikimedia/common/shutdown"
)

// ResultsQ1 saves the Q1 results in batchlog and, once every parser replica
// sent its ParsedEOF (how many Q1 batches it sent to this replica) and all of
// them arrived, publishes results
//
// the parser is deterministic: a redelivered batch k comes back with the same
// articles. batchlog keeps the first k saved and drops the copy, so the client
// gets each batch once
type ResultsQ1 struct {
	input    middleware.Middleware
	output   middleware.Middleware
	log      *batchlog.Log
	id       int
	replicas int // replicas of this stage: the gateway waits for a query end from each one
}

func New(input, output middleware.Middleware, dir string, replicaID, parserQuantity, resultsQuantity int) (*ResultsQ1, error) {
	log, err := batchlog.Open(dir, parserQuantity, resultsQuantity, func(string, []byte) {})
	if err != nil {
		return nil, fmt.Errorf("opening batchlog: %w", err)
	}
	return &ResultsQ1{input: input, output: output, log: log, id: replicaID, replicas: resultsQuantity}, nil
}

func (r *ResultsQ1) Run() error {
	defer func() {
		if err := r.log.Close(); err != nil {
			slog.Error("while closing batchlog", "err", err)
		}
	}()
	shutdown.StopConsumingOnSignal(r.input)
	return r.input.StartConsuming(r.handleMessage)
}

func (r *ResultsQ1) handleMessage(msg middleware.Message, ack func(), nack func()) {
	err := r.process(msg)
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

func (r *ResultsQ1) process(msg middleware.Message) error {
	if len(msg.Body) == 0 {
		return fmt.Errorf("%w: empty", inner.ErrMalformed)
	}

	switch msg.Body[0] {
	case inner.MsgParsedArticlesBatch:
		return r.handleBatch(msg)
	case inner.MsgParsedEOF:
		return r.handleParsedEOF(msg)
	case inner.MsgClientAbort:
		return r.handleAbort(msg)
	default:
		slog.Warn("unknown message type, dropping", "type", msg.Body[0])
		return nil
	}
}

// batch k from the parser: its effect is the Q1 results of its articles
func (r *ResultsQ1) handleBatch(msg middleware.Message) error {
	clientID, _, k, articles, isEOF, err := inner.DeserializeParsedArticlesBatchWithSeq(&msg)
	if err != nil {
		return fmt.Errorf("%w: deserializing parsed articles batch: %w", inner.ErrMalformed, err)
	}
	if isEOF {
		slog.Warn("legacy batch EOF ignored, waiting for ParsedEOF", "client", clientID)
		return nil
	}
	effect, err := encodeResults(articles)
	if err != nil {
		return err
	}
	res, err := r.log.Batch(clientID, k, effect)
	if err != nil {
		return fmt.Errorf("saving batch %d of client %s: %w", k, clientID, err)
	}
	return r.closeIfComplete(clientID, res)
}

// how many Q1 batches a parser replica sent to this replica
func (r *ResultsQ1) handleParsedEOF(msg middleware.Message) error {
	clientID, parser, q1, _, _, err := inner.DeserializeParsedEOF(&msg)
	if err != nil {
		return fmt.Errorf("%w: deserializing ParsedEOF: %w", inner.ErrMalformed, err)
	}
	slog.Info("ParsedEOF received", "client", clientID, "parser", parser, "q1", q1)
	res, err := r.log.SentCount(clientID, strconv.Itoa(parser), q1)
	if err != nil {
		return fmt.Errorf("saving ParsedEOF of client %s: %w", clientID, err)
	}
	return r.closeIfComplete(clientID, res)
}

func (r *ResultsQ1) handleAbort(msg middleware.Message) error {
	clientID, err := inner.DeserializeClientAbort(&msg)
	if err != nil {
		return fmt.Errorf("%w: deserializing ClientAbort: %w", inner.ErrMalformed, err)
	}
	slog.Info("aborting client in results_q1", "event", "CLIENT_ABORT_APPLIED", "client", clientID)
	return r.log.Finish(clientID)
}

// effect of batch k: Q1 results
func encodeResults(articles []model.Article) ([]byte, error) {
	var buf bytes.Buffer
	for _, article := range articles {
		if err := external.WriteResultQ1(&buf, &model.Q1Result{URL: article.URL, DateModified: article.DateModified}); err != nil {
			return nil, fmt.Errorf("serializing Q1 result payload: %w", err)
		}
	}
	return buf.Bytes(), nil
}

func (r *ResultsQ1) closeIfComplete(clientID string, res batchlog.Result) error {
	if !res.Complete {
		return nil
	}
	slog.Info("client complete, publishing Q1 results", "client", clientID)
	return r.flush(clientID)
}

// publishes one result message per saved batch, then the end of query, then
// drops the client. SendPending skips batches confirmed
func (r *ResultsQ1) flush(clientID string) error {
	err := r.log.SendPending(clientID, func(k uint32, effect []byte) error {
		return r.sendResult(clientID, k, effect)
	})
	if err != nil {
		return fmt.Errorf("publishing Q1 results of client %s: %w", clientID, err)
	}
	if err := r.sendQueryEnd(clientID); err != nil {
		return err
	}
	return r.log.Finish(clientID)
}

// result of batch k, with seq = k
func (r *ResultsQ1) sendResult(clientID string, k uint32, effect []byte) error {
	msg, err := inner.SerializeQueryResultWithSeq(clientID, model.Query1, r.id, k, false, string(effect))
	if err != nil {
		return fmt.Errorf("serializing Q1 result message: %w", err)
	}
	return r.output.SendWithKey(*msg, clientID)
}

func (r *ResultsQ1) sendQueryEnd(clientID string) error {
	endMsg, err := inner.SerializeQueryEnd(clientID, model.Query1, r.id, r.replicas)
	if err != nil {
		return fmt.Errorf("serializing end of Query1 for client %s: %w", clientID, err)
	}
	if err := r.output.SendWithKey(*endMsg, clientID); err != nil {
		return fmt.Errorf("publishing end of Query1 for client %s: %w", clientID, err)
	}
	return nil
}
