package q1

import (
	"bytes"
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

// ResultsQ1 saves the Q1 results in batchlog and, once
// every parser replica sent its ParsedEOF (how many Q1 batches it sent to this
// replica) and all of them arrived, publishes results
type ResultsQ1 struct {
	input  middleware.Middleware
	output middleware.Middleware
	log    *batchlog.Log
	id     int
	total  int // replicas of this stage, announced in each query end
}

func New(input, output middleware.Middleware, dir string, replicaID, parserQuantity, resultsQuantity int) (*ResultsQ1, error) {
	log, err := batchlog.Open(dir, parserQuantity, resultsQuantity, func(string, []byte) {})
	if err != nil {
		return nil, fmt.Errorf("opening batchlog: %w", err)
	}
	return &ResultsQ1{input: input, output: output, log: log, id: replicaID, total: resultsQuantity}, nil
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
	if err := r.process(msg); err != nil {
		slog.Error("processing message, will be requeued", "err", err)
		nack()
		return
	}
	ack()
}

func (r *ResultsQ1) process(msg middleware.Message) error {
	if len(msg.Body) == 0 {
		return fmt.Errorf("empty message")
	}

	switch msg.Body[0] {
	case inner.MsgParsedArticlesBatch:
		clientID, _, k, articles, isEOF, err := inner.DeserializeParsedArticlesBatchWithSeq(&msg)
		if err != nil {
			return fmt.Errorf("deserializing parsed articles batch: %w", err)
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

	case inner.MsgParsedEOF:
		clientID, parser, q1, _, _, err := inner.DeserializeParsedEOF(&msg)
		if err != nil {
			return fmt.Errorf("deserializing ParsedEOF: %w", err)
		}
		slog.Info("ParsedEOF received", "client", clientID, "parser", parser, "q1", q1)
		res, err := r.log.SentCount(clientID, strconv.Itoa(parser), q1)
		if err != nil {
			return fmt.Errorf("saving ParsedEOF of client %s: %w", clientID, err)
		}
		return r.closeIfComplete(clientID, res)

	case inner.MsgClientAbort:
		clientID, err := inner.DeserializeClientAbort(&msg)
		if err != nil {
			return fmt.Errorf("deserializing ClientAbort: %w", err)
		}
		slog.Info("aborting client in results_q1", "client", clientID)
		return r.log.Finish(clientID)

	default:
		slog.Warn("unknown message type, dropping", "type", msg.Body[0])
		return nil
	}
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

// publishes one result message per saved batch, with seq = k, then the
// end of query, then drops the client
// SendPending skips batches confirmed
func (r *ResultsQ1) flush(clientID string) error {
	err := r.log.SendPending(clientID, func(k uint32, effect []byte) error {
		msg, err := inner.SerializeQueryResultWithSeq(clientID, model.Query1, r.id, k, false, string(effect))
		if err != nil {
			return fmt.Errorf("serializing Q1 result message: %w", err)
		}
		return r.output.SendWithKey(*msg, clientID)
	})
	if err != nil {
		return fmt.Errorf("publishing Q1 results of client %s: %w", clientID, err)
	}

	endMsg, err := inner.SerializeQueryEnd(clientID, model.Query1, r.id, r.total)
	if err != nil {
		return fmt.Errorf("serializing end of Query1 for client %s: %w", clientID, err)
	}
	if err := r.output.SendWithKey(*endMsg, clientID); err != nil {
		return fmt.Errorf("publishing end of Query1 for client %s: %w", clientID, err)
	}
	return r.log.Finish(clientID)
}
