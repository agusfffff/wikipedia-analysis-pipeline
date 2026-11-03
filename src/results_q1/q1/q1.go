package q1

import (
	"bytes"
	"fmt"
	"log/slog"

	"tp-wikimedia/common/messageprotocol/external"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/model"
)

// BindingKeys are the topic patterns that feed the Q1 results node: articles
// modified before 2021 in English (the broker filters via the parser's
// routing key <pre2021>.<lang>.<hasAbstract>.<hasBio>) plus every client's
// end of stream.
var BindingKeys = []string{"true.en.*.*", "eof"}

// ResultsQ1 accumulates the English pre-2021 articles of each client and
// flushes them as Query1 results when the client's stream ends.
type ResultsQ1 struct {
	input  middleware.Middleware
	output middleware.Middleware
	state  map[string][]model.Q1Result
}

func New(input middleware.Middleware, output middleware.Middleware) *ResultsQ1 {
	return &ResultsQ1{
		input:  input,
		output: output,
		state:  make(map[string][]model.Q1Result),
	}
}

func (r *ResultsQ1) Run() error {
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
	clientID, articles, isEOF, err := inner.DeserializeParsedArticlesBatch(&msg)
	if err != nil {
		return fmt.Errorf("deserializing parsed articles batch: %w", err)
	}

	if isEOF {
		slog.Info("EOF received, flushing Q1 results", "client", clientID, "results", len(r.state[clientID]))
		return r.flush(clientID)
	}

	for _, article := range articles {
		r.state[clientID] = append(r.state[clientID], model.Q1Result{
			URL:          article.URL,
			DateModified: article.DateModified,
		})
	}
	return nil
}

// flush publishes every accumulated result of clientID to the results
// exchange followed by the end-of-query marker, then drops the client's
// state. On publish error the state is kept and the error is returned so
// the caller requeues the EOF message.
func (r *ResultsQ1) flush(clientID string) error {
	for _, result := range r.state[clientID] {
		msg, err := r.serializeResult(clientID, result)
		if err != nil {
			return err
		}
		if err := r.output.Send(*msg); err != nil {
			return fmt.Errorf("publishing Q1 result for client %s: %w", clientID, err)
		}
	}

	endMsg, err := inner.SerializeQueryResult(clientID, model.Query1, true, "")
	if err != nil {
		return fmt.Errorf("serializing end of Query1 for client %s: %w", clientID, err)
	}
	if err := r.output.Send(*endMsg); err != nil {
		return fmt.Errorf("publishing end of Query1 for client %s: %w", clientID, err)
	}

	delete(r.state, clientID)
	return nil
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
