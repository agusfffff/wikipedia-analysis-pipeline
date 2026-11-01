package tokenizer

import (
	"fmt"
	"log/slog"

	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/tokenizer/tokenize"
)

type Tokenizer struct {
	input  middleware.Middleware
	output middleware.Middleware
}

func New(input middleware.Middleware, output middleware.Middleware) *Tokenizer {
	return &Tokenizer{input: input, output: output}
}

// Run consumes the input queue until it is stopped or disconnected.
// Callers register shutdown.StopConsumingOnSignal on the input middleware.
func (t *Tokenizer) Run() error {
	defer t.closeAll()
	return t.input.StartConsuming(t.handleMessage)
}

func (t *Tokenizer) handleMessage(msg middleware.Message, ack func(), nack func()) {
	clientID, item, isEOF, _, err := inner.DeserializeAbstractItem(&msg)
	if err != nil {
		slog.Error("undecodable abstract item, dropping", "err", err)
		ack()
		return
	}

	if isEOF {
		t.processEOF(clientID, nack, ack)
		return
	}

	slog.Debug("abstract received", "client", clientID, "url", item.URL)
	for _, wordItem := range tokenize.WordItems(item) {
		message, err := inner.SerializeWordItem(clientID, wordItem)
		if err != nil {
			slog.Error("while serializing word item", "client", clientID, "url", item.URL, "err", err)
			nack()
			return
		}
		if err := t.output.Send(*message); err != nil {
			slog.Error("while publishing word item", "client", clientID, "url", item.URL, "err", err)
			nack()
			return
		}
	}
	ack()
}

func (t *Tokenizer) processEOF(clientID string, nack func(), ack func()) {
	slog.Info("EOF received, forwarding downstream", "client", clientID)
	if err := t.forwardEOF(clientID); err != nil {
		slog.Error("while forwarding EOF", "client", clientID, "err", err)
		nack()
	}
	ack()
}

func (t *Tokenizer) forwardEOF(clientID string) error {
	message, err := inner.SerializeWordsBatch(clientID, nil, true)
	if err != nil {
		return fmt.Errorf("while serializing EOF: %w", err)
	}
	if err := t.output.Send(*message); err != nil {
		return fmt.Errorf("while publishing EOF: %w", err)
	}
	return nil
}

func (t *Tokenizer) closeAll() {
	for _, m := range []middleware.Middleware{t.input, t.output} {
		if err := m.Close(); err != nil {
			slog.Error("while closing middleware", "err", err)
		}
	}
}
