package tokenizer

import (
	"log/slog"

	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/tokenizer/tokenize"
)

// Tokenizer consumes the parser's abstracts queue (articles with abstract in
// en/fr, already filtered by the parser) and tokenizes them into word items.

type Tokenizer struct {
	id     int
	input  middleware.Middleware
	output middleware.Middleware
}

func New(id int, input middleware.Middleware, output middleware.Middleware) *Tokenizer {
	return &Tokenizer{id: id, input: input, output: output}
}

// Run consumes the input queue until it is stopped or disconnected.
// Callers register shutdown.StopConsumingOnSignal on the input middleware.
func (t *Tokenizer) Run() error {
	defer t.closeAll()
	return t.input.StartConsuming(t.handleMessage)
}

func (t *Tokenizer) handleMessage(msg middleware.Message, ack func(), nack func()) {
	if msgType := inner.MessageType(&msg); msgType != inner.MsgParsedArticlesBatch {
		slog.Warn("unexpected message type, dropping", "type", msgType)
		ack()
		return
	}
	if err := t.forwardBatch(&msg); err != nil {
		slog.Error("while handling message", "err", err)
		nack()
		return
	}
	ack()
}

func (t *Tokenizer) forwardBatch(msg *middleware.Message) error {
	clientID, articles, _, err := inner.DeserializeParsedArticlesBatch(msg)
	if err != nil {
		slog.Error("undecodable parsed articles batch, dropping", "err", err)
		return nil
	}

	items := make([]inner.TokenizedArticle, 0, len(articles))
	for _, article := range articles {
		items = append(items, inner.TokenizedArticle{
			URL:          article.URL,
			DateModified: article.DateModified,
			Language:     article.Language,
			Words:        tokenize.Words(article.Abstract, article.Language),
		})
	}

	slog.Debug("parsed articles batch received", "client", clientID, "articles", len(articles))
	message, err := inner.SerializeWordsBatch(clientID, t.id, items, false, 0)
	if err != nil {
		return err
	}
	if err := t.output.Send(*message); err != nil {
		return err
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
