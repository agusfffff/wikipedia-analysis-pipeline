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
	if inner.MessageType(&msg) == inner.MsgParsedEOF {
		t.handleEOF(msg, ack, nack)
		return
	}

	clientID, articles, isEOF, err := inner.DeserializeParsedArticlesBatch(&msg)
	if err != nil {
		slog.Error("undecodable parsed articles batch, dropping", "err", err)
		ack()
		return
	}

	items := make([]inner.TokenizedArticle, 0, len(articles))
	for _, article := range articles {
		items = append(items, inner.TokenizedArticle{
			URL:          article.URL,
			Language:     article.Language,
			DateModified: article.DateModified,
			Words:        tokenize.Words(article.Abstract, article.Language),
		})
	}

	slog.Debug("parsed articles batch received", "client", clientID, "articles", len(articles), "isEOF", isEOF)
	message, err := inner.SerializeWordsBatch(clientID, t.id, items, isEOF, 0)
	if err != nil {
		slog.Error("while serializing words batch", "client", clientID, "err", err)
		nack()
		return
	}
	if err := t.output.Send(*message); err != nil {
		slog.Error("while publishing words batch", "client", clientID, "err", err)
		nack()
		return
	}
	ack()
}

// handleEOF forwards the parser's EOF keeping its replica id and batch count,
// so downstream stages expect one EOF per parser.
func (t *Tokenizer) handleEOF(msg middleware.Message, ack func(), nack func()) {
	clientID, parserID, _, _, abstract, err := inner.DeserializeParsedEOF(&msg)
	if err != nil {
		slog.Error("undecodable ParsedEOF, dropping", "err", err)
		ack()
		return
	}

	slog.Info("ParsedEOF received", "client", clientID, "parser", parserID, "abstract", abstract)
	message, err := inner.SerializeWordsBatch(clientID, parserID, nil, true, abstract)
	if err != nil {
		slog.Error("while serializing EOF", "client", clientID, "err", err)
		nack()
		return
	}
	if err := t.output.Send(*message); err != nil {
		slog.Error("while publishing EOF", "client", clientID, "err", err)
		nack()
		return
	}
	ack()
}

func (t *Tokenizer) closeAll() {
	for _, m := range []middleware.Middleware{t.input, t.output} {
		if err := m.Close(); err != nil {
			slog.Error("while closing middleware", "err", err)
		}
	}
}
