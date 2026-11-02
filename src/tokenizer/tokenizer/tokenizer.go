package tokenizer

import (
	"log/slog"

	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/tokenizer/tokenize"
)

// AbstractBindingKeys are the topic patterns that feed the tokenizer: articles
// with abstract, in the languages whose stopwords the tokenize package filters.
var AbstractBindingKeys = []string{"*.en.true.*", "*.fr.true.*"}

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
	clientID, article, err := inner.DeserializeParsedArticle(&msg)
	if err != nil {
		slog.Error("undecodable parsed article, dropping", "err", err)
		ack()
		return
	}

	item := inner.TokenizedArticle{
		URL:          article.URL,
		Language:     article.Language,
		DateModified: article.DateModified,
		Words:        tokenize.Words(article.Abstract, article.Language),
	}

	slog.Debug("parsed article received", "client", clientID, "url", article.URL, "words", len(item.Words))
	message, err := inner.SerializeWordsBatch(clientID, []inner.TokenizedArticle{item}, false)
	if err != nil {
		slog.Error("while serializing words batch", "client", clientID, "url", article.URL, "err", err)
		nack()
		return
	}
	if err := t.output.Send(*message); err != nil {
		slog.Error("while publishing words batch", "client", clientID, "url", article.URL, "err", err)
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
