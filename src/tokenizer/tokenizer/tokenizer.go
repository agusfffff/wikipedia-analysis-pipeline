package tokenizer

import (
	"log/slog"
	"sync"

	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/tokenizer/tokenize"
)

// AbstractBindingKeys are the topic patterns that feed the tokenizer: articles
// with abstract, in the languages whose stopwords the tokenize package filters.
var AbstractBindingKeys = []string{"*.en.true.*", "*.fr.true.*"}

type Tokenizer struct {
	id          int
	input       middleware.Middleware
	output      middleware.Middleware
	mu          sync.Mutex
	sentBatches map[string]uint32
}

func New(id int, input middleware.Middleware, output middleware.Middleware) *Tokenizer {
	return &Tokenizer{id: id, input: input, output: output, sentBatches: make(map[string]uint32)}
}

// Run consumes the input queue until it is stopped or disconnected.
// Callers register shutdown.StopConsumingOnSignal on the input middleware.
func (t *Tokenizer) Run() error {
	defer t.closeAll()
	return t.input.StartConsuming(t.handleMessage)
}

func (t *Tokenizer) handleMessage(msg middleware.Message, ack func(), nack func()) {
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
	t.mu.Lock()
	expected := t.sentBatches[clientID]
	if isEOF {
		delete(t.sentBatches, clientID)
	} else {
		t.sentBatches[clientID]++
	}
	t.mu.Unlock()
	message, err := inner.SerializeWordsBatch(clientID, t.id, items, isEOF, expected)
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

func (t *Tokenizer) closeAll() {
	for _, m := range []middleware.Middleware{t.input, t.output} {
		if err := m.Close(); err != nil {
			slog.Error("while closing middleware", "err", err)
		}
	}
}
