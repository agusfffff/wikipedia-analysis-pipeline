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
	// articleNumbers assigns a local 1-based article number per client, since
	// ParsedArticle carries no dataset numbering. TotalArticles is propagated
	// as 0 (unknown until the client ends); downstream must rely on EOF.
	articleNumbers map[string]uint32
}

func New(input middleware.Middleware, output middleware.Middleware) *Tokenizer {
	return &Tokenizer{input: input, output: output, articleNumbers: make(map[string]uint32)}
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

	item := inner.AbstractItem{
		URL:           article.URL,
		Language:      article.Language,
		DateModified:  article.DateModified,
		Abstract:      article.Abstract,
		ArticleNumber: t.nextArticleNumber(clientID),
		TotalArticles: 0,
	}

	slog.Debug("parsed article received", "client", clientID, "url", article.URL)
	for _, wordItem := range tokenize.WordItems(item) {
		message, err := inner.SerializeWordItem(clientID, wordItem)
		if err != nil {
			slog.Error("while serializing word item", "client", clientID, "url", article.URL, "err", err)
			nack()
			return
		}
		if err := t.output.Send(*message); err != nil {
			slog.Error("while publishing word item", "client", clientID, "url", article.URL, "err", err)
			nack()
			return
		}
	}
	ack()
}

func (t *Tokenizer) nextArticleNumber(clientID string) uint32 {
	t.articleNumbers[clientID]++
	return t.articleNumbers[clientID]
}

func (t *Tokenizer) closeAll() {
	for _, m := range []middleware.Middleware{t.input, t.output} {
		if err := m.Close(); err != nil {
			slog.Error("while closing middleware", "err", err)
		}
	}
}
