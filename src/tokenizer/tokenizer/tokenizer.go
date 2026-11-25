package tokenizer

import (
	"log/slog"
	"strconv"

	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/tokenizer/tokenize"
)

// Tokenizer consumes the parser's abstracts queue (articles with abstract in
// en/fr, already filtered by the parser) and tokenizes them into word items.

type OutputTarget struct {
	Middleware middleware.Middleware
	Quantity   int
}

type Tokenizer struct {
	id      int
	input   middleware.Middleware
	targets []OutputTarget
}

func New(id int, input middleware.Middleware, output middleware.Middleware) *Tokenizer {
	return NewWithTargets(id, input, []OutputTarget{{Middleware: output, Quantity: 1}})
}

func NewWithTargets(id int, input middleware.Middleware, targets []OutputTarget) *Tokenizer {
	normalized := make([]OutputTarget, len(targets))
	for i, target := range targets {
		qty := target.Quantity
		if qty <= 0 {
			qty = 1
		}
		normalized[i] = OutputTarget{Middleware: target.Middleware, Quantity: qty}
	}
	return &Tokenizer{id: id, input: input, targets: normalized}
}

// Run consumes the input queue until it is stopped or disconnected.
// Callers register shutdown.StopConsumingOnSignal on the input middleware.
func (t *Tokenizer) Run() error {
	defer t.closeAll()
	return t.input.StartConsuming(t.handleMessage)
}

func (t *Tokenizer) handleMessage(msg middleware.Message, ack func(), nack func()) {
	var err error
	msgType := inner.MessageType(&msg)
	switch msgType {
	case inner.MsgParsedArticlesBatch:
		err = t.forwardBatch(&msg)
	case inner.MsgParsedEOF:
		err = t.forwardEOF(&msg)
	case inner.MsgClientAbort:
		err = t.forwardAbort(&msg)
	default:
		slog.Warn("unknown message type, dropping", "type", msgType)
		ack()
		return
	}
	if err != nil {
		slog.Error("while handling message", "err", err)
		nack()
		return
	}
	ack()
}

func (t *Tokenizer) forwardBatch(msg *middleware.Message) error {
	clientID, origin, seqNum, articles, isEOF, err := inner.DeserializeParsedArticlesBatchWithSeq(msg)
	if err != nil {
		slog.Error("undecodable parsed articles batch, dropping", "err", err)
		return nil
	}
	if isEOF {
		slog.Warn("legacy batch EOF ignored, waiting for ParsedEOF", "client", clientID)
		return nil
	}
	if origin == 0 {
		origin = t.id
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
	message, err := inner.SerializeWordsBatchWithSeq(clientID, origin, seqNum, items, false, 0)
	if err != nil {
		return err
	}
	for _, target := range t.targets {
		replica := 1
		if seqNum > 0 && target.Quantity > 1 {
			replica = int((seqNum-1)%uint32(target.Quantity)) + 1
		}
		if err := target.Middleware.SendWithKey(*message, strconv.Itoa(replica)); err != nil {
			return err
		}
	}
	return nil
}

// forwardEOF propagates a parser replica's closure to the Words exchange. The
// Words batch keeps the parser's replica id as origin so downstream stages can
// tell the parsers apart (each one sends its own ParsedEOF per client), and
// the parser's own abstract batch count as the expected batch count.
func (t *Tokenizer) forwardEOF(msg *middleware.Message) error {
	clientID, replicaID, _, _, abstract, err := inner.DeserializeParsedEOF(msg)
	if err != nil {
		slog.Error("undecodable ParsedEOF, dropping", "err", err)
		return nil
	}
	slog.Info("ParsedEOF received, forwarding", "client", clientID, "parser", replicaID, "abstract", abstract)

	message, err := inner.SerializeWordsBatch(clientID, replicaID, nil, true, abstract)
	if err != nil {
		return err
	}
	for _, target := range t.targets {
		if err := target.Middleware.SendWithKey(*message, "1"); err != nil {
			return err
		}
	}
	return nil
}

func (t *Tokenizer) forwardAbort(msg *middleware.Message) error {
	clientID, err := inner.DeserializeClientAbort(msg)
	if err != nil {
		slog.Error("undecodable ClientAbort, dropping", "err", err)
		return nil
	}
	slog.Info("ClientAbort received, forwarding", "client", clientID)
	for _, target := range t.targets {
		for r := 1; r <= target.Quantity; r++ {
			if err := target.Middleware.SendWithKey(*msg, strconv.Itoa(r)); err != nil {
				return err
			}
		}
	}
	return nil
}

func (t *Tokenizer) closeAll() {
	if err := t.input.Close(); err != nil {
		slog.Error("while closing middleware", "err", err)
	}
	for _, target := range t.targets {
		if err := target.Middleware.Close(); err != nil {
			slog.Error("while closing middleware", "err", err)
		}
	}
}
