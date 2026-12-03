package tokenizer

import (
	"log/slog"
	"strconv"
	"tp-wikimedia/common/shard"

	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/tokenizer/tokenize"
)

type OutputTarget struct {
	Middleware middleware.Middleware
	Quantity   int
}

// Tokenizer is stateless: for every batch k of abstracts the parser published
// (en/fr, already filtered) it splits each abstract into its words and sends
// the batch to count_words, split_words and sum_q4.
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
	switch msgType := inner.MessageType(&msg); msgType {
	case inner.MsgParsedArticlesBatch:
		err = t.forwardBatch(&msg)
	case inner.MsgClientAbort:
		err = t.forwardAbort(&msg)
	default:
		slog.Warn("unexpected message type, dropping", "type", msgType)
	}
	if err != nil {
		slog.Error("while handling message", "err", err)
		nack()
		return
	}
	ack()
}

func (t *Tokenizer) forwardBatch(msg *middleware.Message) error {
	clientID, origin, seqNum, articles, _, err := inner.DeserializeParsedArticlesBatchWithSeq(msg)
	if err != nil {
		slog.Error("undecodable parsed articles batch, dropping", "err", err)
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
		replica := shard.Replica(seqNum, target.Quantity)
		if err := target.Middleware.SendWithKey(*message, strconv.Itoa(replica)); err != nil {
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
	slog.Info("ClientAbort received, forwarding", "event", "CLIENT_ABORT_PROPAGATED", "client", clientID, "targets", "split_words,sum_q4,count_words")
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
