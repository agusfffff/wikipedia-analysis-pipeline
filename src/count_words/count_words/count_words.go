package count_words

import (
	"log/slog"
	"strconv"
	"tp-wikimedia/common/shard"

	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/model"
	"tp-wikimedia/common/shutdown"
)

type CountWordsConfig struct {
	Id               int
	MomHost          string
	MomPort          int
	WordsExchange    string
	WordsQueue       string
	Queue2020        string
	Queue2021        string
	SumQ5Quantity    int
	FilterQ5Quantity int
}

// CountWords is stateless: for every batch k of words of the tokenizer it
// counts the words of each article and sends two messages: the sum of words
// and the articles up to 2020 to sum_q5, and the word count of each article
// from 2021 on to filter_q5.
type CountWords struct {
	id               int
	sumQ5Quantity    int
	filterQ5Quantity int
	inputExchange    middleware.Middleware
	queue2020        middleware.Middleware
	queue2021        middleware.Middleware
}

func NewCountWords(config CountWordsConfig, inputExchange, queue2020, queue2021 middleware.Middleware) *CountWords {
	return &CountWords{
		id:               config.Id,
		sumQ5Quantity:    max(config.SumQ5Quantity, 1),
		filterQ5Quantity: max(config.FilterQ5Quantity, 1),
		inputExchange:    inputExchange,
		queue2020:        queue2020,
		queue2021:        queue2021,
	}
}

func (countwords *CountWords) Run() error {
	defer countwords.closeAll()
	shutdown.StopConsumingOnSignal(countwords.inputExchange)

	err := countwords.inputExchange.StartConsuming(func(msg middleware.Message, ack, nack func()) {
		countwords.handleMessage(msg, ack, nack)
	})

	return err
}

func (countwords *CountWords) handleMessage(msg middleware.Message, ack func(), nack func()) {
	if inner.MessageType(&msg) == inner.MsgClientAbort {
		clientId, err := inner.DeserializeClientAbort(&msg)
		if err != nil {
			slog.Error("While deserializing ClientAbort", "err", err)
			ack()
			return
		}
		slog.Info("ClientAbort received, forwarding", "event", "CLIENT_ABORT_PROPAGATED", "client", clientId, "targets", "sum_q5,filter_q5")
		if err := countwords.forwardAbort(&msg); err != nil {
			slog.Error("While forwarding ClientAbort", "err", err)
			nack()
			return
		}
		ack()
		return
	}

	clientId, origin, seqNum, items, isEOF, _, err := inner.DeserializeWordsBatchWithSeq(&msg)
	if err != nil {
		slog.Error("While deserializing words batch", "client", clientId, "err", err)
		ack()
		return
	}
	slog.Debug("batch received", "client", clientId, "origin", origin, "eof", isEOF, "articles", len(items))

	if isEOF {
		slog.Info("EOF received, dropping", "client", clientId, "origin", origin)
		ack()
		return
	}

	if err := countwords.handleDataMessage(clientId, seqNum, items); err != nil {
		slog.Error("While handling count words batch", "client", clientId, "err", err)
		nack()
		return
	}
	ack()
}

// forwardAbort sends the client's abort to every sum_q5 and filter_q5 replica
func (countwords *CountWords) forwardAbort(msg *middleware.Message) error {
	for r := 1; r <= countwords.sumQ5Quantity; r++ {
		if err := countwords.queue2020.SendWithKey(*msg, strconv.Itoa(r)); err != nil {
			return err
		}
	}
	for r := 1; r <= countwords.filterQ5Quantity; r++ {
		if err := countwords.queue2021.SendWithKey(*msg, strconv.Itoa(r)); err != nil {
			return err
		}
	}
	return nil
}

func (countwords *CountWords) handleDataMessage(clientId string, seqNum uint32, items []inner.TokenizedArticle) error {
	var sum2020 uint64
	var cant2020 uint64
	var items2021 []inner.CountWordsPair
	for _, item := range items {
		words := item.Words
		cant_words := uint32(len(words))
		period, ok := model.YearOf(item.DateModified)
		if !ok {
			slog.Warn("Skipping article with invalid date", "client", clientId, "url", item.URL, "date", item.DateModified)
			continue
		}
		if period <= 2020 {
			sum2020 = sum2020 + uint64(cant_words)
			cant2020 = cant2020 + 1
		} else {
			pair := inner.CountWordsPair{URL: item.URL, WordCount: cant_words}
			items2021 = append(items2021, pair)
		}
	}

	msg, err := inner.SerializeCountWordsSumWithSeq(clientId, countwords.id, seqNum, int64(sum2020), int64(cant2020), false, 0)
	if err != nil {
		return err
	}
	if err := countwords.queue2020.SendWithKey(*msg, shardKey(seqNum, countwords.sumQ5Quantity)); err != nil {
		return err
	}

	msg, err = inner.SerializeCountWordsBatchWithSeq(clientId, countwords.id, seqNum, "2021", items2021, false, 0)
	if err != nil {
		return err
	}
	return countwords.queue2021.SendWithKey(*msg, shardKey(seqNum, countwords.filterQ5Quantity))
}

// shardKey routes batch seqNum to one of quantity replicas (1-based keys).
func shardKey(seqNum uint32, quantity int) string {
	return strconv.Itoa(shard.Replica(seqNum, quantity))
}

func (countwords *CountWords) closeAll() {
	middlewares := []middleware.Middleware{countwords.inputExchange, countwords.queue2020, countwords.queue2021}

	for _, m := range middlewares {
		err := m.Close()
		if err != nil {
			slog.Error("Closing countwords middleware", "err", err)
		}
	}
}
