package sum

import (
	"fmt"
	"hash/fnv"
	"log/slog"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/shutdown"
)

type SumConfig struct {
	Id            int
	MomHost       string
	MomPort       int
	WordsExchange string
	WordsQueue    string
	Top20Amount   int
	Top20Prefix   string
}

// Sum is stateless: for every batch k of words of the tokenizer it counts each
// word and sends the counts, with the same k, to the top20_reducer partition
// of the word (by hash of the word and the client): every partition gets the
// batch, maybe without words
type Sum struct {
	id            int
	inputExchange middleware.Middleware
	top20Exchange middleware.Middleware
	top20Amount   int
	top20Prefix   string
}

func NewSum(config SumConfig, inputExchange, top20Exchange middleware.Middleware) *Sum {
	return &Sum{
		id:            config.Id,
		inputExchange: inputExchange,
		top20Exchange: top20Exchange,
		top20Amount:   config.Top20Amount,
		top20Prefix:   config.Top20Prefix,
	}
}

func (sum *Sum) Run() error {
	defer sum.closeAll()
	shutdown.StopConsumingOnSignal(sum.inputExchange)

	err := sum.inputExchange.StartConsuming(func(msg middleware.Message, ack, nack func()) {
		sum.handleMessage(msg, ack, nack)
	})
	return err
}

func (sum *Sum) handleMessage(msg middleware.Message, ack func(), nack func()) {
	if inner.MessageType(&msg) == inner.MsgClientAbort {
		clientId, err := inner.DeserializeClientAbort(&msg)
		if err != nil {
			slog.Error("While deserializing ClientAbort", "err", err)
			ack()
			return
		}
		slog.Info("ClientAbort received, forwarding", "event", "CLIENT_ABORT_PROPAGATED", "client", clientId, "targets", "top20_reducer")
		if err := sum.forwardAbort(&msg); err != nil {
			slog.Error("While aborting client", "client", clientId, "err", err)
			nack()
			return
		}
		ack()
		return
	}

	clientId, origin, seqNum, items, isEOF, expected, err := inner.DeserializeWordsBatchWithSeq(&msg)
	if err != nil {
		slog.Error("While deserializing words batch", "client", clientId, "err", err)
		ack()
		return
	}
	slog.Debug("batch received", "client", clientId, "origin", origin, "eof", isEOF, "articles", len(items))

	if isEOF {
		slog.Info("EOF received", "client", clientId, "expected", expected, "origin", origin)
	} else {
		err = sum.sendCounts(clientId, seqNum, items)
	}
	if err != nil {
		slog.Error("While handling words batch", "client", clientId, "err", err)
		nack()
		return
	}
	ack()
}

// forwardAbort sends the client's abort to every top20 partition.
func (sum *Sum) forwardAbort(msg *middleware.Message) error {
	for partition := 1; partition <= sum.top20Amount; partition++ {
		if err := sum.top20Exchange.SendWithKey(*msg, sum.partitionKey(partition)); err != nil {
			return err
		}
	}
	return nil
}

// counts the words of the batch and sends them to their top20 partitions
func (sum *Sum) sendCounts(clientId string, seqNum uint32, items []inner.TokenizedArticle) error {
	counts := make(map[int]map[string]uint32)

	for partition := 1; partition <= sum.top20Amount; partition++ {
		counts[partition] = make(map[string]uint32)
	}

	for _, item := range items {
		for _, word := range item.Words {
			partition := sum.getPartition(word, clientId)
			counts[partition][word]++
		}
	}

	for partition, wordCounts := range counts {
		var pairs []inner.WordCountPair
		for word, count := range wordCounts {
			pairs = append(pairs, inner.WordCountPair{Word: word, Count: count})
		}
		msg, err := inner.SerializeSumQ4BatchWithSeq(clientId, sum.id, seqNum, pairs, false, 0)
		if err != nil {
			return err
		}
		if err := sum.top20Exchange.SendWithKey(*msg, sum.partitionKey(partition)); err != nil {
			return err
		}
	}
	return nil
}

func (sum *Sum) getPartition(word string, clientId string) int {
	h := fnv.New32a()
	h.Write([]byte(word + ":" + clientId))
	return int(h.Sum32()%uint32(sum.top20Amount) + 1)
}

func (sum *Sum) partitionKey(p int) string {
	return fmt.Sprintf("%s_%d", sum.top20Prefix, p)
}

func (sum *Sum) closeAll() {
	middlewares := []middleware.Middleware{sum.inputExchange, sum.top20Exchange}
	for _, m := range middlewares {
		err := m.Close()
		if err != nil {
			slog.Error("Closing sum middleware", "err", err)
		}
	}
}
