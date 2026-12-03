package split_words

import (
	"fmt"
	"hash/fnv"
	"log/slog"
	"sort"
	"strings"

	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/shutdown"
)

type SplitWordsConfig struct {
	Id                 int
	MomHost            string
	MomPort            int
	WordsExchange      string
	WordsQueue         string
	SplitWordsExchange string
	SplitWordsPrefix   string
	PartitionsR        int
}

// SplitWords is stateless. it gets every batch k of words of the tokenizer and
// keeps the en/fr ones, each with the languages it was seen in. a word goes to
// the words_shared partition picked by hash of the word and the client.
// every partition gets its part of the batch with the same k, maybe empty.

type SplitWords struct {
	id                 int
	partitionsR        int
	splitWordsPrefix   string
	inputExchange      middleware.Middleware
	splitWordsExchange middleware.Middleware
}

func NewSplitWords(config SplitWordsConfig, inputExchange, splitWordsExchange middleware.Middleware) *SplitWords {
	prefix := config.SplitWordsPrefix
	if prefix == "" {
		prefix = "q3"
	}
	partitionsR := config.PartitionsR
	if partitionsR <= 0 {
		partitionsR = 2
	}

	return &SplitWords{
		id:                 config.Id,
		partitionsR:        partitionsR,
		splitWordsPrefix:   prefix,
		inputExchange:      inputExchange,
		splitWordsExchange: splitWordsExchange,
	}
}

func (sw *SplitWords) Run() error {
	defer sw.closeAll()
	shutdown.StopConsumingOnSignal(sw.inputExchange)

	err := sw.inputExchange.StartConsuming(func(msg middleware.Message, ack, nack func()) {
		sw.handleMessage(msg, ack, nack)
	})
	return err
}

func (sw *SplitWords) handleMessage(msg middleware.Message, ack func(), nack func()) {
	if inner.MessageType(&msg) == inner.MsgClientAbort {
		clientId, err := inner.DeserializeClientAbort(&msg)
		if err != nil {
			slog.Error("While deserializing ClientAbort", "err", err)
			ack()
			return
		}
		slog.Info("ClientAbort received, forwarding", "event", "CLIENT_ABORT_PROPAGATED", "client", clientId, "targets", "words_shared")
		if err := sw.forwardAbort(&msg); err != nil {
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
		err = sw.handleDataMessage(clientId, seqNum, items)
	}
	if err != nil {
		slog.Error("While handling words batch", "client", clientId, "err", err)
		nack()
		return
	}
	ack()
}

// forwardAbort sends the client's abort to every partition.
func (sw *SplitWords) forwardAbort(msg *middleware.Message) error {
	for partition := 0; partition < sw.partitionsR; partition++ {
		if err := sw.splitWordsExchange.SendWithKey(*msg, sw.partitionKey(partition)); err != nil {
			return err
		}
	}
	return nil
}

func (sw *SplitWords) handleDataMessage(clientId string, seqNum uint32, items []inner.TokenizedArticle) error {
	// partition -> word -> set of languages seen in this batch
	partitionWords := make(map[int]map[string]map[string]struct{})

	for _, item := range items {
		lang := strings.ToLower(strings.TrimSpace(item.Language))
		// Q3 only queries words in en and fr
		if lang != "en" && lang != "fr" {
			continue
		}
		for _, word := range item.Words {
			word = strings.TrimSpace(word)
			if word == "" {
				continue
			}
			p := sw.getPartition(word, clientId)
			if partitionWords[p] == nil {
				partitionWords[p] = make(map[string]map[string]struct{})
			}
			if partitionWords[p][word] == nil {
				partitionWords[p][word] = make(map[string]struct{})
			}
			if lang != "" {
				partitionWords[p][word][lang] = struct{}{}
			}
		}
	}

	for partition := 0; partition < sw.partitionsR; partition++ {
		wordsMap := partitionWords[partition]

		pairs := make([]inner.WordLanguagesPair, 0, len(wordsMap))
		for word, langsSet := range wordsMap {
			langs := make([]string, 0, len(langsSet))
			for l := range langsSet {
				langs = append(langs, l)
			}
			sort.Strings(langs)
			pairs = append(pairs, inner.WordLanguagesPair{
				Word:      word,
				Languages: langs,
			})
		}
		sort.Slice(pairs, func(i, j int) bool {
			return pairs[i].Word < pairs[j].Word
		})

		msg, err := inner.SerializeSplitWordsBatchWithSeq(clientId, sw.id, seqNum, pairs, false, 0)
		if err != nil {
			return err
		}
		if err := sw.splitWordsExchange.SendWithKey(*msg, sw.partitionKey(partition)); err != nil {
			return err
		}
	}
	return nil
}

func (sw *SplitWords) getPartition(word string, clientId string) int {
	h := fnv.New32a()
	h.Write([]byte(word + ":" + clientId))
	return int(h.Sum32() % uint32(sw.partitionsR))
}

func (sw *SplitWords) partitionKey(p int) string {
	return fmt.Sprintf("%s_%d", sw.splitWordsPrefix, p)
}

func (sw *SplitWords) closeAll() {
	middlewares := []middleware.Middleware{sw.inputExchange, sw.splitWordsExchange}
	for _, m := range middlewares {
		if m != nil {
			if err := m.Close(); err != nil {
				slog.Error("Closing split_words middleware", "err", err)
			}
		}
	}
}
