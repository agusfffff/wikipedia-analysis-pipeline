package count_words

import (
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/shutdown"
)

// ControlEOFKey is the key every replica binds its control queue to, so each report reaches all of them
const ControlEOFKey = "eof"

type CountWordsConfig struct {
	Id            int
	MomHost       string
	MomPort       int
	WordsExchange string
	Queue2020     string
	Queue2021     string
}

type report struct {
	received uint32
	eofs     uint32
	expected uint32
}

type CountWords struct {
	id            int
	inputExchange middleware.Middleware
	queue2020     middleware.Middleware
	queue2021     middleware.Middleware
	mu            sync.Mutex
	sent2020      map[string]uint32
	sent2021      map[string]uint32
}

func NewCountWords(config CountWordsConfig, inputExchange middleware.Middleware, queue2020 middleware.Middleware, queue2021 middleware.Middleware) *CountWords {
	return &CountWords{
		id:            config.Id,
		inputExchange: inputExchange,
		queue2020:     queue2020,
		queue2021:     queue2021,
		sent2020:      make(map[string]uint32),
		sent2021:      make(map[string]uint32),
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
	clientId, items, isEOF, err := inner.DeserializeWordsBatch(&msg)
	if err != nil {
		slog.Error("While deserializing words batch", "client", clientId, "err", err)
		ack()
		return
	}
	slog.Debug("batch received", "client", clientId, "eof", isEOF, "articles", len(items))

	if isEOF {
		err = countwords.handleEndOfRecordMessage(clientId)
	} else {
		err = countwords.handleDataMessage(clientId, items)
	}
	if err != nil {
		slog.Error("While handling count words batch", "client", clientId, "err", err)
		nack()
		return
	}
	ack()
}

// sends the EOF to both queues with the number of data batches sent to each one,
// so the next stage knows when it has received everything
func (countwords *CountWords) handleEndOfRecordMessage(clientId string) error {
	slog.Info("EOF received", "client", clientId)

	msg, err := inner.SerializeCountWordsSum(clientId, countwords.id, 0, 0, true, countwords.sent2020[clientId])
	if err != nil {
		return err
	}
	if err := countwords.queue2020.Send(*msg); err != nil {
		return err
	}

	msg, err = inner.SerializeCountWordsBatch(clientId, countwords.id, "2021", nil, true, countwords.sent2021[clientId])
	if err != nil {
		return err
	}
	if err := countwords.queue2021.Send(*msg); err != nil {
		return err
	}

	delete(countwords.sent2020, clientId)
	delete(countwords.sent2021, clientId)

	return nil
}

func (countwords *CountWords) handleDataMessage(clientId string, items []inner.TokenizedArticle) error {
	var sum2020 uint64
	var cant2020 uint64
	var items2021 []inner.CountWordsPair
	for _, item := range items {
		words := item.Words
		cant_words := uint32(len(words))
		period, err := yearOf(item.DateModified)
		if err != nil {
			slog.Warn("Skipping article with invalid date", "client", clientId, "url", item.URL, "err", err)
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

	if cant2020 > 0 {
		msg, err := inner.SerializeCountWordsSum(clientId, countwords.id, int64(sum2020), int64(cant2020), false, 0)
		if err != nil {
			return err
		}
		if err := countwords.queue2020.Send(*msg); err != nil {
			return err
		}
		countwords.sent2020[clientId]++
	}

	if len(items2021) > 0 {
		msg, err := inner.SerializeCountWordsBatch(clientId, countwords.id, "2021", items2021, false, 0)
		if err != nil {
			return err
		}
		if err := countwords.queue2021.Send(*msg); err != nil {
			return err
		}
		countwords.sent2021[clientId]++
	}

	return nil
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

func yearOf(date string) (int, error) {
	if len(date) < 4 {
		return 0, fmt.Errorf("invalid date %q", date)
	}
	year, err := strconv.Atoi(date[:4])
	if err != nil {
		return 0, fmt.Errorf("invalid date %q", date)
	}
	return year, nil
}
