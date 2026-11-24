package count_words

import (
	"log/slog"
	"sync"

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

// partial holds the client's open 2021 queue; the queue itself lives in the
// broker, so it is reopened on the client's next batch after a restart
type partial struct {
	queue2021 middleware.Middleware
}

type CountWords struct {
	id              int
	inputExchange   middleware.Middleware
	queue2020       middleware.Middleware
	mu              sync.Mutex
	clientPartials  map[string]*partial
	createQueue2021 QueueFactory
}

type QueueFactory func(clientId string) (middleware.Middleware, error)

func NewCountWords(config CountWordsConfig, createQueue2021 QueueFactory, inputExchange, queue2020 middleware.Middleware) *CountWords {
	return &CountWords{
		id:              config.Id,
		inputExchange:   inputExchange,
		queue2020:       queue2020,
		clientPartials:  make(map[string]*partial),
		createQueue2021: createQueue2021,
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
	clientId, origin, items, isEOF, _, err := inner.DeserializeWordsBatch(&msg)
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

	if err := countwords.handleDataMessage(clientId, items); err != nil {
		slog.Error("While handling count words batch", "client", clientId, "err", err)
		nack()
		return
	}
	ack()
}

func (countwords *CountWords) handleDataMessage(clientId string, items []inner.TokenizedArticle) error {
	countwords.mu.Lock()
	defer countwords.mu.Unlock()

	p, err := countwords.getPartial(clientId)
	if err != nil {
		return err
	}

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

	msg, err := inner.SerializeCountWordsSum(clientId, countwords.id, int64(sum2020), int64(cant2020), false, 0)
	if err != nil {
		return err
	}
	if err := countwords.queue2020.Send(*msg); err != nil {
		return err
	}

	msg, err = inner.SerializeCountWordsBatch(clientId, countwords.id, "2021", items2021, false, 0)
	if err != nil {
		return err
	}
	if err := p.queue2021.Send(*msg); err != nil {
		return err
	}

	return nil
}

// must be called with mu held
func (countwords *CountWords) getPartial(clientId string) (*partial, error) {
	p, ok := countwords.clientPartials[clientId]
	if !ok {
		queue, err := countwords.createQueue2021(clientId)
		if err != nil {
			return nil, err
		}
		p = &partial{queue2021: queue}
		countwords.clientPartials[clientId] = p
		return p, nil
	}
	if p.queue2021 == nil {
		queue, err := countwords.createQueue2021(clientId)
		if err != nil {
			return nil, err
		}
		p.queue2021 = queue
	}
	return p, nil
}

func (countwords *CountWords) closeAll() {
	middlewares := []middleware.Middleware{countwords.inputExchange, countwords.queue2020}
	for _, c := range countwords.clientPartials {
		if c.queue2021 != nil {
			middlewares = append(middlewares, c.queue2021)
		}
	}

	for _, m := range middlewares {
		err := m.Close()
		if err != nil {
			slog.Error("Closing countwords middleware", "err", err)
		}
	}
}
