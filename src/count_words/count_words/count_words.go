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
	Id               int
	MomHost          string
	MomPort          int
	WordsExchange    string
	WordsQueue       string
	Queue2020        string
	Queue2021        string
	CountWordsPrefix string
	TokenizerAmount  int
}

type report struct {
	received uint32
	eofs     uint32
	expected uint32
}

// partial is the state of a client
// The counters only cover what was received: the client is finished when
// the sum of the reports of every replica closes (EOFs of every tokenizer consumed and
// sum of expected from tokenizers == sum of received by every countwords)
type partial struct {
	queue2021 middleware.Middleware
	sent2020  uint32
	sent2021  uint32
	received  uint32
	closed    bool
	eofs      uint32
	expected  uint32
	reports   map[int]report
}

type CountWords struct {
	id              int
	tokenizerAmount int
	inputExchange   middleware.Middleware
	controlExchange middleware.Middleware
	queue2020       middleware.Middleware
	mu              sync.Mutex
	clientPartials  map[string]*partial
	finishedClients map[string]struct{}
	createQueue2021 QueueFactory
}

type QueueFactory func(clientId string) (middleware.Middleware, error)

func NewCountWords(config CountWordsConfig, createQueue2021 QueueFactory, inputExchange, controlExchange, queue2020 middleware.Middleware) *CountWords {
	return &CountWords{
		id:              config.Id,
		tokenizerAmount: config.TokenizerAmount,
		inputExchange:   inputExchange,
		controlExchange: controlExchange,
		queue2020:       queue2020,
		clientPartials:  make(map[string]*partial),
		finishedClients: make(map[string]struct{}),
		createQueue2021: createQueue2021,
	}
}

func (countwords *CountWords) Run() error {
	defer countwords.closeAll()
	shutdown.StopConsumingOnSignal(countwords.inputExchange)
	shutdown.StopConsumingOnSignal(countwords.controlExchange)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		err := countwords.controlExchange.StartConsuming(func(msg middleware.Message, ack, nack func()) {
			countwords.handleControlMessage(msg, ack, nack)
		})
		if err != nil {
			slog.Error("While consuming control exchange", "err", err)
		}
	}()

	err := countwords.inputExchange.StartConsuming(func(msg middleware.Message, ack, nack func()) {
		countwords.handleMessage(msg, ack, nack)
	})

	if stopErr := countwords.controlExchange.StopConsuming(); stopErr != nil {
		slog.Error("While stopping control consumer", "err", stopErr)
	}
	wg.Wait()
	return err
}

func (countwords *CountWords) handleMessage(msg middleware.Message, ack func(), nack func()) {
	clientId, items, isEOF, expected, err := inner.DeserializeWordsBatch(&msg)
	if err != nil {
		slog.Error("While deserializing words batch", "client", clientId, "err", err)
		ack()
		return
	}
	slog.Debug("batch received", "client", clientId, "eof", isEOF, "articles", len(items))

	if isEOF {
		err = countwords.handleEndOfRecordMessage(clientId, expected)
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

// handle the reports that every replica publishes with its received count
func (countwords *CountWords) handleControlMessage(msg middleware.Message, ack func(), nack func()) {
	clientId, replicaId, received, eofs, expected, err := inner.DeserializeStageEOF(&msg)
	if err != nil {
		slog.Error("While deserializing eof", "client", clientId, "err", err)
		ack()
		return
	}
	slog.Debug("report received", "client", clientId, "origin", replicaId, "received", received, "eofs", eofs, "expected", expected)

	err = countwords.handleReport(clientId, replicaId, received, eofs, expected)
	if err != nil {
		slog.Error("While handling control message", "client", clientId, "err", err)
		nack()
		return
	}
	ack()
}

// marks the client as closed and reports the count and client state to replicas countwords
func (countwords *CountWords) handleEndOfRecordMessage(clientId string, expected uint32) error {
	slog.Info("EOF received", "client", clientId, "expected", expected)

	countwords.mu.Lock()
	defer countwords.mu.Unlock()

	if countwords.isFinished(clientId) {
		slog.Warn("EOF for an already finished client", "client", clientId)
		return nil
	}

	p, err := countwords.getPartial(clientId)
	if err != nil {
		return err
	}
	next := *p
	next.closed = true
	next.eofs++
	next.expected += expected
	if err := countwords.sendReport(clientId, &next); err != nil {
		return fmt.Errorf("while sending report: %w", err)
	}
	*p = next
	return nil
}

// (keeps the last count of each replica if repeated)
// When all the Tokenizer EOFs are consumed and received == expected (every batch of the
// client was processed): this replica sends its own EOF to both queues and sets client as finished
func (countwords *CountWords) handleReport(clientId string, replicaId int, received, eofs, expected uint32) error {
	countwords.mu.Lock()
	defer countwords.mu.Unlock()

	if countwords.isFinished(clientId) {
		return nil
	}

	p, err := countwords.getPartial(clientId)
	if err != nil {
		return err
	}

	last, ok := p.reports[replicaId]
	if !ok || received >= last.received && eofs >= last.eofs {
		p.reports[replicaId] = report{received: received, eofs: eofs, expected: expected}
	}

	if !p.closed {
		if err := countwords.sendReport(clientId, p); err != nil {
			return err
		}
		p.closed = true
	}

	var totalReceived, totalEOFs, totalExpected uint32
	for _, r := range p.reports {
		totalReceived += r.received
		totalEOFs += r.eofs
		totalExpected += r.expected
	}
	if totalEOFs != uint32(countwords.tokenizerAmount) || totalReceived != totalExpected {
		return nil
	}

	slog.Info("client flushed", "client", clientId, "received", p.received, "eofs", totalEOFs,
		"expected", totalExpected, "sent2020", p.sent2020, "sent2021", p.sent2021)
	if err := countwords.sendEOFs(clientId, p); err != nil {
		return err
	}
	if err := p.queue2021.Close(); err != nil {
		slog.Error("While closing 2021 queue", "client", clientId, "err", err)
	}

	delete(countwords.clientPartials, clientId)
	countwords.finishedClients[clientId] = struct{}{}
	return nil
}

// publishes the count to every replica (including this one)
func (countwords *CountWords) sendReport(clientId string, p *partial) error {
	message, err := inner.SerializeStageEOF(clientId, countwords.id, p.received, p.eofs, p.expected)
	if err != nil {
		return err
	}

	return countwords.controlExchange.SendWithKey(*message, ControlEOFKey)
}

// sends the EOF of this replica to both queues with the number of batches sent to each one
func (countwords *CountWords) sendEOFs(clientId string, p *partial) error {
	msg, err := inner.SerializeCountWordsSum(clientId, countwords.id, 0, 0, true, p.sent2020)
	if err != nil {
		return err
	}
	if err := countwords.queue2020.Send(*msg); err != nil {
		return err
	}

	msg, err = inner.SerializeCountWordsBatch(clientId, countwords.id, "2021", nil, true, p.sent2021)
	if err != nil {
		return err
	}
	return p.queue2021.Send(*msg)
}

func (countwords *CountWords) handleDataMessage(clientId string, items []inner.TokenizedArticle) error {
	countwords.mu.Lock()
	defer countwords.mu.Unlock()

	if countwords.isFinished(clientId) {
		slog.Warn("Data for an already finished client", "client", clientId)
		return nil
	}

	p, err := countwords.getPartial(clientId)
	if err != nil {
		return err
	}
	next := *p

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
		next.sent2020++
	}

	if len(items2021) > 0 {
		msg, err := inner.SerializeCountWordsBatch(clientId, countwords.id, "2021", items2021, false, 0)
		if err != nil {
			return err
		}
		if err := p.queue2021.Send(*msg); err != nil {
			return err
		}
		next.sent2021++
	}

	next.received++

	if next.closed {
		if err := countwords.sendReport(clientId, &next); err != nil {
			return err
		}
	}

	*p = next
	return nil
}

// must be called with mu held
func (countwords *CountWords) isFinished(clientId string) bool {
	_, ok := countwords.finishedClients[clientId]
	return ok
}

// must be called with mu held
func (countwords *CountWords) getPartial(clientId string) (*partial, error) {
	p, ok := countwords.clientPartials[clientId]
	if !ok {
		queue, err := countwords.createQueue2021(clientId)
		if err != nil {
			return nil, err
		}
		p = &partial{queue2021: queue, reports: make(map[int]report)}
		countwords.clientPartials[clientId] = p
	}
	return p, nil
}

func (countwords *CountWords) closeAll() {
	middlewares := []middleware.Middleware{countwords.inputExchange, countwords.controlExchange, countwords.queue2020}
	for _, c := range countwords.clientPartials {
		middlewares = append(middlewares, c.queue2021)
	}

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
