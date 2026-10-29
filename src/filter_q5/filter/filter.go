package filter

import (
	"bytes"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"tp-wikimedia/common/messageprotocol/external"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/model"
	"tp-wikimedia/common/shutdown"
)

const ControlEOFKey = "eof"
const PromedioKey = "promedio"

type FilterConfig struct {
	Id               int
	MomHost          string
	MomPort          int
	Queue2021        string
	PromedioExchange string
	CountWordsAmount int
	FilterPrefix     string
	SaveDir          string
	ResultsExchange  string
}

type AvgFilter struct {
	id               int
	countWordsAmount int
	promedioExchange middleware.Middleware
	controlExchange  middleware.Middleware
	resultsExchange  middleware.Middleware
	inputQueue       middleware.Middleware
	finishedClients  map[string]struct{}
	mu               sync.Mutex
	clients          map[string]*client
}

type report struct {
	received uint32
	eofs     uint32
	expected uint32
}

// allReceived is set when the totals of the reports close: every batch of the client
// was consumed by some replica, so it can be flushed once the average arrives
type partial struct {
	received    uint32
	closed      bool
	eofs        uint32
	expected    uint32
	reports     map[int]report
	allReceived bool
}

type client struct {
	mu      sync.Mutex
	average float64
	hasAvg  bool
	drained bool
	partial partial
}

func NewFilter(config FilterConfig, inputQueue middleware.Middleware, promedioExchange middleware.Middleware, controlExchange middleware.Middleware, resultsExchange middleware.Middleware) *AvgFilter {
	return &AvgFilter{
		id:               config.Id,
		countWordsAmount: config.CountWordsAmount,
		promedioExchange: promedioExchange,
		controlExchange:  controlExchange,
		resultsExchange:  resultsExchange,
		inputQueue:       inputQueue,
		finishedClients:  make(map[string]struct{}),
		clients:          make(map[string]*client),
	}
}

func (avgfilter *AvgFilter) Run() error {
	defer avgfilter.closeAll()
	shutdown.StopConsumingOnSignal(avgfilter.inputQueue)
	shutdown.StopConsumingOnSignal(avgfilter.controlExchange)
	shutdown.StopConsumingOnSignal(avgfilter.promedioExchange)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		err := avgfilter.controlExchange.StartConsuming(func(msg middleware.Message, ack, nack func()) {
			avgfilter.handleControlMessage(msg, ack, nack)
		})
		if err != nil {
			slog.Error("While consuming control exchange", "err", err)
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		err := avgfilter.promedioExchange.StartConsuming(func(msg middleware.Message, ack, nack func()) {
			avgfilter.handleAvgMessage(msg, ack, nack)
		})
		if err != nil {
			slog.Error("While consuming control exchange", "err", err)
		}
	}()

	err := avgfilter.inputQueue.StartConsuming(func(msg middleware.Message, ack, nack func()) {
		avgfilter.handleMessage(msg, ack, nack)
	})

	if stopErr := avgfilter.controlExchange.StopConsuming(); stopErr != nil {
		slog.Error("While stopping control consumer", "err", stopErr)
	}
	if stopErr := avgfilter.promedioExchange.StopConsuming(); stopErr != nil {
		slog.Error("While stopping control consumer", "err", stopErr)
	}
	wg.Wait()
	return err
}

func (avgfilter *AvgFilter) handleMessage(msg middleware.Message, ack func(), nack func()) {
	clientId, origin, _, items, isEOF, expected, err := inner.DeserializeCountWordsBatch(&msg)
	if err != nil {
		slog.Error("While deserializing count words batch", "client", clientId, "err", err)
		ack()
		return
	}
	slog.Debug("batch received", "client", clientId, "origin", origin, "eof", isEOF, "articles", len(items))

	if isEOF {
		err = avgfilter.handleEndOfRecordMessage(clientId, expected)
	} else {
		err = avgfilter.handleDataMessage(clientId, items)
	}
	if err != nil {
		slog.Error("While handling count words batch", "client", clientId, "err", err)
		nack()
		return
	}
	ack()
}

// handle the reports that every replica publishes with its received count
func (avgfilter *AvgFilter) handleControlMessage(msg middleware.Message, ack func(), nack func()) {
	clientId, replicaId, received, eofs, expected, err := inner.DeserializeStageEOF(&msg)
	if err != nil {
		slog.Error("While deserializing eof", "client", clientId, "err", err)
		ack()
		return
	}
	slog.Debug("report received", "client", clientId, "origin", replicaId, "received", received, "eofs", eofs, "expected", expected)

	err = avgfilter.handleReport(clientId, replicaId, received, eofs, expected)
	if err != nil {
		slog.Error("While handling control message", "client", clientId, "err", err)
		nack()
		return
	}
	ack()
}

// marks the client as closed and reports the count to all of them
// the report tells the other replicas that the client was closed.
func (avgfilter *AvgFilter) handleEndOfRecordMessage(clientId string, expected uint32) error {
	slog.Info("EOF received", "client", clientId, "expected", expected)

	avgfilter.mu.Lock()
	defer avgfilter.mu.Unlock()

	if avgfilter.isFinished(clientId) {
		slog.Warn("EOF for an already finished client", "client", clientId)
		return nil
	}

	p := avgfilter.getPartial(clientId)
	next := *p
	next.closed = true
	next.eofs++
	next.expected += expected
	if err := avgfilter.sendReport(clientId, &next); err != nil {
		return fmt.Errorf("while sending report: %w", err)
	}
	*p = next
	return nil
}

// keeps the last count of each replica: When all the CountWords EOFs are consumed and
// received == expected, every batch of the client was processed by some replica.
// the client can only be flushed once the average also arrived
func (avgfilter *AvgFilter) handleReport(clientId string, replicaId int, received, eofs, expected uint32) error {
	avgfilter.mu.Lock()
	defer avgfilter.mu.Unlock()

	if avgfilter.isFinished(clientId) {
		return nil
	}

	p := avgfilter.getPartial(clientId)
	last, ok := p.reports[replicaId]
	if !ok || received >= last.received && eofs >= last.eofs {
		p.reports[replicaId] = report{received: received, eofs: eofs, expected: expected}
	}

	if !p.closed {
		if err := avgfilter.sendReport(clientId, p); err != nil {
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
	if totalEOFs != uint32(avgfilter.countWordsAmount) || totalReceived != totalExpected {
		return nil
	}

	slog.Info("client fully received", "client", clientId, "received", p.received, "eofs", totalEOFs, "expected", totalExpected)
	p.allReceived = true
	return nil
}

// publishes the count to every replica (including this one)
func (avgfilter *AvgFilter) sendReport(clientId string, p *partial) error {
	message, err := inner.SerializeStageEOF(clientId, avgfilter.id, p.received, p.eofs, p.expected)
	if err != nil {
		return err
	}

	return avgfilter.controlExchange.SendWithKey(*message, ControlEOFKey)
}

func (avgfilter *AvgFilter) filterMessage(average float64, clientId string, items []inner.CountWordsPair) (bool, error) {
	var payload bytes.Buffer
	for _, item := range items {
		if float64(item.WordCount) <= average {
			continue
		}
		res := model.Q5Result{URL: item.URL, WordCount: item.WordCount}
		if err := external.WriteResultQ5(&payload, &res); err != nil {
			return false, err
		}
	}

	if payload.Len() == 0 {
		return false, nil
	}

	msg, err := inner.SerializeQueryResult(clientId, model.Query5, false, payload.String())
	if err != nil {
		return false, err
	}
	gatewayId, _, _ := strings.Cut(clientId, ":")
	return true, avgfilter.resultsExchange.SendWithKey(*msg, gatewayId)
}

func (avgfilter *AvgFilter) handleDataMessage(clientId string, items []inner.CountWordsPair) error {
	avgfilter.mu.Lock()

	if avgfilter.isFinished(clientId) {
		avgfilter.mu.Unlock()
		slog.Warn("Data for an already finished client", "client", clientId)
		return nil
	}
	c := avgfilter.getClient(clientId)
	avgfilter.mu.Unlock()

	c.mu.Lock()
	defer c.mu.Unlock()
	next := c.partial

	if c.hasAvg {
		if _, err := avgfilter.filterMessage(c.average, clientId, items); err != nil {
			return err
		}
	} else {

	}

	next.received++

	if next.closed {
		if err := avgfilter.sendReport(clientId, &next); err != nil {
			return err
		}
	}

	c.partial = next
	return nil
}

// must be called with mu held
func (avgfilter *AvgFilter) isFinished(clientId string) bool {
	_, ok := avgfilter.finishedClients[clientId]
	return ok
}

// must be called with mu held
func (avgfilter *AvgFilter) getPartial(clientId string) *partial {
	c := avgfilter.getClient(clientId)
	return &c.partial
}

func (avgfilter *AvgFilter) closeAll() {
	middlewares := []middleware.Middleware{avgfilter.inputQueue, avgfilter.controlExchange, avgfilter.promedioExchange, avgfilter.resultsExchange}

	for _, m := range middlewares {
		err := m.Close()
		if err != nil {
			slog.Error("Closing sum middleware", "err", err)
		}
	}
}

func (avgfilter *AvgFilter) handleAvgMessage(msg middleware.Message, ack func(), nack func()) {
	clientId, average, err := inner.DeserializeAverageBroadcast(&msg)
	if err != nil {
		ack()
		return
	}
	avgfilter.mu.Lock()
	if avgfilter.isFinished(clientId) {
		avgfilter.mu.Unlock()
		ack()
		return
	}

	c := avgfilter.getClient(clientId)
	avgfilter.mu.Unlock()

	c.mu.Lock()
	c.average = average
	c.hasAvg = true
	c.mu.Unlock()
	ack()
}

func (avgfilter *AvgFilter) getClient(clientId string) *client {
	c, ok := avgfilter.clients[clientId]
	if !ok {
		c = &client{partial: partial{reports: make(map[int]report)}}
		avgfilter.clients[clientId] = c
	}
	return c
}
