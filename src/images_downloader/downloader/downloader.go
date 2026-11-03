package downloader

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
	"tp-wikimedia/common/messageprotocol/external"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/model"
	"tp-wikimedia/common/shutdown"
)

// ControlEOFKey is the key every replica binds its control queue to, so each message reaches all of them
const ControlEOFKey = "eof"

const (
	maxAttempts = 5
	backoffMax  = time.Minute
	pauseJitter = 2 * time.Second
)

// var so tests can shorten the retries
var backoffBase = time.Second

var errNoImageURL = errors.New("article without image url")
var errImageNotFound = errors.New("image not found")
var errDownloadFailed = errors.New("image download failed")

type rateLimitedError struct {
	retryAfter time.Duration
}

func (e *rateLimitedError) Error() string {
	return fmt.Sprintf("rate limited, retry after %v", e.retryAfter)
}

type DownloaderConfig struct {
	Id               int
	MomHost          string
	MomPort          int
	ImagesQueue      string
	DownloaderPrefix string
	ResultsExchange  string
	UserAgent        string
	FilterBioAmount  int
}

type report struct {
	received uint32
	eofs     uint32
	expected uint32
}

// partial keeps eofs and expected only for the EOFs this replica consumed: the totals come
// from adding up the reports of every replica
type partial struct {
	received uint32
	closed   bool
	eofs     uint32
	expected uint32
	reports  map[int]report
}

type Downloader struct {
	id              int
	userAgent       string
	filterBioAmount int
	httpClient      *http.Client
	inputQueue      middleware.Middleware
	controlExchange middleware.Middleware
	resultsExchange middleware.Middleware
	mu              sync.Mutex
	clientPartials  map[string]*partial
	finishedClients map[string]struct{}
	pauseMu         sync.Mutex
	pausedUntil     time.Time
}

func NewDownloader(config DownloaderConfig, httpClient *http.Client, inputQueue, controlExchange, resultsExchange middleware.Middleware) *Downloader {
	return &Downloader{
		id:              config.Id,
		userAgent:       config.UserAgent,
		filterBioAmount: config.FilterBioAmount,
		httpClient:      httpClient,
		inputQueue:      inputQueue,
		controlExchange: controlExchange,
		resultsExchange: resultsExchange,
		clientPartials:  make(map[string]*partial),
		finishedClients: make(map[string]struct{}),
	}
}

func (downloader *Downloader) Run() error {
	defer downloader.closeAll()
	shutdown.StopConsumingOnSignal(downloader.inputQueue)
	shutdown.StopConsumingOnSignal(downloader.controlExchange)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		err := downloader.controlExchange.StartConsuming(func(msg middleware.Message, ack, nack func()) {
			downloader.handleControlMessage(msg, ack, nack)
		})
		if err != nil {
			slog.Error("While consuming control exchange", "err", err)
		}
	}()

	err := downloader.inputQueue.StartConsuming(func(msg middleware.Message, ack, nack func()) {
		downloader.handleMessage(msg, ack, nack)
	})

	if stopErr := downloader.controlExchange.StopConsuming(); stopErr != nil {
		slog.Error("While stopping control consumer", "err", stopErr)
	}
	wg.Wait()
	return err
}

func (downloader *Downloader) handleMessage(msg middleware.Message, ack func(), nack func()) {
	clientId, items, isEOF, expected, err := inner.DeserializeImageDownloadBatch(&msg)
	if err != nil {
		slog.Error("While deserializing image download batch", "client", clientId, "err", err)
		ack()
		return
	}
	slog.Debug("batch received", "client", clientId, "eof", isEOF, "articles", len(items))

	if isEOF {
		err = downloader.handleEndOfRecordMessage(clientId, expected)
	} else {
		err = downloader.handleDataMessage(clientId, items)
	}
	if err != nil {
		slog.Error("While handling image download batch", "client", clientId, "err", err)
		nack()
		return
	}
	ack()
}

// handle the reports and the pauses for a 429 from replicas
// if a replica receives a 429, all of them have to pause
func (downloader *Downloader) handleControlMessage(msg middleware.Message, ack func(), nack func()) {
	if inner.MessageType(&msg) == inner.InnerMsgDownloadPause {
		downloader.handlePauseMessage(msg)
		ack()
		return
	}

	clientId, replicaId, received, eofs, expected, err := inner.DeserializeStageEOF(&msg)
	if err != nil {
		slog.Error("While deserializing eof", "client", clientId, "err", err)
		ack()
		return
	}
	slog.Debug("report received", "client", clientId, "origin", replicaId, "received", received, "eofs", eofs, "expected", expected)

	err = downloader.handleReport(clientId, replicaId, received, eofs, expected)
	if err != nil {
		slog.Error("While handling control message", "client", clientId, "err", err)
		nack()
		return
	}
	ack()
}

// marks the client as closed and reports the count to replicas
func (downloader *Downloader) handleEndOfRecordMessage(clientId string, expected uint32) error {
	slog.Info("EOF received", "client", clientId, "expected", expected)

	downloader.mu.Lock()
	defer downloader.mu.Unlock()

	if downloader.isFinished(clientId) {
		slog.Warn("EOF for an already finished client", "client", clientId)
		return nil
	}

	p := downloader.getPartial(clientId)
	next := *p
	next.closed = true
	next.eofs++
	next.expected += expected
	if err := downloader.sendReport(clientId, &next); err != nil {
		return fmt.Errorf("while sending report: %w", err)
	}
	*p = next
	return nil
}

// keeps the last count of each replica: When all the EOFs are recv and
// received == expected, every batch of the client was processed
func (downloader *Downloader) handleReport(clientId string, replicaId int, received, eofs, expected uint32) error {
	downloader.mu.Lock()
	defer downloader.mu.Unlock()

	if downloader.isFinished(clientId) {
		return nil
	}

	p := downloader.getPartial(clientId)
	last, ok := p.reports[replicaId]
	if !ok || received >= last.received && eofs >= last.eofs {
		p.reports[replicaId] = report{received: received, eofs: eofs, expected: expected}
	}

	if !p.closed {
		if err := downloader.sendReport(clientId, p); err != nil {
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
	if totalEOFs != uint32(downloader.filterBioAmount) || totalReceived != totalExpected {
		return nil
	}

	if downloader.id == 1 {
		msg, err := inner.SerializeQueryResult(clientId, model.Query2, true, "")
		if err != nil {
			return err
		}
		gatewayId, _, _ := strings.Cut(clientId, ":")
		if err := downloader.resultsExchange.SendWithKey(*msg, gatewayId); err != nil {
			return err
		}
	}

	slog.Info("client finished", "client", clientId, "received", p.received, "eofs", totalEOFs, "expected", totalExpected)
	delete(downloader.clientPartials, clientId)
	downloader.finishedClients[clientId] = struct{}{}

	return nil
}

// publishes the count to every replica (including this one)
func (downloader *Downloader) sendReport(clientId string, p *partial) error {
	message, err := inner.SerializeStageEOF(clientId, downloader.id, p.received, p.eofs, p.expected)
	if err != nil {
		return err
	}

	return downloader.controlExchange.SendWithKey(*message, ControlEOFKey)
}

func (downloader *Downloader) handleDataMessage(clientId string, items []inner.ImageDownloadItem) error {
	downloader.mu.Lock()
	finished := downloader.isFinished(clientId)
	downloader.mu.Unlock()
	if finished {
		slog.Warn("Data for an already finished client", "client", clientId)
		return nil
	}

	for _, item := range items {
		image, err := downloader.fetchImage(item.ImageURL)
		switch {
		case errors.Is(err, errNoImageURL):
			image = nil
		case errors.Is(err, errImageNotFound):
			slog.Warn("Skipping article that image does not exist", "client", clientId, "url", item.URL, "err", err)
			continue
		case errors.Is(err, errDownloadFailed):
			slog.Error("Skipping article that image could not be downloaded", "client", clientId, "url", item.URL, "err", err)
			continue
		case err != nil:
			return err
		}

		res := model.Q2Result{Name: item.Name, URL: item.URL, ImageBytes: image}
		if err := downloader.sendResult(clientId, &res); err != nil {
			return err
		}
	}

	downloader.mu.Lock()
	defer downloader.mu.Unlock()

	p := downloader.getPartial(clientId)
	next := *p
	next.received++

	if next.closed {
		if err := downloader.sendReport(clientId, &next); err != nil {
			return err
		}
	}

	*p = next
	return nil
}

// fetches images with retries when: a 429 err (pausing every replica), a server error or a network error with exponential backoff and jitter
func (downloader *Downloader) fetchImage(imageURL string) ([]byte, error) {
	for attempt := 0; ; attempt++ {
		downloader.waitPause()

		image, err := downloader.download(imageURL)
		if err == nil || errors.Is(err, errNoImageURL) || errors.Is(err, errImageNotFound) {
			return image, err
		}
		if attempt+1 >= maxAttempts {
			return nil, fmt.Errorf("%w after %d attempts: %v", errDownloadFailed, maxAttempts, err)
		}

		wait := backoff(attempt)
		var limited *rateLimitedError
		if errors.As(err, &limited) {
			if limited.retryAfter > 0 {
				wait = limited.retryAfter
			}
			slog.Warn("Rate limited, pausing downloads", "url", imageURL, "attempt", attempt+1, "wait", wait)
			downloader.pause(time.Now().Add(wait))
			continue
		}

		slog.Warn("Retrying image download", "url", imageURL, "attempt", attempt+1, "wait", wait, "err", err)
		time.Sleep(wait)
	}
}

func (downloader *Downloader) download(imageURL string) ([]byte, error) {
	if imageURL == "" {
		return nil, errNoImageURL
	}

	u, err := url.Parse(imageURL)
	if err != nil || u.Host == "" {
		return nil, fmt.Errorf("%w: invalid url %q", errImageNotFound, imageURL)
	}
	if u.Scheme == "" {
		u.Scheme = "https"
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, fmt.Errorf("%w: invalid url %q", errImageNotFound, imageURL)
	}

	req, err := http.NewRequest(http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", errImageNotFound, err)
	}
	req.Header.Set("User-Agent", downloader.userAgent)

	resp, err := downloader.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	switch {
	case resp.StatusCode == http.StatusOK:
		return io.ReadAll(resp.Body)
	case resp.StatusCode == http.StatusTooManyRequests:
		return nil, &rateLimitedError{retryAfter: parseRetryAfter(resp.Header.Get("Retry-After"))}
	case resp.StatusCode >= 500:
		return nil, fmt.Errorf("server error: status %d", resp.StatusCode)
	default:
		return nil, fmt.Errorf("%w: status %d", errImageNotFound, resp.StatusCode)
	}
}

// Retry-After comes in seconds or as a date
func parseRetryAfter(value string) time.Duration {
	if seconds, err := strconv.Atoi(value); err == nil && seconds > 0 {
		return time.Duration(seconds) * time.Second
	}
	if date, err := http.ParseTime(value); err == nil && time.Until(date) > 0 {
		return time.Until(date)
	}
	return 0
}

// jitter random until max backoffMax
func backoff(attempt int) time.Duration {
	limit := backoffBase << attempt
	if limit <= 0 || limit > backoffMax {
		limit = backoffMax
	}
	return time.Duration(rand.Int63n(int64(limit)) + 1)
}

// pauses this replica and tells the others
func (downloader *Downloader) pause(until time.Time) {
	downloader.setPausedUntil(until)

	msg, err := inner.SerializeDownloadPause(downloader.id, until.UnixMilli())
	if err == nil {
		err = downloader.controlExchange.SendWithKey(*msg, ControlEOFKey)
	}
	if err != nil {
		slog.Error("While sending download pause", "err", err)
	}
}

func (downloader *Downloader) handlePauseMessage(msg middleware.Message) {
	replicaId, until, err := inner.DeserializeDownloadPause(&msg)
	if err != nil {
		slog.Error("While deserializing download pause", "err", err)
		return
	}
	slog.Debug("pause received", "origin", replicaId, "until", time.UnixMilli(until))
	downloader.setPausedUntil(time.UnixMilli(until))
}

// keeps the latest pause
func (downloader *Downloader) setPausedUntil(until time.Time) {
	downloader.pauseMu.Lock()
	defer downloader.pauseMu.Unlock()
	if until.After(downloader.pausedUntil) {
		downloader.pausedUntil = until
	}
}

// waits plus a jitter so the replicas do not resume at the same time
func (downloader *Downloader) waitPause() {
	wait := downloader.pauseRemaining()
	for wait > 0 {
		time.Sleep(wait + time.Duration(rand.Int63n(int64(pauseJitter))))
		wait = downloader.pauseRemaining()
	}
}

func (downloader *Downloader) pauseRemaining() time.Duration {
	downloader.pauseMu.Lock()
	wait := time.Until(downloader.pausedUntil)
	downloader.pauseMu.Unlock()
	return wait
}

// must be called with mu held
func (downloader *Downloader) isFinished(clientId string) bool {
	_, ok := downloader.finishedClients[clientId]
	return ok
}

// must be called with mu held
func (downloader *Downloader) getPartial(clientId string) *partial {
	p, ok := downloader.clientPartials[clientId]
	if !ok {
		p = &partial{reports: make(map[int]report)}
		downloader.clientPartials[clientId] = p
	}
	return p
}

func (downloader *Downloader) sendResult(clientId string, res *model.Q2Result) error {
	var payload bytes.Buffer
	if err := external.WriteResultQ2(&payload, res); err != nil {
		return err
	}

	msg, err := inner.SerializeQueryResult(clientId, model.Query2, false, payload.String())
	if err != nil {
		return err
	}
	gatewayId, _, _ := strings.Cut(clientId, ":")
	return downloader.resultsExchange.SendWithKey(*msg, gatewayId)
}

func (downloader *Downloader) closeAll() {
	middlewares := []middleware.Middleware{downloader.inputQueue, downloader.controlExchange, downloader.resultsExchange}

	for _, m := range middlewares {
		err := m.Close()
		if err != nil {
			slog.Error("Closing downloader middleware", "err", err)
		}
	}
}
