package downloader

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"time"
	"tp-wikimedia/common/shard"

	"tp-wikimedia/common/messageprotocol/external"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/model"
	"tp-wikimedia/common/shutdown"
	"tp-wikimedia/images_downloader/transport_mock"
)

// ControlEOFKey is the key every replica binds its control queue to, so each pause reaches all of them
const ControlEOFKey = "eof"

const (
	maxAttempts = 5
	backoffMax  = time.Minute
)

// vars so tests can shorten the retries and pauses
var (
	backoffBase          = time.Second
	minFallbackRetryWait = 2 * time.Second
	maxFallbackRetryWait = 5 * time.Second
	pauseJitter          = 2 * time.Second
)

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
	Id                int
	MomHost           string
	MomPort           int
	ImagesQueue       string
	DownloaderPrefix  string
	ResultsQueue      string
	ResultsQ2Quantity int
	UserAgent         string
	MockImages        bool
}

// FallbackController is implemented by transports that support coordinated
// circuit-breaker failover to a mock image pool across replicas.
type FallbackController interface {
	OpenFallbackUntil(until time.Time)
	MockImage(key string) []byte
}

// Downloader is stateless: for every batch the parser published for Q2 it
// pushes one results message with the downloaded images, with the same k, to
// the results_q2 replica of that k
type Downloader struct {
	id                int
	userAgent         string
	httpClient        *http.Client
	fallback          FallbackController
	inputQueue        middleware.Middleware
	controlExchange   middleware.Middleware
	resultsQueue      middleware.Middleware
	resultsQ2Quantity int
	mockImages        bool
	pauseMu           sync.Mutex
	pausedUntil       time.Time
}

func NewDownloader(config DownloaderConfig, httpClient *http.Client, inputQueue, controlExchange, resultsQueue middleware.Middleware) *Downloader {
	resultsQ2Qty := config.ResultsQ2Quantity
	if resultsQ2Qty <= 0 {
		resultsQ2Qty = 1
	}
	var fb FallbackController
	if httpClient != nil && httpClient.Transport != nil {
		if ctrl, ok := httpClient.Transport.(FallbackController); ok {
			fb = ctrl
		}
	}
	return &Downloader{
		id:                config.Id,
		userAgent:         config.UserAgent,
		httpClient:        httpClient,
		fallback:          fb,
		inputQueue:        inputQueue,
		controlExchange:   controlExchange,
		resultsQueue:      resultsQueue,
		resultsQ2Quantity: resultsQ2Qty,
		mockImages:        config.MockImages,
	}
}

func (downloader *Downloader) Run() error {
	defer downloader.closeAll()
	shutdown.StopConsumingOnSignal(downloader.inputQueue)
	shutdown.StopConsumingOnSignal(downloader.controlExchange)

	var wg sync.WaitGroup
	wg.Go(func() {
		err := downloader.controlExchange.StartConsuming(func(msg middleware.Message, ack, nack func()) {
			downloader.handleControlMessage(msg, ack)
		})
		if err != nil {
			slog.Error("While consuming control exchange", "err", err)
		}
	})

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
	err := downloader.process(msg)
	switch {
	case err == nil:
		ack()
	case errors.Is(err, inner.ErrMalformed):
		slog.Error("malformed message, dropping", "err", err)
		ack()
	default:
		slog.Error("processing message, will be requeued", "err", err)
		nack()
	}
}

// process dispatches an input message by its type: parsed article batches are
// downloaded and republished as a single results message (one output message
// per input message, so results_q2 can count them against the parser's
// ParsedEOF). a ParsedEOF should not arrive here anymore: it is dropped
func (downloader *Downloader) process(msg middleware.Message) error {
	if len(msg.Body) == 0 {
		return fmt.Errorf("%w: empty", inner.ErrMalformed)
	}

	switch msg.Body[0] {
	case inner.MsgParsedArticlesBatch:
		return downloader.handleBatch(msg)
	case inner.MsgClientAbort:
		return downloader.handleAbort(msg)
	default:
		slog.Warn("unknown message type, dropping", "type", msg.Body[0])
		return nil
	}
}

// batch k from the parser: one results message with its images, same k
func (downloader *Downloader) handleBatch(msg middleware.Message) error {
	clientId, origin, k, articles, isEOF, err := inner.DeserializeParsedArticlesBatchWithSeq(&msg)
	if err != nil {
		return fmt.Errorf("%w: deserializing parsed articles batch: %w", inner.ErrMalformed, err)
	}

	if isEOF {
		slog.Warn("legacy batch EOF ignored, waiting for ParsedEOF", "client", clientId)
		return nil
	}

	slog.Debug("batch received", "client", clientId, "articles", len(articles))
	payload, err := downloader.encodeResults(clientId, articles)
	if err != nil {
		return err
	}
	return downloader.sendResult(clientId, origin, k, payload)
}

// every results_q2 replica may hold batches of the client, so all of them get the abort
func (downloader *Downloader) handleAbort(msg middleware.Message) error {
	clientId, err := inner.DeserializeClientAbort(&msg)
	if err != nil {
		return fmt.Errorf("%w: deserializing ClientAbort: %w", inner.ErrMalformed, err)
	}

	slog.Info("ClientAbort received, forwarding", "event", "CLIENT_ABORT_PROPAGATED", "client", clientId, "targets", "results_q2")
	for r := 1; r <= downloader.resultsQ2Quantity; r++ {
		if err := downloader.resultsQueue.SendWithKey(msg, strconv.Itoa(r)); err != nil {
			return fmt.Errorf("forwarding ClientAbort of client %s to results_q2 %d: %w", clientId, r, err)
		}
	}
	return nil
}

// handle control signals across replicas (429 pauses and coordinated mock fallback)
func (downloader *Downloader) handleControlMessage(msg middleware.Message, ack func()) {
	switch inner.MessageType(&msg) {
	case inner.MsgDownloadPause:
		downloader.handlePauseMessage(msg)
	case inner.MsgDownloadFallback:
		downloader.handleFallbackMessage(msg)
	}
	ack()
}

// BroadcastFallback notifies sibling images_downloader replicas to switch to the
// mock fallback until the given timestamp so the shared outgoing IP can cool down.
func (downloader *Downloader) BroadcastFallback(until time.Time) {
	if downloader.controlExchange == nil {
		return
	}
	msg, err := inner.SerializeDownloadFallback(downloader.id, until.UnixMilli())
	if err != nil {
		slog.Error("While serializing download fallback", "err", err)
		return
	}
	if err := downloader.controlExchange.SendWithKey(*msg, ControlEOFKey); err != nil {
		slog.Error("While sending download fallback", "err", err)
	}
}

func (downloader *Downloader) handleFallbackMessage(msg middleware.Message) {
	replicaId, untilMs, err := inner.DeserializeDownloadFallback(&msg)
	if err != nil {
		slog.Error("While deserializing download fallback", "err", err)
		return
	}
	if replicaId == downloader.id {
		return
	}
	slog.Debug("fallback notice received", "origin", replicaId, "until", time.UnixMilli(untilMs))
	if downloader.fallback != nil {
		downloader.fallback.OpenFallbackUntil(time.UnixMilli(untilMs))
	}
}

// downloads every article's image into the Q2 results of the batch. articles
// whose image is missing or keeps failing are left out, so it may be empty
func (downloader *Downloader) encodeResults(clientId string, articles []model.Article) ([]byte, error) {
	var payload bytes.Buffer
	for _, article := range articles {
		image, skip, err := downloader.resolveImage(clientId, article)
		if err != nil {
			return nil, err
		}

		if skip {
			continue
		}

		res := model.Q2Result{Name: article.Name, URL: article.URL, ImageBytes: image}
		if err := external.WriteResultQ2(&payload, &res); err != nil {
			return nil, fmt.Errorf("encoding Q2 result: %w", err)
		}
	}
	return payload.Bytes(), nil
}

// result of batch k to the results_q2 replica of k, sent even when empty: the
// message count is what results_q2 matches against the parser's ParsedEOF
func (downloader *Downloader) sendResult(clientId string, origin int, k uint32, payload []byte) error {
	msg, err := inner.SerializeQueryResultWithSeq(clientId, model.Query2, origin, k, false, string(payload))
	if err != nil {
		return fmt.Errorf("serializing Q2 result message: %w", err)
	}
	target := shard.Replica(k, downloader.resultsQ2Quantity)
	return downloader.resultsQueue.SendWithKey(*msg, strconv.Itoa(target))
}

// resolveImage retrieves the image bytes for an article.
// When a FallbackController is active, unavailable/failed images fall back to a
// realistic synthetic JPEG from the pool so no article or image is ever dropped.
func (downloader *Downloader) resolveImage(clientId string, article model.Article) ([]byte, bool, error) {
	if article.ImageURL == "" {
		return nil, false, nil
	}
	if downloader.mockImages && downloader.httpClient == nil {
		return transport_mock.DefaultPool().Pick(article.ImageURL), false, nil
	}

	image, err := downloader.fetchImage(article.ImageURL)
	switch {
	case errors.Is(err, errNoImageURL):
		return nil, false, nil
	case errors.Is(err, errImageNotFound):
		if downloader.fallback != nil {
			slog.Warn("Upstream image not found, substituting fallback image to preserve article", "event", "Q2_IMAGE_DOWNLOADED", "source", "mock", "client", clientId, "url", article.URL, "err", err)
			return downloader.fallback.MockImage(article.ImageURL), false, nil
		}
		slog.Warn("Skipping article whose image does not exist", "client", clientId, "url", article.URL, "err", err)
		return nil, true, nil
	case errors.Is(err, errDownloadFailed):
		if downloader.fallback != nil {
			slog.Warn("Upstream image download failed, substituting fallback image to preserve article", "event", "Q2_IMAGE_DOWNLOADED", "source", "mock", "client", clientId, "url", article.URL, "err", err)
			return downloader.fallback.MockImage(article.ImageURL), false, nil
		}
		slog.Error("Skipping article whose image could not be downloaded", "client", clientId, "url", article.URL, "err", err)
		return nil, true, nil
	case err != nil:
		return nil, false, err
	}
	return image, false, nil
}

// fetches images with retries when: a 429 err (pausing every replica, or tripping
// the circuit breaker to mock fallback after repeated 429s), a server error, or a network error.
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

		if downloader.fallback != nil && isTimeoutError(err) {
			return nil, fmt.Errorf("%w (timeout): %v", errDownloadFailed, err)
		}

		wait := backoff(attempt)

		if limited, ok := errors.AsType[*rateLimitedError](err); ok {
			if downloader.fallback != nil {
				if limited.retryAfter > 0 {
					wait = limited.retryAfter
				} else if wait < minFallbackRetryWait {
					span := maxFallbackRetryWait - minFallbackRetryWait
					if span > 0 {
						wait = minFallbackRetryWait + time.Duration(rand.Int63n(int64(span)+1))
					} else {
						wait = minFallbackRetryWait
					}
				}
				if wait > maxFallbackRetryWait {
					wait = maxFallbackRetryWait
				}
				slog.Warn("Rate limited, pausing replicas briefly before mock fallback", "url", imageURL, "attempt", attempt+1, "wait", wait)
				downloader.pause(time.Now().Add(wait))
				continue
			}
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

func isTimeoutError(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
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
		data, err := io.ReadAll(resp.Body)
		if err != nil {
			return nil, err
		}
		source := "real"
		if resp.Header.Get("X-Image-Source") == "mock" {
			source = "mock"
		}
		slog.Info("image downloaded", "event", "Q2_IMAGE_DOWNLOADED", "source", source, "bytes", len(data))
		return data, nil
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
	} else {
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

func (downloader *Downloader) closeAll() {
	middlewares := []middleware.Middleware{downloader.inputQueue, downloader.controlExchange, downloader.resultsQueue}

	for _, m := range middlewares {
		err := m.Close()
		if err != nil {
			slog.Error("Closing downloader middleware", "err", err)
		}
	}
}
