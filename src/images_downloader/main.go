package main

import (
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"
	"tp-wikimedia/common/logging"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/progress"
	"tp-wikimedia/common/ready"
	"tp-wikimedia/images_downloader/downloader"
	"tp-wikimedia/images_downloader/transport_mock"
)

const defaultRequestTimeout = 2 * time.Second

var (
	uaNameVersion = regexp.MustCompile(`^[^\s/()]+/[^\s/()]+`)
	uaContact     = regexp.MustCompile(`\([^)]*(@|http)[^)]*\)`)
)

var forbiddenUAPrefixes = []string{"mozilla", "curl", "go-http-client", "python-"}

func loadConfig() (downloader.DownloaderConfig, error) {
	id, err := strconv.Atoi(os.Getenv("REPLICA_ID"))
	if err != nil || id <= 0 {
		return downloader.DownloaderConfig{}, errors.New("REPLICA_ID environment variable is required and must be a positive number")
	}

	momPort, err := strconv.Atoi(os.Getenv("RABBIT_PORT"))
	if err != nil {
		return downloader.DownloaderConfig{}, errors.New("RABBIT_PORT environment variable is required and must be a number")
	}

	momHost := os.Getenv("RABBIT_HOST")
	if momHost == "" {
		return downloader.DownloaderConfig{}, errors.New("RABBIT_HOST environment variable is required")
	}

	imagesQueue := os.Getenv("IMAGES_QUEUE")
	if imagesQueue == "" {
		return downloader.DownloaderConfig{}, errors.New("IMAGES_QUEUE environment variable is required")
	}

	downloaderPrefix := os.Getenv("IMAGES_DOWNLOADER_PREFIX")
	if downloaderPrefix == "" {
		return downloader.DownloaderConfig{}, errors.New("IMAGES_DOWNLOADER_PREFIX environment variable is required")
	}

	resultsQueue := os.Getenv("Q2_RESULTS_QUEUE")
	if resultsQueue == "" {
		return downloader.DownloaderConfig{}, errors.New("Q2_RESULTS_QUEUE environment variable is required")
	}

	userAgent := os.Getenv("USER_AGENT")
	if err := validateUserAgent(userAgent); err != nil {
		return downloader.DownloaderConfig{}, errors.New("USER_AGENT valid environment variable is required")
	}

	mockImages := os.Getenv("MOCK_IMAGE_DOWNLOAD") == "true" || os.Getenv("WIKIMEDIA_STUB") == "true"

	resultsQ2Quantity := 1
	if raw := os.Getenv("RESULTS_Q2_QUANTITY"); raw != "" {
		if q, err := strconv.Atoi(raw); err == nil && q > 0 {
			resultsQ2Quantity = q
		}
	}

	return downloader.DownloaderConfig{
		Id:                id,
		MomHost:           momHost,
		MomPort:           momPort,
		ImagesQueue:       imagesQueue,
		DownloaderPrefix:  downloaderPrefix,
		ResultsQueue:      resultsQueue,
		ResultsQ2Quantity: resultsQ2Quantity,
		UserAgent:         userAgent,
		MockImages:        mockImages,
	}, nil
}

func createMiddlewares(config downloader.DownloaderConfig) (middleware.Middleware, middleware.Middleware, middleware.Middleware, error) {
	connSettings := middleware.ConnSettings{Hostname: config.MomHost, Port: config.MomPort}

	inputQueue, err := middleware.CreateQueueMiddleware(config.ImagesQueue, connSettings)
	if err != nil {
		return nil, nil, nil, err
	}

	controlKeys := []string{downloader.ControlEOFKey, strconv.Itoa(config.Id)}
	controlExchange, err := middleware.CreateExchangeMiddleware(config.DownloaderPrefix+"_control", controlKeys, connSettings)
	if err != nil {
		inputQueue.Close()
		return nil, nil, nil, err
	}

	resultsQueue, err := middleware.CreateExchangeMiddleware(config.ResultsQueue, nil, connSettings)
	if err != nil {
		inputQueue.Close()
		controlExchange.Close()
		return nil, nil, nil, err
	}

	return inputQueue, controlExchange, resultsQueue, nil
}

func run() int {
	config, err := loadConfig()
	if err != nil {
		slog.Error("While loading config", "err", err)
		return 1
	}

	if err := logging.Init("images_downloader", config.Id); err != nil {
		slog.Error("While initializing logs", "err", err)
		return 1
	}

	progressServer, err := progress.StartFromEnv()
	if err != nil {
		slog.Error("While starting progress server", "err", err)
		return 1
	}
	defer progressServer.Close()

	inputQueue, controlExchange, resultsQueue, err := createMiddlewares(config)
	if err != nil {
		slog.Error("While creating middlewares", "err", err)
		return 1
	}

	reqTimeout := defaultRequestTimeout
	if raw := os.Getenv("IMAGE_REQUEST_TIMEOUT"); raw != "" {
		if d, err := time.ParseDuration(raw); err == nil && d > 0 {
			reqTimeout = d
		}
	}
	httpClient := &http.Client{Timeout: reqTimeout}
	mockCfg, threshold, duration := loadMockFallbackConfig()
	pool := mockCfg.Pool
	minSz, maxSz := poolSizeBounds(pool)
	slog.Info("mock image pool initialized", "images", pool.Len(), "min_bytes", minSz, "max_bytes", maxSz,
		"min_latency", mockCfg.MinLatency, "max_latency", mockCfg.MaxLatency)

	var server *downloader.Downloader
	if config.MockImages {
		httpClient.Transport = transport_mock.NewTransportWithConfig(mockCfg)
		slog.Warn("using realistic mock image API directly (MOCK_IMAGE_DOWNLOAD=true), no real Wikimedia requests will be made")
	} else {
		httpClient.Transport = transport_mock.NewFallbackTransport(transport_mock.FallbackConfig{
			Base:               http.DefaultTransport,
			MockConfig:         mockCfg,
			RateLimitThreshold: threshold,
			FallbackDuration:   duration,
			OnFallbackOpen: func(until time.Time) {
				if server != nil {
					server.BroadcastFallback(until)
				}
			},
		})
		slog.Info("real Wikimedia downloads enabled with automatic mock failover",
			"request_timeout", reqTimeout, "threshold_429", threshold, "fallback_duration", duration)
	}
	server = downloader.NewDownloader(config, httpClient, inputQueue, controlExchange, resultsQueue)

	slog.Info("node started")

	ready.Mark()
	if err := server.Run(); err != nil {
		slog.Error("While running images downloader", "err", err)
		return 1
	}

	slog.Info("node stopped")
	return 0
}

func main() {
	os.Exit(run())
}

func loadMockFallbackConfig() (transport_mock.Config, int, time.Duration) {
	poolSize := transport_mock.DefaultPoolSize
	if raw := os.Getenv("MOCK_POOL_SIZE"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			poolSize = n
		}
	}
	minLatency := transport_mock.DefaultMinLatency
	if raw := os.Getenv("MOCK_LATENCY_MIN"); raw != "" {
		if d, err := time.ParseDuration(raw); err == nil && d >= 0 {
			minLatency = d
		}
	}
	maxLatency := transport_mock.DefaultMaxLatency
	if raw := os.Getenv("MOCK_LATENCY_MAX"); raw != "" {
		if d, err := time.ParseDuration(raw); err == nil && d >= minLatency {
			maxLatency = d
		}
	}
	threshold := transport_mock.DefaultRateLimitThreshold
	if raw := os.Getenv("MOCK_FALLBACK_THRESHOLD"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			threshold = n
		}
	}
	duration := transport_mock.DefaultFallbackDuration
	if raw := os.Getenv("MOCK_FALLBACK_DURATION"); raw != "" {
		if d, err := time.ParseDuration(raw); err == nil && d > 0 {
			duration = d
		}
	}

	cfg := transport_mock.Config{
		MinLatency:     minLatency,
		MaxLatency:     maxLatency,
		DisableLatency: minLatency == 0 && maxLatency == 0,
		Pool:           transport_mock.NewPool(poolSize),
	}
	return cfg, threshold, duration
}

func poolSizeBounds(p *transport_mock.Pool) (int, int) {
	imgs := p.Images()
	if len(imgs) == 0 {
		return 0, 0
	}
	minSz, maxSz := len(imgs[0]), len(imgs[0])
	for _, b := range imgs[1:] {
		if len(b) < minSz {
			minSz = len(b)
		}
		if len(b) > maxSz {
			maxSz = len(b)
		}
	}
	return minSz, maxSz
}

func validateUserAgent(ua string) error {
	if !uaNameVersion.MatchString(ua) {
		return errors.New("USER_AGENT must start with name/version")
	}

	if !uaContact.MatchString(ua) {
		return errors.New("USER_AGENT must include contact info in parentheses (an email with @ or an http URL)")
	}

	lower := strings.ToLower(ua)
	if !strings.Contains(lower, "bot") {
		return errors.New("USER_AGENT must contain \"bot\"")
	}

	for _, prefix := range forbiddenUAPrefixes {
		if strings.HasPrefix(lower, prefix) {
			return fmt.Errorf("USER_AGENT must not start with %q", prefix)
		}
	}

	return nil
}
