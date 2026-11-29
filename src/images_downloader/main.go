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

const requestTimeout = 30 * time.Second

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

	httpClient := &http.Client{Timeout: requestTimeout}
	if config.MockImages {
		httpClient.Transport = transport_mock.NewTransport()
		slog.Warn("using wikimedia stub/mock, no real requests will be made")
	}
	server := downloader.NewDownloader(config, httpClient, inputQueue, controlExchange, resultsQueue)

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
