package main

import (
	"errors"
	"log/slog"
	"os"
	"strconv"
	"tp-wikimedia/common/logging"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/filter_q5/filter"
)

func loadConfig() (filter.FilterConfig, error) {
	id, err := strconv.Atoi(os.Getenv("REPLICA_ID"))
	if err != nil {
		return filter.FilterConfig{}, errors.New("REPLICA_ID environment variable is required and must be a positive number")
	}

	momPort, err := strconv.Atoi(os.Getenv("RABBIT_PORT"))
	if err != nil {
		return filter.FilterConfig{}, errors.New("RABBIT_PORT environment variable is required and must be a number")
	}

	momHost := os.Getenv("RABBIT_HOST")
	if momHost == "" {
		return filter.FilterConfig{}, errors.New("RABBIT_HOST environment variable is required")
	}

	queue2021 := os.Getenv("QUEUE_2021")
	if queue2021 == "" {
		return filter.FilterConfig{}, errors.New("QUEUE_2021 environment variable is required")
	}

	promedioExchange := os.Getenv("PROMEDIO_EXCHANGE")
	if promedioExchange == "" {
		return filter.FilterConfig{}, errors.New("PROMEDIO_EXCHANGE environment variable is required")
	}

	filterPrefix := os.Getenv("FILTER_PREFIX")
	if filterPrefix == "" {
		return filter.FilterConfig{}, errors.New("FILTER_PREFIX environment variable is required")
	}

	resultsExchange := os.Getenv("RESULTS_EXCHANGE")
	if resultsExchange == "" {
		return filter.FilterConfig{}, errors.New("RESULTS_EXCHANGE environment variable is required")
	}

	saveDir := os.Getenv("SAVE_DIR")
	if saveDir == "" {
		return filter.FilterConfig{}, errors.New("SAVE_DIR environment variable is required")
	}

	countWordsAmount, err := strconv.Atoi(os.Getenv("COUNT_WORDS_AMOUNT"))
	if err != nil || countWordsAmount <= 0 {
		return filter.FilterConfig{}, errors.New("COUNT_WORDS_AMOUNT environment variable is required and must be a positive number")
	}

	return filter.FilterConfig{
		Id:               id,
		MomHost:          momHost,
		MomPort:          momPort,
		Queue2021:        queue2021,
		PromedioExchange: promedioExchange,
		FilterPrefix:     filterPrefix,
		ResultsExchange:  resultsExchange,
		SaveDir:          saveDir,
		CountWordsAmount: countWordsAmount,
	}, nil
}

func createMiddlewares(config filter.FilterConfig) (middleware.Middleware, middleware.Middleware, middleware.Middleware, middleware.Middleware, error) {
	connSettings := middleware.ConnSettings{Hostname: config.MomHost, Port: config.MomPort}

	inputQueue, err := middleware.CreateQueueMiddleware(config.Queue2021, connSettings)
	if err != nil {
		return nil, nil, nil, nil, err
	}

	promedioKeys := []string{filter.PromedioKey, strconv.Itoa(config.Id)}
	promedioExchange, err := middleware.CreateExchangeMiddleware(config.PromedioExchange, promedioKeys, connSettings)
	if err != nil {
		inputQueue.Close()
		return nil, nil, nil, nil, err
	}

	controlKeys := []string{filter.ControlEOFKey, strconv.Itoa(config.Id)}
	controlExchange, err := middleware.CreateExchangeMiddleware(config.FilterPrefix+"_control", controlKeys, connSettings)
	if err != nil {
		inputQueue.Close()
		promedioExchange.Close()
		return nil, nil, nil, nil, err
	}

	resultsExchange, err := middleware.CreateExchangeMiddleware(config.ResultsExchange, nil, connSettings)
	if err != nil {
		inputQueue.Close()
		promedioExchange.Close()
		controlExchange.Close()
		return nil, nil, nil, nil, err
	}

	return inputQueue, promedioExchange, controlExchange, resultsExchange, nil
}

func run() int {
	config, err := loadConfig()
	if err != nil {
		slog.Error("While loading config", "err", err)
		return 1
	}

	if err := logging.Init("filter_q5", config.Id); err != nil {
		slog.Error("While initializing logs", "err", err)
		return 1
	}

	inputQueue, promedioExchange, controlExchange, resultsExchange, err := createMiddlewares(config)
	if err != nil {
		slog.Error("While creating middlewares", "err", err)
		return 1
	}

	server := filter.NewFilter(config, inputQueue, promedioExchange, controlExchange, resultsExchange)

	slog.Info("node started")

	if err := server.Run(); err != nil {
		slog.Error("While running filter", "err", err)
		return 1
	}

	slog.Info("node stopped")
	return 0
}

func main() {
	os.Exit(run())
}
