package main

import (
	"errors"
	"log/slog"
	"os"
	"strconv"
	"tp-wikimedia/common/logging"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/progress"
	"tp-wikimedia/common/ready"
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

	controlExchange := os.Getenv("CONTROL_EXCHANGE")
	if controlExchange == "" {
		controlExchange = filterPrefix + "_control"
	}

	resultsQueue := os.Getenv("Q5_QUEUE")
	if resultsQueue == "" {
		return filter.FilterConfig{}, errors.New("Q5_QUEUE environment variable is required")
	}

	countWordsAmount, err := strconv.Atoi(os.Getenv("COUNT_WORDS_AMOUNT"))
	if err != nil || countWordsAmount <= 0 {
		return filter.FilterConfig{}, errors.New("COUNT_WORDS_AMOUNT environment variable is required and must be a positive number")
	}

	resultsQ5Quantity := 1
	if raw := os.Getenv("RESULTS_Q5_QUANTITY"); raw != "" {
		if q, err := strconv.Atoi(raw); err == nil && q > 0 {
			resultsQ5Quantity = q
		}
	}

	return filter.FilterConfig{
		Id:                id,
		MomHost:           momHost,
		MomPort:           momPort,
		Queue2021:         queue2021,
		PromedioExchange:  promedioExchange,
		FilterPrefix:      filterPrefix,
		ControlExchange:   controlExchange,
		ResultsQueue:      resultsQueue,
		CountWordsAmount:  countWordsAmount,
		ResultsQ5Quantity: resultsQ5Quantity,
	}, nil
}

func createMiddlewares(config filter.FilterConfig) (middleware.Middleware, middleware.Middleware, middleware.Middleware, middleware.Middleware, error) {
	connSettings := middleware.ConnSettings{Hostname: config.MomHost, Port: config.MomPort}

	inputQueue, err := middleware.CreateExchangeMiddleware(config.Queue2021, []string{strconv.Itoa(config.Id)}, connSettings)
	if err != nil {
		return nil, nil, nil, nil, err
	}

	promedioExchange, err := middleware.CreateFanoutExchangeMiddleware(config.PromedioExchange, config.PromedioExchange+"_"+strconv.Itoa(config.Id), connSettings)
	if err != nil {
		inputQueue.Close()
		return nil, nil, nil, nil, err
	}

	controlKeys := []string{filter.ControlEOFKey, strconv.Itoa(config.Id)}
	controlExchange, err := middleware.CreateExchangeMiddleware(config.ControlExchange, controlKeys, connSettings)
	if err != nil {
		inputQueue.Close()
		promedioExchange.Close()
		return nil, nil, nil, nil, err
	}

	resultsQueue, err := middleware.CreateExchangeMiddleware(config.ResultsQueue, nil, connSettings)
	if err != nil {
		inputQueue.Close()
		promedioExchange.Close()
		controlExchange.Close()
		return nil, nil, nil, nil, err
	}

	return inputQueue, promedioExchange, controlExchange, resultsQueue, nil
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

	progressServer, err := progress.StartFromEnv()
	if err != nil {
		slog.Error("While starting progress server", "err", err)
		return 1
	}
	defer progressServer.Close()

	inputQueue, promedioExchange, controlExchange, resultsQueue, err := createMiddlewares(config)
	if err != nil {
		slog.Error("While creating middlewares", "err", err)
		return 1
	}

	server := filter.NewFilter(config, inputQueue, promedioExchange, controlExchange, resultsQueue)

	slog.Info("node started")

	ready.Mark()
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
