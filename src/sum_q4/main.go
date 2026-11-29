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
	"tp-wikimedia/sum_q4/sum"
)

func loadConfig() (sum.SumConfig, error) {
	id, err := strconv.Atoi(os.Getenv("REPLICA_ID"))
	if err != nil || id <= 0 {
		return sum.SumConfig{}, errors.New("REPLICA_ID environment variable is required and must be a positive number")
	}

	momPort, err := strconv.Atoi(os.Getenv("RABBIT_PORT"))
	if err != nil {
		return sum.SumConfig{}, errors.New("RABBIT_PORT environment variable is required and must be a number")
	}

	momHost := os.Getenv("RABBIT_HOST")
	if momHost == "" {
		return sum.SumConfig{}, errors.New("RABBIT_HOST environment variable is required")
	}

	wordsExchange := os.Getenv("WORDS_EXCHANGE")
	if wordsExchange == "" {
		return sum.SumConfig{}, errors.New("WORDS_EXCHANGE environment variable is required")
	}

	wordsQueue := os.Getenv("WORDS_QUEUE")
	if wordsQueue == "" {
		return sum.SumConfig{}, errors.New("WORDS_QUEUE environment variable is required")
	}

	sumPrefix := os.Getenv("SUM_PREFIX")
	if sumPrefix == "" {
		return sum.SumConfig{}, errors.New("SUM_PREFIX environment variable is required")
	}

	parsers, err := strconv.Atoi(os.Getenv("PARSER_QUANTITY"))
	if err != nil || parsers <= 0 {
		return sum.SumConfig{}, errors.New("PARSER_QUANTITY environment variable is required and must be a positive number")
	}

	top20Prefix := os.Getenv("TOP20_PREFIX")
	if top20Prefix == "" {
		return sum.SumConfig{}, errors.New("TOP20_PREFIX environment variable is required")
	}

	top20Amount, err := strconv.Atoi(os.Getenv("TOP20_AMOUNT"))
	if err != nil || top20Amount <= 0 {
		return sum.SumConfig{}, errors.New("TOP20_AMOUNT environment variable is required and must be a positive number")
	}

	return sum.SumConfig{
		Id:            id,
		MomHost:       momHost,
		MomPort:       momPort,
		WordsExchange: wordsExchange,
		WordsQueue:    wordsQueue,
		Top20Prefix:   top20Prefix,
		Top20Amount:   top20Amount,
		SumPrefix:     sumPrefix,
		Parsers:       parsers,
	}, nil
}

func createMiddlewares(config sum.SumConfig) (middleware.Middleware, middleware.Middleware, middleware.Middleware, error) {
	connSettings := middleware.ConnSettings{Hostname: config.MomHost, Port: config.MomPort}

	inputExchange, err := middleware.CreateExchangeMiddleware(config.WordsQueue, []string{strconv.Itoa(config.Id)}, connSettings)
	if err != nil {
		return nil, nil, nil, err
	}

	controlKeys := []string{sum.ControlEOFKey, strconv.Itoa(config.Id)}
	controlExchange, err := middleware.CreateExchangeMiddleware(config.SumPrefix+"_control", controlKeys, connSettings)
	if err != nil {
		inputExchange.Close()
		return nil, nil, nil, err
	}

	top20exchange, err := middleware.CreateExchangeMiddleware(config.Top20Prefix, nil, connSettings)
	if err != nil {
		inputExchange.Close()
		controlExchange.Close()
		return nil, nil, nil, err
	}

	return inputExchange, controlExchange, top20exchange, nil
}

func run() int {
	config, err := loadConfig()
	if err != nil {
		slog.Error("While loading config", "err", err)
		return 1
	}

	if err := logging.Init("sum_q4", config.Id); err != nil {
		slog.Error("While initializing logs", "err", err)
		return 1
	}

	progressServer, err := progress.StartFromEnv()
	if err != nil {
		slog.Error("While starting progress server", "err", err)
		return 1
	}
	defer progressServer.Close()

	inputExchange, controlExchange, top20exchange, err := createMiddlewares(config)
	if err != nil {
		slog.Error("While creating middlewares", "err", err)
		return 1
	}

	server := sum.NewSum(config, inputExchange, controlExchange, top20exchange)

	slog.Info("node started")

	ready.Mark()
	if err := server.Run(); err != nil {
		slog.Error("While running sum", "err", err)
		return 1
	}

	slog.Info("node stopped")
	return 0
}

func main() {
	os.Exit(run())
}
