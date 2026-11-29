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
	"tp-wikimedia/count_words/count_words"
)

func loadConfig() (count_words.CountWordsConfig, error) {
	id, err := strconv.Atoi(os.Getenv("REPLICA_ID"))
	if err != nil || id <= 0 {
		return count_words.CountWordsConfig{}, errors.New("REPLICA_ID environment variable is required and must be a positive number")
	}

	momPort, err := strconv.Atoi(os.Getenv("RABBIT_PORT"))
	if err != nil {
		return count_words.CountWordsConfig{}, errors.New("RABBIT_PORT environment variable is required and must be a number")
	}

	momHost := os.Getenv("RABBIT_HOST")
	if momHost == "" {
		return count_words.CountWordsConfig{}, errors.New("RABBIT_HOST environment variable is required")
	}

	wordsExchange := os.Getenv("WORDS_EXCHANGE")
	if wordsExchange == "" {
		return count_words.CountWordsConfig{}, errors.New("WORDS_EXCHANGE environment variable is required")
	}

	wordsQueue := os.Getenv("WORDS_QUEUE")
	if wordsQueue == "" {
		return count_words.CountWordsConfig{}, errors.New("WORDS_QUEUE environment variable is required")
	}

	queue2020 := os.Getenv("QUEUE_2020")
	if queue2020 == "" {
		return count_words.CountWordsConfig{}, errors.New("QUEUE_2020 environment variable is required")
	}

	queue2021 := os.Getenv("QUEUE_2021")
	if queue2021 == "" {
		return count_words.CountWordsConfig{}, errors.New("QUEUE_2021 environment variable is required")
	}

	countWordsPrefix := os.Getenv("COUNT_WORDS_PREFIX")
	if countWordsPrefix == "" {
		return count_words.CountWordsConfig{}, errors.New("COUNT_WORDS_PREFIX environment variable is required")
	}

	parsers, err := strconv.Atoi(os.Getenv("PARSER_QUANTITY"))
	if err != nil || parsers <= 0 {
		return count_words.CountWordsConfig{}, errors.New("PARSER_QUANTITY environment variable is required and must be a positive number")
	}

	sumQ5Quantity := 1
	if raw := os.Getenv("SUM_Q5_QUANTITY"); raw != "" {
		if q, err := strconv.Atoi(raw); err == nil && q > 0 {
			sumQ5Quantity = q
		}
	}

	filterQ5Quantity := 1
	if raw := os.Getenv("FILTER_Q5_QUANTITY"); raw != "" {
		if q, err := strconv.Atoi(raw); err == nil && q > 0 {
			filterQ5Quantity = q
		}
	}

	return count_words.CountWordsConfig{
		Id:               id,
		MomHost:          momHost,
		MomPort:          momPort,
		WordsExchange:    wordsExchange,
		WordsQueue:       wordsQueue,
		Queue2020:        queue2020,
		Queue2021:        queue2021,
		CountWordsPrefix: countWordsPrefix,
		Parsers:          parsers,
		SumQ5Quantity:    sumQ5Quantity,
		FilterQ5Quantity: filterQ5Quantity,
	}, nil
}

func createMiddlewares(config count_words.CountWordsConfig) (middleware.Middleware, middleware.Middleware, middleware.Middleware, middleware.Middleware, error) {
	connSettings := middleware.ConnSettings{Hostname: config.MomHost, Port: config.MomPort}

	inputExchange, err := middleware.CreateExchangeMiddleware(config.WordsQueue, []string{strconv.Itoa(config.Id)}, connSettings)
	if err != nil {
		return nil, nil, nil, nil, err
	}

	controlKeys := []string{count_words.ControlEOFKey, strconv.Itoa(config.Id)}
	controlExchange, err := middleware.CreateExchangeMiddleware(config.CountWordsPrefix+"_control", controlKeys, connSettings)
	if err != nil {
		inputExchange.Close()
		return nil, nil, nil, nil, err
	}

	queue2020, err := middleware.CreateExchangeMiddleware(config.Queue2020, nil, connSettings)
	if err != nil {
		inputExchange.Close()
		controlExchange.Close()
		return nil, nil, nil, nil, err
	}

	queue2021, err := middleware.CreateExchangeMiddleware(config.Queue2021, nil, connSettings)
	if err != nil {
		inputExchange.Close()
		controlExchange.Close()
		queue2020.Close()
		return nil, nil, nil, nil, err
	}

	return inputExchange, controlExchange, queue2020, queue2021, nil
}

func run() int {
	config, err := loadConfig()
	if err != nil {
		slog.Error("While loading config", "err", err)
		return 1
	}

	if err := logging.Init("count_words", config.Id); err != nil {
		slog.Error("While initializing logs", "err", err)
		return 1
	}

	progressServer, err := progress.StartFromEnv()
	if err != nil {
		slog.Error("While starting progress server", "err", err)
		return 1
	}
	defer progressServer.Close()

	inputExchange, controlExchange, queue2020, queue2021, err := createMiddlewares(config)
	if err != nil {
		slog.Error("While creating middlewares", "err", err)
		return 1
	}

	server := count_words.NewCountWords(config, inputExchange, controlExchange, queue2020, queue2021)

	slog.Info("node started")

	ready.Mark()
	if err := server.Run(); err != nil {
		slog.Error("While running count words", "err", err)
		return 1
	}

	slog.Info("node stopped")
	return 0
}

func main() {
	os.Exit(run())
}
