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
	"tp-wikimedia/split_words/split_words"
)

func loadConfig() (split_words.SplitWordsConfig, error) {
	id := 1
	if idStr := os.Getenv("REPLICA_ID"); idStr != "" {
		var err error
		id, err = strconv.Atoi(idStr)
		if err != nil || id <= 0 {
			return split_words.SplitWordsConfig{}, errors.New("REPLICA_ID must be a positive number")
		}
	}

	momPort := 5672
	if portStr := os.Getenv("RABBIT_PORT"); portStr != "" {
		var err error
		momPort, err = strconv.Atoi(portStr)
		if err != nil {
			return split_words.SplitWordsConfig{}, errors.New("RABBIT_PORT must be a number")
		}
	}

	momHost := os.Getenv("RABBIT_HOST")
	if momHost == "" {
		return split_words.SplitWordsConfig{}, errors.New("RABBIT_HOST environment variable is required")
	}

	wordsExchange := os.Getenv("WORDS_EXCHANGE")
	if wordsExchange == "" {
		return split_words.SplitWordsConfig{}, errors.New("WORDS_EXCHANGE environment variable is required")
	}

	wordsQueue := os.Getenv("WORDS_QUEUE")
	if wordsQueue == "" {
		wordsQueue = "words.split_words"
	}

	splitWordsExchange := os.Getenv("SPLIT_WORDS_EXCHANGE")
	if splitWordsExchange == "" {
		return split_words.SplitWordsConfig{}, errors.New("SPLIT_WORDS_EXCHANGE environment variable is required")
	}

	splitWordsPrefix := os.Getenv("SPLIT_WORDS_PREFIX")
	if splitWordsPrefix == "" {
		splitWordsPrefix = "q3"
	}

	partitionsR := 2
	if rStr := os.Getenv("PARTITIONS_R"); rStr != "" {
		var err error
		partitionsR, err = strconv.Atoi(rStr)
		if err != nil || partitionsR <= 0 {
			return split_words.SplitWordsConfig{}, errors.New("PARTITIONS_R must be a positive number")
		}
	}

	parsers := 1
	if tokStr := os.Getenv("PARSER_QUANTITY"); tokStr != "" {
		var err error
		parsers, err = strconv.Atoi(tokStr)
		if err != nil || parsers <= 0 {
			return split_words.SplitWordsConfig{}, errors.New("PARSER_QUANTITY must be a positive number")
		}
	}

	return split_words.SplitWordsConfig{
		Id:                 id,
		MomHost:            momHost,
		MomPort:            momPort,
		WordsExchange:      wordsExchange,
		WordsQueue:         wordsQueue,
		SplitWordsExchange: splitWordsExchange,
		SplitWordsPrefix:   splitWordsPrefix,
		PartitionsR:        partitionsR,
		Parsers:            parsers,
	}, nil
}

func createMiddlewares(config split_words.SplitWordsConfig) (middleware.Middleware, middleware.Middleware, middleware.Middleware, error) {
	connSettings := middleware.ConnSettings{Hostname: config.MomHost, Port: config.MomPort}

	inputExchange, err := middleware.CreateExchangeMiddleware(config.WordsQueue, []string{strconv.Itoa(config.Id)}, connSettings)
	if err != nil {
		return nil, nil, nil, err
	}

	controlKeys := []string{split_words.ControlEOFKey, strconv.Itoa(config.Id)}
	controlExchange, err := middleware.CreateExchangeMiddleware(config.SplitWordsPrefix+"_control", controlKeys, connSettings)
	if err != nil {
		inputExchange.Close()
		return nil, nil, nil, err
	}

	splitWordsExchange, err := middleware.CreateExchangeMiddleware(config.SplitWordsExchange, nil, connSettings)
	if err != nil {
		inputExchange.Close()
		controlExchange.Close()
		return nil, nil, nil, err
	}

	return inputExchange, controlExchange, splitWordsExchange, nil
}

func run() int {
	config, err := loadConfig()
	if err != nil {
		slog.Error("While loading config", "err", err)
		return 1
	}

	if err := logging.Init("split_words", config.Id); err != nil {
		slog.Error("While initializing logs", "err", err)
		return 1
	}

	progressServer, err := progress.StartFromEnv()
	if err != nil {
		slog.Error("While starting progress server", "err", err)
		return 1
	}
	defer progressServer.Close()

	inputExchange, controlExchange, splitWordsExchange, err := createMiddlewares(config)
	if err != nil {
		slog.Error("While creating middlewares", "err", err)
		return 1
	}

	server := split_words.NewSplitWords(config, inputExchange, controlExchange, splitWordsExchange)

	slog.Info("node started", "id", config.Id, "partitions_r", config.PartitionsR, "prefix", config.SplitWordsPrefix)

	ready.Mark()
	if err := server.Run(); err != nil {
		slog.Error("While running split_words", "err", err)
		return 1
	}

	slog.Info("node stopped")
	return 0
}

func main() {
	os.Exit(run())
}
