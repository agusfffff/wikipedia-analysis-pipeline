package main

import (
	"errors"
	"log/slog"
	"os"
	"strconv"

	"tp-wikimedia/common/logging"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/shutdown"
	"tp-wikimedia/tokenizer/tokenizer"
)

type config struct {
	replicaID              int
	momHost                string
	momPort                int
	parsedArticlesExchange string
	abstractQueue          string
	wordsExchange          string
}

func loadConfig() (config, error) {
	id, err := strconv.Atoi(os.Getenv("REPLICA_ID"))
	if err != nil || id <= 0 {
		return config{}, errors.New("REPLICA_ID environment variable is required and must be a positive number")
	}

	momPort, err := strconv.Atoi(os.Getenv("RABBIT_PORT"))
	if err != nil {
		return config{}, errors.New("RABBIT_PORT environment variable is required and must be a number")
	}

	momHost := os.Getenv("RABBIT_HOST")
	if momHost == "" {
		return config{}, errors.New("RABBIT_HOST environment variable is required")
	}

	parsedArticlesExchange := os.Getenv("PARSED_ARTICLES_EXCHANGE")
	if parsedArticlesExchange == "" {
		return config{}, errors.New("PARSED_ARTICLES_EXCHANGE environment variable is required")
	}

	abstractQueue := os.Getenv("ABSTRACT_QUEUE")
	if abstractQueue == "" {
		return config{}, errors.New("ABSTRACT_QUEUE environment variable is required")
	}

	wordsExchange := os.Getenv("WORDS_EXCHANGE")
	if wordsExchange == "" {
		return config{}, errors.New("WORDS_EXCHANGE environment variable is required")
	}

	return config{
		replicaID:              id,
		momHost:                momHost,
		momPort:                momPort,
		parsedArticlesExchange: parsedArticlesExchange,
		abstractQueue:          abstractQueue,
		wordsExchange:          wordsExchange,
	}, nil
}

func main() {
	cfg, err := loadConfig()
	if err != nil {
		logFatal("invalid configuration", err)
	}

	if err := logging.Init("tokenizer", cfg.replicaID); err != nil {
		logFatal("while initializing logging", err)
	}

	connSettings := middleware.ConnSettings{Hostname: cfg.momHost, Port: cfg.momPort}

	input, err := middleware.CreateTopicConsumerMiddleware(cfg.parsedArticlesExchange, cfg.abstractQueue, tokenizer.AbstractBindingKeys, connSettings)
	if err != nil {
		logFatal("while creating input middleware", err)
	}

	output, err := middleware.CreateFanoutExchangeMiddleware(cfg.wordsExchange, "", connSettings)
	if err != nil {
		logFatal("while creating output middleware", err)
	}

	shutdown.StopConsumingOnSignal(input)

	slog.Info("tokenizer started", "input_exchange", cfg.parsedArticlesExchange, "queue", cfg.abstractQueue, "output_exchange", cfg.wordsExchange)
	if err := tokenizer.New(cfg.replicaID, input, output).Run(); err != nil {
		slog.Error("tokenizer stopped with error", "err", err)
	}
}

func logFatal(msg string, err error) {
	slog.Error(msg, "err", err)
	os.Exit(1)
}
