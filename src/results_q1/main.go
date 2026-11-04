package main

import (
	"errors"
	"log/slog"
	"os"
	"strconv"

	"tp-wikimedia/common/logging"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/results_q1/q1"
)

type config struct {
	replicaID              int
	momHost                string
	momPort                int
	parsedArticlesExchange string
	inputQueue             string
	resultsExchange        string
	controlExchange        string
	parserQuantity         int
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

	inputQueue := os.Getenv("Q1_QUEUE")
	if inputQueue == "" {
		return config{}, errors.New("Q1_QUEUE environment variable is required")
	}

	resultsExchange := os.Getenv("RESULTS_EXCHANGE")
	if resultsExchange == "" {
		return config{}, errors.New("RESULTS_EXCHANGE environment variable is required")
	}

	controlExchange := os.Getenv("CONTROL_EXCHANGE")
	if controlExchange == "" {
		return config{}, errors.New("CONTROL_EXCHANGE environment variable is required")
	}

	parserQuantity, err := strconv.Atoi(os.Getenv("PARSER_QUANTITY"))
	if err != nil || parserQuantity <= 0 {
		return config{}, errors.New("PARSER_QUANTITY environment variable is required and must be a positive number")
	}

	return config{
		replicaID:              id,
		momHost:                momHost,
		momPort:                momPort,
		parsedArticlesExchange: parsedArticlesExchange,
		inputQueue:             inputQueue,
		resultsExchange:        resultsExchange,
		controlExchange:        controlExchange,
		parserQuantity:         parserQuantity,
	}, nil
}

func main() {
	cfg, err := loadConfig()
	if err != nil {
		logFatal("invalid configuration", err)
	}

	if err := logging.Init("results_q1", cfg.replicaID); err != nil {
		logFatal("while initializing logging", err)
	}

	connSettings := middleware.ConnSettings{Hostname: cfg.momHost, Port: cfg.momPort}

	input, err := middleware.CreateTopicConsumerMiddleware(cfg.parsedArticlesExchange, cfg.inputQueue, q1.BindingKeys, connSettings)
	if err != nil {
		logFatal("while creating input middleware", err)
	}

	output, err := middleware.CreateExchangeMiddleware(cfg.resultsExchange, nil, connSettings)
	if err != nil {
		logFatal("while creating output middleware", err)
	}
	defer output.Close()

	control, err := middleware.CreateFanoutExchangeMiddleware(cfg.controlExchange, "", connSettings)
	if err != nil {
		logFatal("while creating control middleware", err)
	}
	defer control.Close()

	slog.Info("results_q1 started", "input_exchange", cfg.parsedArticlesExchange, "queue", cfg.inputQueue, "results_exchange", cfg.resultsExchange, "control", cfg.controlExchange)
	if err := q1.New(input, output, control, cfg.replicaID, cfg.parserQuantity).Run(); err != nil {
		slog.Error("results_q1 stopped with error", "err", err)
	}
}

func logFatal(msg string, err error) {
	slog.Error(msg, "err", err)
	os.Exit(1)
}
