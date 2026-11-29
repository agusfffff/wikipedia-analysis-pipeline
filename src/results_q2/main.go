package main

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strconv"

	"tp-wikimedia/common/logging"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/progress"
	"tp-wikimedia/common/ready"
	"tp-wikimedia/results_q2/q2"
)

type config struct {
	replicaID       int
	momHost         string
	momPort         int
	inputQueue      string
	resultsExchange string
	controlExchange string
	parserQuantity  int
	resultsQuantity int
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

	inputQueue := os.Getenv("Q2_RESULTS_QUEUE")
	if inputQueue == "" {
		return config{}, errors.New("Q2_RESULTS_QUEUE environment variable is required")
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

	resultsQuantity, err := strconv.Atoi(os.Getenv("RESULTS_QUANTITY"))
	if err != nil || resultsQuantity <= 0 {
		return config{}, errors.New("RESULTS_QUANTITY environment variable is required and must be a positive number")
	}

	return config{
		replicaID:       id,
		momHost:         momHost,
		momPort:         momPort,
		inputQueue:      inputQueue,
		resultsExchange: resultsExchange,
		controlExchange: controlExchange,
		parserQuantity:  parserQuantity,
		resultsQuantity: resultsQuantity,
	}, nil
}

func main() {
	cfg, err := loadConfig()
	if err != nil {
		logFatal("invalid configuration", err)
	}

	if err := logging.Init("results_q2", cfg.replicaID); err != nil {
		logFatal("while initializing logging", err)
	}

	progressServer, err := progress.StartFromEnv()
	if err != nil {
		logFatal("while starting progress server", err)
	}
	defer progressServer.Close()

	connSettings := middleware.ConnSettings{Hostname: cfg.momHost, Port: cfg.momPort}

	input, err := middleware.CreateExchangeMiddleware(cfg.inputQueue, []string{strconv.Itoa(cfg.replicaID)}, connSettings)
	if err != nil {
		logFatal("while creating input middleware", err)
	}

	output, err := middleware.CreateExchangeMiddleware(cfg.resultsExchange, nil, connSettings)
	if err != nil {
		logFatal("while creating output middleware", err)
	}
	defer output.Close()

	controlQueue := fmt.Sprintf("%s_%d", cfg.controlExchange, cfg.replicaID)
	control, err := middleware.CreateFanoutExchangeMiddleware(cfg.controlExchange, controlQueue, connSettings)
	if err != nil {
		logFatal("while creating control middleware", err)
	}
	defer control.Close()

	slog.Info("results_q2 started", "queue", cfg.inputQueue, "results_exchange", cfg.resultsExchange, "control", cfg.controlExchange)
	ready.Mark()
	if err := q2.New(input, output, control, cfg.replicaID, cfg.parserQuantity, cfg.resultsQuantity).Run(); err != nil {
		slog.Error("results_q2 stopped with error", "err", err)
	}
}

func logFatal(msg string, err error) {
	slog.Error(msg, "err", err)
	os.Exit(1)
}
