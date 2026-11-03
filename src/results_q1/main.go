package main

import (
	"errors"
	"log/slog"
	"os"
	"strconv"

	"tp-wikimedia/common/logging"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/shutdown"
	"tp-wikimedia/results_q1/q1"
)

type config struct {
	replicaID              int
	numReplicas            int
	momHost                string
	momPort                int
	parsedArticlesExchange string
	inputQueue             string
	resultsExchange        string
	gatewayRoutingKey      string
}

func loadConfig() (config, error) {
	id, err := strconv.Atoi(os.Getenv("REPLICA_ID"))
	if err != nil || id <= 0 {
		return config{}, errors.New("REPLICA_ID environment variable is required and must be a positive number")
	}

	numReplicas := 1
	if raw := os.Getenv("NUM_REPLICAS"); raw != "" {
		numReplicas, err = strconv.Atoi(raw)
		if err != nil || numReplicas <= 0 {
			return config{}, errors.New("NUM_REPLICAS environment variable must be a positive number")
		}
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

	gatewayRoutingKey := os.Getenv("GATEWAY_ROUTING_KEY")
	if gatewayRoutingKey == "" {
		return config{}, errors.New("GATEWAY_ROUTING_KEY environment variable is required")
	}

	return config{
		replicaID:              id,
		numReplicas:            numReplicas,
		momHost:                momHost,
		momPort:                momPort,
		parsedArticlesExchange: parsedArticlesExchange,
		inputQueue:             inputQueue,
		resultsExchange:        resultsExchange,
		gatewayRoutingKey:      gatewayRoutingKey,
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

	if cfg.numReplicas > 1 {
		slog.Warn("NUM_REPLICAS > 1 splits each client's articles across replicas, which breaks Q1 accumulation; run a single instance until client partitioning is added to the routing key")
	}

	connSettings := middleware.ConnSettings{Hostname: cfg.momHost, Port: cfg.momPort}

	input, err := middleware.CreateTopicConsumerMiddleware(cfg.parsedArticlesExchange, cfg.inputQueue, q1.BindingKeys, connSettings)
	if err != nil {
		logFatal("while creating input middleware", err)
	}

	output, err := middleware.CreateExchangeMiddleware(cfg.resultsExchange, []string{cfg.gatewayRoutingKey}, connSettings)
	if err != nil {
		logFatal("while creating output middleware", err)
	}
	defer output.Close()

	shutdown.StopConsumingOnSignal(input)

	slog.Info("results_q1 started", "input_exchange", cfg.parsedArticlesExchange, "queue", cfg.inputQueue, "results_exchange", cfg.resultsExchange, "gateway_key", cfg.gatewayRoutingKey)
	if err := q1.New(input, output).Run(); err != nil {
		slog.Error("results_q1 stopped with error", "err", err)
	}
}

func logFatal(msg string, err error) {
	slog.Error(msg, "err", err)
	os.Exit(1)
}
