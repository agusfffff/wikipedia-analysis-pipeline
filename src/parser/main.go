package main

import (
	"errors"
	"log/slog"
	"os"
	"strconv"

	"tp-wikimedia/common/logging"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/parser/parser"
)

type Config struct {
	Id                     int
	MomHost                string
	MomPort                int
	InputQueue             string
	ParsedArticlesExchange string
	ControlExchange        string
}

func loadConfig() (Config, error) {
	id, err := strconv.Atoi(os.Getenv("REPLICA_ID"))
	if err != nil || id <= 0 {
		return Config{}, errors.New("REPLICA_ID environment variable is required and must be a positive number")
	}

	momPort, err := strconv.Atoi(os.Getenv("RABBIT_PORT"))
	if err != nil {
		return Config{}, errors.New("RABBIT_PORT environment variable is required and must be a number")
	}

	momHost := os.Getenv("RABBIT_HOST")
	if momHost == "" {
		return Config{}, errors.New("RABBIT_HOST environment variable is required")
	}

	inputQueue := os.Getenv("ARTICLES_QUEUE")
	if inputQueue == "" {
		return Config{}, errors.New("ARTICLES_QUEUE environment variable is required")
	}

	parsedArticlesExchange := os.Getenv("PARSED_ARTICLES_EXCHANGE")
	if parsedArticlesExchange == "" {
		return Config{}, errors.New("PARSED_ARTICLES_EXCHANGE environment variable is required")
	}

	controlExchange := os.Getenv("CONTROL_EXCHANGE")
	if controlExchange == "" {
		return Config{}, errors.New("CONTROL_EXCHANGE environment variable is required")
	}

	return Config{
		Id:                     id,
		MomHost:                momHost,
		MomPort:                momPort,
		InputQueue:             inputQueue,
		ParsedArticlesExchange: parsedArticlesExchange,
		ControlExchange:        controlExchange,
	}, nil
}

func createMiddlewares(config Config) (middleware.Middleware, middleware.Middleware, middleware.Middleware, error) {
	connSettings := middleware.ConnSettings{Hostname: config.MomHost, Port: config.MomPort}

	inputQueue, err := middleware.CreateQueueMiddleware(config.InputQueue, connSettings)
	if err != nil {
		return nil, nil, nil, err
	}

	topicExchange, err := middleware.CreateTopicExchangeMiddleware(config.ParsedArticlesExchange, connSettings)
	if err != nil {
		inputQueue.Close()
		return nil, nil, nil, err
	}

	controlExchange, err := middleware.CreateFanoutExchangeMiddleware(config.ControlExchange, "", connSettings)
	if err != nil {
		inputQueue.Close()
		topicExchange.Close()
		return nil, nil, nil, err
	}

	return inputQueue, topicExchange, controlExchange, nil
}

func run() int {
	config, err := loadConfig()
	if err != nil {
		slog.Error("While loading config", "err", err)
		return 1
	}

	if err := logging.Init("parser", config.Id); err != nil {
		slog.Error("While initializing logs", "err", err)
		return 1
	}

	inputQueue, topicExchange, controlExchange, err := createMiddlewares(config)
	if err != nil {
		slog.Error("While creating middlewares", "err", err)
		return 1
	}
	defer inputQueue.Close()
	defer topicExchange.Close()
	defer controlExchange.Close()

	slog.Info("node started", "input", config.InputQueue, "exchange", config.ParsedArticlesExchange, "control", config.ControlExchange)

	if err := parser.NewParser(topicExchange, controlExchange, config.Id).Run(inputQueue); err != nil {
		slog.Error("While running parser", "err", err)
		return 1
	}

	slog.Info("node stopped")
	return 0
}

func main() {
	os.Exit(run())
}
