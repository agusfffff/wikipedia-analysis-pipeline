package main

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"tp-wikimedia/common/logging"
	"tp-wikimedia/common/middleware"
	reducer "tp-wikimedia/top20_reducer/reducer"
)

func loadConfig() (reducer.ReducerConfig, error) {
	id, err := strconv.Atoi(os.Getenv("REPLICA_ID"))
	if err != nil || id <= 0 {
		return reducer.ReducerConfig{}, errors.New("REPLICA_ID environment variable is required and must be a positive number")
	}

	sumAmount, err := strconv.Atoi(os.Getenv("SUM_AMOUNT"))
	if err != nil || sumAmount <= 0 {
		return reducer.ReducerConfig{}, errors.New("SUM_AMOUNT environment variable is required and must be a positive number")
	}

	momPort, err := strconv.Atoi(os.Getenv("RABBIT_PORT"))
	if err != nil {
		return reducer.ReducerConfig{}, errors.New("RABBIT_PORT environment variable is required and must be a number")
	}

	momHost := os.Getenv("RABBIT_HOST")
	if momHost == "" {
		return reducer.ReducerConfig{}, errors.New("RABBIT_HOST environment variable is required")
	}

	top20Prefix := os.Getenv("TOP20_PREFIX")
	if top20Prefix == "" {
		return reducer.ReducerConfig{}, errors.New("TOP20_PREFIX environment variable is required")
	}

	top20ParcialQueue := os.Getenv("TOP20_PARCIAL_QUEUE")
	if top20ParcialQueue == "" {
		return reducer.ReducerConfig{}, errors.New("TOP20_PARCIAL_QUEUE environment variable is required")
	}

	return reducer.ReducerConfig{
		Id:            id,
		MomHost:       momHost,
		MomPort:       momPort,
		ReducerPrefix: top20Prefix,
		Top20Exchange: top20ParcialQueue,
		SumAmount:     sumAmount,
	}, nil
}

func createMiddlewares(config reducer.ReducerConfig) (middleware.Middleware, middleware.Middleware, error) {
	connSettings := middleware.ConnSettings{Hostname: config.MomHost, Port: config.MomPort}

	partitionKey := fmt.Sprintf("%s_%d", config.ReducerPrefix, config.Id)
	inputExchange, err := middleware.CreateExchangeMiddleware(config.ReducerPrefix, []string{partitionKey}, connSettings)
	if err != nil {
		return nil, nil, err
	}

	top20Queue, err := middleware.CreateQueueMiddleware(config.Top20Exchange, connSettings)
	if err != nil {
		inputExchange.Close()
		return nil, nil, err
	}

	return inputExchange, top20Queue, nil
}

func run() int {
	config, err := loadConfig()
	if err != nil {
		slog.Error("While loading config", "err", err)
		return 1
	}

	if err := logging.Init("top20_reducer", config.Id); err != nil {
		slog.Error("While initializing logs", "err", err)
		return 1
	}

	inputExchange, top20Queue, err := createMiddlewares(config)
	if err != nil {
		slog.Error("While creating middlewares", "err", err)
		return 1
	}

	server := reducer.NewReducer(config, inputExchange, top20Queue)

	slog.Info("node started")

	if err := server.Run(); err != nil {
		slog.Error("While running reducer", "err", err)
		return 1
	}

	slog.Info("node stopped")
	return 0
}

func main() {
	os.Exit(run())
}
