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
	reducer "tp-wikimedia/top20_reducer/reducer"
)

func loadConfig() (reducer.ReducerConfig, error) {
	id, err := strconv.Atoi(os.Getenv("REPLICA_ID"))
	if err != nil || id <= 0 {
		return reducer.ReducerConfig{}, errors.New("REPLICA_ID environment variable is required and must be a positive number")
	}

	parserQuantity, err := strconv.Atoi(os.Getenv("PARSER_QUANTITY"))
	if err != nil || parserQuantity <= 0 {
		return reducer.ReducerConfig{}, errors.New("PARSER_QUANTITY environment variable is required and must be a positive number")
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

	joinAmount, err := strconv.Atoi(os.Getenv("JOIN_AMOUNT"))
	if err != nil || joinAmount <= 0 {
		return reducer.ReducerConfig{}, errors.New("JOIN_AMOUNT environment variable is required and must be a positive number")
	}

	joinPrefix := os.Getenv("JOIN_PREFIX")
	if joinPrefix == "" {
		return reducer.ReducerConfig{}, errors.New("JOIN_PREFIX environment variable is required")
	}

	return reducer.ReducerConfig{
		Id:             id,
		MomHost:        momHost,
		MomPort:        momPort,
		ReducerPrefix:  top20Prefix,
		ParserQuantity: parserQuantity,
		JoinPrefix:     joinPrefix,
		JoinAmount:     joinAmount,
	}, nil
}

func createMiddlewares(config reducer.ReducerConfig) (middleware.Middleware, middleware.Middleware, error) {
	connSettings := middleware.ConnSettings{Hostname: config.MomHost, Port: config.MomPort}

	partitionKey := fmt.Sprintf("%s_%d", config.ReducerPrefix, config.Id)
	inputExchange, err := middleware.CreateExchangeMiddleware(config.ReducerPrefix, []string{partitionKey}, connSettings)
	if err != nil {
		return nil, nil, err
	}

	joinExchange, err := middleware.CreateExchangeMiddleware(config.JoinPrefix, nil, connSettings)
	if err != nil {
		inputExchange.Close()
		return nil, nil, err
	}

	return inputExchange, joinExchange, nil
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

	progressServer, err := progress.StartFromEnv()
	if err != nil {
		slog.Error("While starting progress server", "err", err)
		return 1
	}
	defer progressServer.Close()

	inputExchange, joinExchange, err := createMiddlewares(config)
	if err != nil {
		slog.Error("While creating middlewares", "err", err)
		return 1
	}

	server, err := reducer.NewReducer(config, inputExchange, joinExchange)
	if err != nil {
		slog.Error("While loading reducer state", "err", err)
		return 1
	}

	slog.Info("node started")

	ready.Mark()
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
