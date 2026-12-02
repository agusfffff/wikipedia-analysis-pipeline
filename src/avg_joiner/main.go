package main

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"tp-wikimedia/avg_joiner/join"
	"tp-wikimedia/common/logging"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/progress"
	"tp-wikimedia/common/ready"
)

func loadConfig() (join.JoinConfig, error) {
	id, err := strconv.Atoi(os.Getenv("REPLICA_ID"))
	if err != nil || id <= 0 {
		return join.JoinConfig{}, errors.New("REPLICA_ID environment variable is required and must be a positive number")
	}

	sumQuantity, err := strconv.Atoi(os.Getenv("SUM_QUANTITY"))
	if err != nil || sumQuantity <= 0 {
		return join.JoinConfig{}, errors.New("SUM_QUANTITY environment variable is required and must be a positive number")
	}

	momPort, err := strconv.Atoi(os.Getenv("RABBIT_PORT"))
	if err != nil {
		return join.JoinConfig{}, errors.New("RABBIT_PORT environment variable is required and must be a number")
	}

	momHost := os.Getenv("RABBIT_HOST")
	if momHost == "" {
		return join.JoinConfig{}, errors.New("RABBIT_HOST environment variable is required")
	}

	joinPrefix := os.Getenv("JOIN_PREFIX")
	if joinPrefix == "" {
		return join.JoinConfig{}, errors.New("JOIN_PREFIX environment variable is required")
	}

	promedioExchange := os.Getenv("PROMEDIO_EXCHANGE")
	if promedioExchange == "" {
		return join.JoinConfig{}, errors.New("PROMEDIO_EXCHANGE environment variable is required")
	}

	return join.JoinConfig{
		Id:               id,
		MomHost:          momHost,
		MomPort:          momPort,
		JoinPrefix:       joinPrefix,
		PromedioExchange: promedioExchange,
		SumQuantity:      sumQuantity,
	}, nil
}

func createMiddlewares(config join.JoinConfig) (middleware.Middleware, middleware.Middleware, error) {
	connSettings := middleware.ConnSettings{Hostname: config.MomHost, Port: config.MomPort}

	partitionKey := fmt.Sprintf("%s_%d", config.JoinPrefix, config.Id)
	inputExchange, err := middleware.CreateExchangeMiddleware(config.JoinPrefix, []string{partitionKey}, connSettings)
	if err != nil {
		return nil, nil, err
	}

	filtersExchange, err := middleware.CreateFanoutExchangeMiddleware(config.PromedioExchange, "", connSettings)
	if err != nil {
		inputExchange.Close()
		return nil, nil, err
	}

	return inputExchange, filtersExchange, nil
}

func run() int {
	config, err := loadConfig()
	if err != nil {
		slog.Error("While loading config", "err", err)
		return 1
	}

	if err := logging.Init("avg_joiner", config.Id); err != nil {
		slog.Error("While initializing logs", "err", err)
		return 1
	}

	progressServer, err := progress.StartFromEnv()
	if err != nil {
		slog.Error("While starting progress server", "err", err)
		return 1
	}
	defer progressServer.Close()

	inputExchange, filtersExchange, err := createMiddlewares(config)
	if err != nil {
		slog.Error("While creating middlewares", "err", err)
		return 1
	}

	server, err := join.NewJoin(config, inputExchange, filtersExchange)
	if err != nil {
		slog.Error("While creating join", "err", err)
		return 1
	}

	slog.Info("node started")

	ready.Mark()
	if err := server.Run(); err != nil {
		slog.Error("While running join", "err", err)
		return 1
	}

	slog.Info("node stopped")
	return 0
}

func main() {
	os.Exit(run())
}
