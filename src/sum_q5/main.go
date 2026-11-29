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
	"tp-wikimedia/sum_q5/sum"
)

func loadConfig() (sum.SumConfig, error) {
	id, err := strconv.Atoi(os.Getenv("REPLICA_ID"))
	if err != nil || id <= 0 {
		return sum.SumConfig{}, errors.New("REPLICA_ID environment variable is required and must be a positive number")
	}

	momPort, err := strconv.Atoi(os.Getenv("RABBIT_PORT"))
	if err != nil {
		return sum.SumConfig{}, errors.New("RABBIT_PORT environment variable is required and must be a number")
	}

	momHost := os.Getenv("RABBIT_HOST")
	if momHost == "" {
		return sum.SumConfig{}, errors.New("RABBIT_HOST environment variable is required")
	}

	inputQueue := os.Getenv("QUEUE_2020")
	if inputQueue == "" {
		return sum.SumConfig{}, errors.New("QUEUE_2020 environment variable is required")
	}

	sumPrefix := os.Getenv("SUM_PREFIX")
	if sumPrefix == "" {
		return sum.SumConfig{}, errors.New("SUM_PREFIX environment variable is required")
	}

	joinQuantity, err := strconv.Atoi(os.Getenv("JOIN_QUANTITY"))
	if err != nil || joinQuantity <= 0 {
		return sum.SumConfig{}, errors.New("JOIN_QUANTITY environment variable is required and must be a positive number")
	}

	joinPrefix := os.Getenv("JOIN_PREFIX")
	if joinPrefix == "" {
		return sum.SumConfig{}, errors.New("JOIN_PREFIX environment variable is required")
	}

	countWordsQuantity, err := strconv.Atoi(os.Getenv("COUNT_WORDS_QUANTITY"))
	if err != nil || countWordsQuantity <= 0 {
		return sum.SumConfig{}, errors.New("COUNT_WORDS_QUANTITY environment variable is required and must be a positive number")
	}

	return sum.SumConfig{
		Id:                 id,
		MomHost:            momHost,
		MomPort:            momPort,
		InputQueue:         inputQueue,
		SumPrefix:          sumPrefix,
		JoinQuantity:       joinQuantity,
		JoinPrefix:         joinPrefix,
		CountWordsQuantity: countWordsQuantity,
	}, nil
}

func createMiddlewares(config sum.SumConfig) (middleware.Middleware, middleware.Middleware, middleware.Middleware, error) {
	connSettings := middleware.ConnSettings{Hostname: config.MomHost, Port: config.MomPort}

	inputQueue, err := middleware.CreateExchangeMiddleware(config.InputQueue, []string{strconv.Itoa(config.Id)}, connSettings)
	if err != nil {
		return nil, nil, nil, err
	}

	controlKeys := []string{sum.ControlEOFKey, strconv.Itoa(config.Id)}
	controlExchange, err := middleware.CreateExchangeMiddleware(config.SumPrefix+"_control", controlKeys, connSettings)
	if err != nil {
		inputQueue.Close()
		return nil, nil, nil, err
	}

	joinsExchange, err := middleware.CreateExchangeMiddleware(config.JoinPrefix, nil, connSettings)
	if err != nil {
		inputQueue.Close()
		controlExchange.Close()
		return nil, nil, nil, err
	}

	return inputQueue, controlExchange, joinsExchange, nil
}

func run() int {
	config, err := loadConfig()
	if err != nil {
		slog.Error("While loading config", "err", err)
		return 1
	}

	if err := logging.Init("sum_q5", config.Id); err != nil {
		slog.Error("While initializing logs", "err", err)
		return 1
	}

	progressServer, err := progress.StartFromEnv()
	if err != nil {
		slog.Error("While starting progress server", "err", err)
		return 1
	}
	defer progressServer.Close()

	inputQueue, controlExchange, joinsExchange, err := createMiddlewares(config)
	if err != nil {
		slog.Error("While creating middlewares", "err", err)
		return 1
	}

	server := sum.NewSum(config, inputQueue, controlExchange, joinsExchange)

	slog.Info("node started")

	ready.Mark()
	if err := server.Run(); err != nil {
		slog.Error("While running sum", "err", err)
		return 1
	}

	slog.Info("node stopped")
	return 0
}

func main() {
	os.Exit(run())
}
