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
	"tp-wikimedia/filter_q5/filter"
)

func loadConfig() (filter.FilterConfig, error) {
	id, err := strconv.Atoi(os.Getenv("REPLICA_ID"))
	if err != nil {
		return filter.FilterConfig{}, errors.New("REPLICA_ID environment variable is required and must be a positive number")
	}

	momPort, err := strconv.Atoi(os.Getenv("RABBIT_PORT"))
	if err != nil {
		return filter.FilterConfig{}, errors.New("RABBIT_PORT environment variable is required and must be a number")
	}

	momHost := os.Getenv("RABBIT_HOST")
	if momHost == "" {
		return filter.FilterConfig{}, errors.New("RABBIT_HOST environment variable is required")
	}

	queue2021 := os.Getenv("QUEUE_2021")
	if queue2021 == "" {
		return filter.FilterConfig{}, errors.New("QUEUE_2021 environment variable is required")
	}

	promedioExchange := os.Getenv("PROMEDIO_EXCHANGE")
	if promedioExchange == "" {
		return filter.FilterConfig{}, errors.New("PROMEDIO_EXCHANGE environment variable is required")
	}

	resultsExchange := os.Getenv("RESULTS_EXCHANGE")
	if resultsExchange == "" {
		return filter.FilterConfig{}, errors.New("RESULTS_EXCHANGE environment variable is required")
	}

	// replicas of filter_q5: this one gets the k with shard.Replica(k, FILTER_QUANTITY) == REPLICA_ID
	filterQuantity, err := strconv.Atoi(os.Getenv("FILTER_QUANTITY"))
	if err != nil || filterQuantity <= 0 {
		return filter.FilterConfig{}, errors.New("FILTER_QUANTITY environment variable is required and must be a positive number")
	}

	// every parser replica sends this replica its ParsedEOF
	parserQuantity, err := strconv.Atoi(os.Getenv("PARSER_QUANTITY"))
	if err != nil || parserQuantity <= 0 {
		return filter.FilterConfig{}, errors.New("PARSER_QUANTITY environment variable is required and must be a positive number")
	}

	return filter.FilterConfig{
		Id:               id,
		MomHost:          momHost,
		MomPort:          momPort,
		Queue2021:        queue2021,
		PromedioExchange: promedioExchange,
		ResultsExchange:  resultsExchange,
		FilterQuantity:   filterQuantity,
		ParserQuantity:   parserQuantity,
	}, nil
}

func createMiddlewares(config filter.FilterConfig) (middleware.Middleware, middleware.Middleware, middleware.Middleware, error) {
	connSettings := middleware.ConnSettings{Hostname: config.MomHost, Port: config.MomPort}

	inputQueue, err := middleware.CreateExchangeMiddleware(config.Queue2021, []string{strconv.Itoa(config.Id)}, connSettings)
	if err != nil {
		return nil, nil, nil, err
	}

	promedioExchange, err := middleware.CreateFanoutExchangeMiddleware(config.PromedioExchange, config.PromedioExchange+"_"+strconv.Itoa(config.Id), connSettings)
	if err != nil {
		inputQueue.Close()
		return nil, nil, nil, err
	}

	output, err := middleware.CreateExchangeMiddleware(config.ResultsExchange, nil, connSettings)
	if err != nil {
		inputQueue.Close()
		promedioExchange.Close()
		return nil, nil, nil, err
	}

	return inputQueue, promedioExchange, output, nil
}

func run() int {
	config, err := loadConfig()
	if err != nil {
		slog.Error("While loading config", "err", err)
		return 1
	}

	if err := logging.Init("filter_q5", config.Id); err != nil {
		slog.Error("While initializing logs", "err", err)
		return 1
	}

	progressServer, err := progress.StartFromEnv()
	if err != nil {
		slog.Error("While starting progress server", "err", err)
		return 1
	}
	defer progressServer.Close()

	inputQueue, promedioExchange, output, err := createMiddlewares(config)
	if err != nil {
		slog.Error("While creating middlewares", "err", err)
		return 1
	}

	server, err := filter.NewFilter(config, inputQueue, promedioExchange, output)
	if err != nil {
		slog.Error("While loading filter state", "err", err)
		inputQueue.Close()
		promedioExchange.Close()
		output.Close()
		return 1
	}

	slog.Info("node started")

	ready.Mark()
	if err := server.Run(); err != nil {
		slog.Error("While running filter", "err", err)
		return 1
	}

	slog.Info("node stopped")
	return 0
}

func main() {
	os.Exit(run())
}
