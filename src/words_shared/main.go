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
	"tp-wikimedia/words_shared/words_shared"
)

func loadConfig() (words_shared.WordsSharedConfig, error) {
	partitionID := 0
	if partStr := os.Getenv("PARTITION_ID"); partStr != "" {
		var err error
		partitionID, err = strconv.Atoi(partStr)
		if err != nil || partitionID < 0 {
			return words_shared.WordsSharedConfig{}, errors.New("PARTITION_ID must be a non-negative number")
		}
	} else if replStr := os.Getenv("REPLICA_ID"); replStr != "" {
		id, err := strconv.Atoi(replStr)
		if err != nil || id < 0 {
			return words_shared.WordsSharedConfig{}, errors.New("REPLICA_ID must be a non-negative number")
		}
		partitionID = id
	}

	momPort := 5672
	if portStr := os.Getenv("RABBIT_PORT"); portStr != "" {
		var err error
		momPort, err = strconv.Atoi(portStr)
		if err != nil {
			return words_shared.WordsSharedConfig{}, errors.New("RABBIT_PORT must be a number")
		}
	}

	momHost := os.Getenv("RABBIT_HOST")
	if momHost == "" {
		return words_shared.WordsSharedConfig{}, errors.New("RABBIT_HOST environment variable is required")
	}

	partitionsR := 2
	if rStr := os.Getenv("PARTITIONS_R"); rStr != "" {
		var err error
		partitionsR, err = strconv.Atoi(rStr)
		if err != nil || partitionsR <= 0 {
			return words_shared.WordsSharedConfig{}, errors.New("PARTITIONS_R must be a positive number")
		}
	}

	parserQuantity, err := strconv.Atoi(os.Getenv("PARSER_QUANTITY"))
	if err != nil || parserQuantity <= 0 {
		return words_shared.WordsSharedConfig{}, errors.New("PARSER_QUANTITY environment variable is required and must be a positive number")
	}

	splitWordsExchange := os.Getenv("SPLIT_WORDS_EXCHANGE")
	if splitWordsExchange == "" {
		splitWordsExchange = "split_words"
	}

	splitWordsPrefix := os.Getenv("SPLIT_WORDS_PREFIX")
	if splitWordsPrefix == "" {
		splitWordsPrefix = "q3"
	}

	queueName := os.Getenv("QUEUE_NAME")
	if queueName == "" {
		queueName = fmt.Sprintf("%s_%d", splitWordsPrefix, partitionID)
	}

	resultsExchange := os.Getenv("RESULTS_EXCHANGE")
	if resultsExchange == "" {
		resultsExchange = "results"
	}

	return words_shared.WordsSharedConfig{
		PartitionID:        partitionID,
		PartitionsR:        partitionsR,
		ParserQuantity:     parserQuantity,
		MomHost:            momHost,
		MomPort:            momPort,
		SplitWordsExchange: splitWordsExchange,
		SplitWordsPrefix:   splitWordsPrefix,
		QueueName:          queueName,
		ResultsExchange:    resultsExchange,
	}, nil
}

func createMiddlewares(config words_shared.WordsSharedConfig) (middleware.Middleware, middleware.Middleware, error) {
	connSettings := middleware.ConnSettings{Hostname: config.MomHost, Port: config.MomPort}

	partitionKey := config.QueueName
	inputExchange, err := middleware.CreateExchangeMiddleware(config.SplitWordsExchange, []string{partitionKey}, connSettings)
	if err != nil {
		return nil, nil, err
	}

	resultsExchange, err := middleware.CreateExchangeMiddleware(config.ResultsExchange, nil, connSettings)
	if err != nil {
		inputExchange.Close()
		return nil, nil, err
	}

	return inputExchange, resultsExchange, nil
}

func run() int {
	config, err := loadConfig()
	if err != nil {
		slog.Error("While loading config", "err", err)
		return 1
	}

	logID := config.PartitionID + 1
	if replStr := os.Getenv("REPLICA_ID"); replStr != "" {
		if id, err := strconv.Atoi(replStr); err == nil && id > 0 {
			logID = id
		}
	}
	if err := logging.Init("words_shared", logID); err != nil {
		slog.Error("While initializing logs", "err", err)
		return 1
	}

	progressServer, err := progress.StartFromEnv()
	if err != nil {
		slog.Error("While starting progress server", "err", err)
		return 1
	}
	defer progressServer.Close()

	inputExchange, resultsExchange, err := createMiddlewares(config)
	if err != nil {
		slog.Error("While creating middlewares", "err", err)
		return 1
	}

	server, err := words_shared.NewWordsShared(config, inputExchange, resultsExchange)
	if err != nil {
		slog.Error("While loading words_shared state", "err", err)
		return 1
	}

	slog.Info("node started", "partition_id", config.PartitionID, "partitions_r", config.PartitionsR, "queue", config.QueueName)

	ready.Mark()
	if err := server.Run(); err != nil {
		slog.Error("While running words_shared", "err", err)
		return 1
	}

	slog.Info("node stopped")
	return 0
}

func main() {
	os.Exit(run())
}
