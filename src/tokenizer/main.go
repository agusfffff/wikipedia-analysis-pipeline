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
	"tp-wikimedia/common/shutdown"
	"tp-wikimedia/tokenizer/tokenizer"
)

type config struct {
	replicaID          int
	momHost            string
	momPort            int
	abstractQueue      string
	wordsQ3Queue       string
	wordsQ4Queue       string
	wordsQ5Queue       string
	splitWordsQuantity int
	sumQ4Quantity      int
	countWordsQuantity int
}

func loadQuantity(env string) int {
	if raw := os.Getenv(env); raw != "" {
		if q, err := strconv.Atoi(raw); err == nil && q > 0 {
			return q
		}
	}
	return 1
}

func loadEnvOrDefault(env, fallback string) string {
	if v := os.Getenv(env); v != "" {
		return v
	}
	return fallback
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

	abstractQueue := os.Getenv("ABSTRACT_QUEUE")
	if abstractQueue == "" {
		return config{}, errors.New("ABSTRACT_QUEUE environment variable is required")
	}

	return config{
		replicaID:          id,
		momHost:            momHost,
		momPort:            momPort,
		abstractQueue:      abstractQueue,
		wordsQ3Queue:       loadEnvOrDefault("WORDS_Q3_QUEUE", "words.split_words"),
		wordsQ4Queue:       loadEnvOrDefault("WORDS_Q4_QUEUE", "words.sum_q4"),
		wordsQ5Queue:       loadEnvOrDefault("WORDS_Q5_QUEUE", "words.count_words"),
		splitWordsQuantity: loadQuantity("SPLIT_WORDS_QUANTITY"),
		sumQ4Quantity:      loadQuantity("SUM_Q4_QUANTITY"),
		countWordsQuantity: loadQuantity("COUNT_WORDS_QUANTITY"),
	}, nil
}

func main() {
	cfg, err := loadConfig()
	if err != nil {
		logFatal("invalid configuration", err)
	}

	if err := logging.Init("tokenizer", cfg.replicaID); err != nil {
		logFatal("while initializing logging", err)
	}

	progressServer, err := progress.StartFromEnv()
	if err != nil {
		logFatal("while starting progress server", err)
	}
	defer progressServer.Close()

	connSettings := middleware.ConnSettings{Hostname: cfg.momHost, Port: cfg.momPort}

	input, err := middleware.CreateQueueMiddleware(cfg.abstractQueue, connSettings)
	if err != nil {
		logFatal("while creating input middleware", err)
	}

	outputQ3, err := middleware.CreateExchangeMiddleware(cfg.wordsQ3Queue, nil, connSettings)
	if err != nil {
		logFatal("while creating output Q3 middleware", err)
	}
	outputQ4, err := middleware.CreateExchangeMiddleware(cfg.wordsQ4Queue, nil, connSettings)
	if err != nil {
		logFatal("while creating output Q4 middleware", err)
	}
	outputQ5, err := middleware.CreateExchangeMiddleware(cfg.wordsQ5Queue, nil, connSettings)
	if err != nil {
		logFatal("while creating output Q5 middleware", err)
	}

	shutdown.StopConsumingOnSignal(input)

	slog.Info("tokenizer started", "queue", cfg.abstractQueue, "q3", cfg.wordsQ3Queue, "q4", cfg.wordsQ4Queue, "q5", cfg.wordsQ5Queue)
	ready.Mark()
	targets := []tokenizer.OutputTarget{
		{Middleware: outputQ3, Quantity: cfg.splitWordsQuantity},
		{Middleware: outputQ4, Quantity: cfg.sumQ4Quantity},
		{Middleware: outputQ5, Quantity: cfg.countWordsQuantity},
	}
	if err := tokenizer.NewWithTargets(cfg.replicaID, input, targets).Run(); err != nil {
		slog.Error("tokenizer stopped with error", "err", err)
	}
}

func logFatal(msg string, err error) {
	slog.Error(msg, "err", err)
	os.Exit(1)
}
