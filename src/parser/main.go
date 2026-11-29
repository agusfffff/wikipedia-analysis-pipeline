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
	"tp-wikimedia/parser/parser"
)

type Config struct {
	Id                int
	MomHost           string
	MomPort           int
	InputQueue        string
	Q1Queue           string
	Q2Queue           string
	Q3Queue           string
	ControlExchange   string
	ParserQuantity    int
	ResultsQ1Quantity int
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

	q1Queue := os.Getenv("Q1_QUEUE")
	if q1Queue == "" {
		return Config{}, errors.New("Q1_QUEUE environment variable is required")
	}

	q2Queue := os.Getenv("Q2_QUEUE")
	if q2Queue == "" {
		return Config{}, errors.New("Q2_QUEUE environment variable is required")
	}

	q3Queue := os.Getenv("Q3_QUEUE")
	if q3Queue == "" {
		return Config{}, errors.New("Q3_QUEUE environment variable is required")
	}

	controlExchange := os.Getenv("CONTROL_EXCHANGE")
	if controlExchange == "" {
		return Config{}, errors.New("CONTROL_EXCHANGE environment variable is required")
	}

	parserQty := 1
	if v := os.Getenv("PARSER_QUANTITY"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			parserQty = n
		}
	}
	resultsQ1Qty := 1
	if v := os.Getenv("RESULTS_Q1_QUANTITY"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			resultsQ1Qty = n
		}
	}

	return Config{
		Id:                id,
		MomHost:           momHost,
		MomPort:           momPort,
		InputQueue:        inputQueue,
		Q1Queue:           q1Queue,
		Q2Queue:           q2Queue,
		Q3Queue:           q3Queue,
		ControlExchange:   controlExchange,
		ParserQuantity:    parserQty,
		ResultsQ1Quantity: resultsQ1Qty,
	}, nil
}

func createMiddlewares(config Config) (middleware.Middleware, [parser.ClassCount]middleware.Middleware, middleware.Middleware, error) {
	connSettings := middleware.ConnSettings{Hostname: config.MomHost, Port: config.MomPort}

	inputQueue, err := middleware.CreateExchangeMiddleware(config.InputQueue, []string{strconv.Itoa(config.Id)}, connSettings)
	if err != nil {
		return nil, [parser.ClassCount]middleware.Middleware{}, nil, err
	}

	var queues [parser.ClassCount]middleware.Middleware
	queueNames := [parser.ClassCount]string{config.Q1Queue, config.Q2Queue, config.Q3Queue}
	for i, name := range queueNames {
		var queue middleware.Middleware
		var err error
		if i == 0 {
			queue, err = middleware.CreateExchangeMiddleware(name, nil, connSettings)
		} else {
			queue, err = middleware.CreateQueueMiddleware(name, connSettings)
		}
		if err != nil {
			inputQueue.Close()
			for _, q := range queues {
				if q != nil {
					q.Close()
				}
			}
			return nil, [parser.ClassCount]middleware.Middleware{}, nil, err
		}
		queues[i] = queue
	}

	controlQueue := fmt.Sprintf("%s_%d", config.ControlExchange, config.Id)
	controlExchange, err := middleware.CreateFanoutExchangeMiddleware(config.ControlExchange, controlQueue, connSettings)
	if err != nil {
		inputQueue.Close()
		for _, q := range queues {
			q.Close()
		}
		return nil, [parser.ClassCount]middleware.Middleware{}, nil, err
	}

	return inputQueue, queues, controlExchange, nil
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

	progressServer, err := progress.StartFromEnv()
	if err != nil {
		slog.Error("While starting progress server", "err", err)
		return 1
	}
	defer progressServer.Close()

	inputQueue, queues, controlExchange, err := createMiddlewares(config)
	if err != nil {
		slog.Error("While creating middlewares", "err", err)
		return 1
	}
	defer inputQueue.Close()
	for _, q := range queues {
		defer q.Close()
	}
	defer controlExchange.Close()

	slog.Info("node started", "input", config.InputQueue, "q1_queue", config.Q1Queue, "q2_queue", config.Q2Queue, "q3_queue", config.Q3Queue, "control", config.ControlExchange)

	ready.Mark()
	if err := parser.NewParserWithQuantities(queues, controlExchange, config.Id, config.ParserQuantity, config.ResultsQ1Quantity).Run(inputQueue); err != nil {
		slog.Error("While running parser", "err", err)
		return 1
	}

	slog.Info("node stopped")
	return 0
}

func main() {
	os.Exit(run())
}
