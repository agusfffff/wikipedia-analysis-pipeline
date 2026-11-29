package main

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strconv"

	"tp-wikimedia/common/logging"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/ready"
	"tp-wikimedia/common/state"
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
	Q2ResultsQueue    string
	WordsSharedExch   string
	Q3Prefix          string
	ParserQuantity    int
	ResultsQ1Quantity int
	ResultsQ2Quantity int
	Q3Partitions      int
	Top20Exch         string
	Top20Partitions   int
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

	q2ResultsQueue := os.Getenv("Q2_RESULTS_QUEUE")
	if q2ResultsQueue == "" {
		return Config{}, errors.New("Q2_RESULTS_QUEUE environment variable is required")
	}

	wordsSharedExch := os.Getenv("SPLIT_WORDS_EXCHANGE")
	if wordsSharedExch == "" {
		return Config{}, errors.New("SPLIT_WORDS_EXCHANGE environment variable is required")
	}

	// routing key prefix of the Q3 partitions, the same split_words uses
	q3Prefix := os.Getenv("SPLIT_WORDS_PREFIX")
	if q3Prefix == "" {
		q3Prefix = "q3"
	}

	q3Partitions, err := strconv.Atoi(os.Getenv("PARTITIONS_R"))
	if err != nil || q3Partitions <= 0 {
		return Config{}, errors.New("PARTITIONS_R environment variable is required and must be a positive number")
	}

	// top20 exchange, also the routing key prefix of its partitions (as in sum_q4)
	top20Exch := os.Getenv("TOP20_PREFIX")
	if top20Exch == "" {
		return Config{}, errors.New("TOP20_PREFIX environment variable is required")
	}

	// how many top20_reducer partitions (Q4), the same TOP20_AMOUNT sum_q4 gets
	top20Partitions, err := strconv.Atoi(os.Getenv("TOP20_AMOUNT"))
	if err != nil || top20Partitions <= 0 {
		return Config{}, errors.New("TOP20_AMOUNT environment variable is required and must be a positive number")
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

	resultsQ2Qty := 1
	if v := os.Getenv("RESULTS_Q2_QUANTITY"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			resultsQ2Qty = n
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
		Q2ResultsQueue:    q2ResultsQueue,
		WordsSharedExch:   wordsSharedExch,
		Q3Prefix:          q3Prefix,
		ParserQuantity:    parserQty,
		ResultsQ1Quantity: resultsQ1Qty,
		ResultsQ2Quantity: resultsQ2Qty,
		Q3Partitions:      q3Partitions,
		Top20Exch:         top20Exch,
		Top20Partitions:   top20Partitions,
	}, nil
}

func createMiddlewares(config Config) (middleware.Middleware, [parser.ClassCount]middleware.Middleware, error) {
	connSettings := middleware.ConnSettings{Hostname: config.MomHost, Port: config.MomPort}

	inputQueue, err := middleware.CreateExchangeMiddleware(config.InputQueue, []string{strconv.Itoa(config.Id)}, connSettings)
	if err != nil {
		return nil, [parser.ClassCount]middleware.Middleware{}, err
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
			return nil, [parser.ClassCount]middleware.Middleware{}, err
		}
		queues[i] = queue
	}

	return inputQueue, queues, nil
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

	inputQueue, queues, err := createMiddlewares(config)
	if err != nil {
		slog.Error("While creating middlewares", "err", err)
		return 1
	}
	defer inputQueue.Close()
	for _, q := range queues {
		defer q.Close()
	}

	// results_q2's input exchange, routed by replica: the parser sends there
	// the ParsedEOF of each results_q2 replica
	q2Results, err := middleware.CreateExchangeMiddleware(config.Q2ResultsQueue, nil, middleware.ConnSettings{Hostname: config.MomHost, Port: config.MomPort})
	if err != nil {
		slog.Error("While creating results_q2 middleware", "err", err)
		return 1
	}
	defer q2Results.Close()

	// words_shared's input exchange, routed by partition (q3_j)
	wordsShared, err := middleware.CreateExchangeMiddleware(config.WordsSharedExch, nil, middleware.ConnSettings{Hostname: config.MomHost, Port: config.MomPort})
	if err != nil {
		slog.Error("While creating words_shared middleware", "err", err)
		return 1
	}
	defer wordsShared.Close()

	// top20_reducer's input exchange, routed by partition (top20_j)
	top20, err := middleware.CreateExchangeMiddleware(config.Top20Exch, nil, middleware.ConnSettings{Hostname: config.MomHost, Port: config.MomPort})
	if err != nil {
		slog.Error("While creating top20 middleware", "err", err)
		return 1
	}
	defer top20.Close()

	finals := parser.Finals{
		ResultsQ2: q2Results,
		// split_words numbers its partitions from 0, sum_q4 from 1
		WordsSharedQ3: parser.Partitions{EOFExchange: wordsShared, Keys: partitionKeys(config.Q3Prefix, 0, config.Q3Partitions)},
		Top20Q4:       parser.Partitions{EOFExchange: top20, Keys: partitionKeys(config.Top20Exch, 1, config.Top20Partitions)},
	}
	p, err := parser.New(queues, finals, state.ResolveDir("parser", config.Id), config.Id, config.ParserQuantity, config.ResultsQ1Quantity, config.ResultsQ2Quantity)
	if err != nil {
		slog.Error("While loading parser state", "err", err)
		return 1
	}

	slog.Info("node started", "input", config.InputQueue, "q1_queue", config.Q1Queue, "q2_queue", config.Q2Queue, "q3_queue", config.Q3Queue)

	ready.Mark()
	if err := p.Run(inputQueue); err != nil {
		slog.Error("While running parser", "err", err)
		return 1
	}

	slog.Info("node stopped")
	return 0
}

func main() {
	os.Exit(run())
}

// <prefix>_<j> for count partitions numbered from first
func partitionKeys(prefix string, first, count int) []string {
	keys := make([]string, count)
	for i := range keys {
		keys[i] = fmt.Sprintf("%s_%d", prefix, first+i)
	}
	return keys
}
