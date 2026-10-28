package main

import (
	"errors"
	"log"
	"os"
	"strconv"
	"tp-wikimedia/sum_q5/sum"
)

func loadConfig() (sum.SumConfig, error) {
	id, err := strconv.Atoi(os.Getenv("REPLICA_ID"))
	if err != nil {
		return sum.SumConfig{}, errors.New("REPLICA_ID environment variable is required and must be a number")
	}

	sumAmount, err := strconv.Atoi(os.Getenv("NUM_REPLICAS"))
	if err != nil {
		return sum.SumConfig{}, errors.New("NUM_REPLICAS environment variable is required and must be a number")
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

	joinAmount, err := strconv.Atoi(os.Getenv("JOIN_AMOUNT"))
	if err != nil || joinAmount <= 0 {
		return sum.SumConfig{}, errors.New("JOIN_AMOUNT environment variable is required and must be a positive number")
	}

	joinPrefix := os.Getenv("JOIN_PREFIX")
	if joinPrefix == "" {
		return sum.SumConfig{}, errors.New("JOIN_PREFIX environment variable is required")
	}

	countWordsAmount, err := strconv.Atoi(os.Getenv("COUNT_WORDS_AMOUNT"))
	if err != nil || countWordsAmount <= 0 {
		return sum.SumConfig{}, errors.New("COUNT_WORDS_AMOUNT environment variable is required and must be a positive number")
	}

	return sum.SumConfig{
		Id:               id,
		MomHost:          momHost,
		MomPort:          momPort,
		InputQueue:       inputQueue,
		SumAmount:        sumAmount,
		SumPrefix:        sumPrefix,
		JoinAmount:       joinAmount,
		JoinPrefix:       joinPrefix,
		CountWordsAmount: countWordsAmount,
	}, nil
}

func main() {
	config, err := loadConfig()
	if err != nil {
		log.Fatalf("[SumQ5] Invalid configuration: %v", err)
	}

	s, err := sum.NewSum(config)
	if err != nil {
		log.Fatalf("[SumQ5] Could not start: %v", err)
	}

	log.Println("[SumQ5] Service started.")

	if err := s.Run(); err != nil {
		log.Fatalf("[SumQ5] Stopped with error: %v", err)
	}

	log.Println("[SumQ5] Shutting down cleanly.")
}
