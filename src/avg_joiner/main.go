package main

import (
	"errors"
	"log"
	"log/slog"
	"os"
	"strconv"
	"tp-wikimedia/avg_joiner/join"
)

func loadConfig() (join.JoinConfig, error) {
	id, err := strconv.Atoi(os.Getenv("REPLICA_ID"))
	if err != nil || id <= 0 {
		return join.JoinConfig{}, errors.New("REPLICA_ID environment variable is required and must be a positive number")
	}

	sumAmount, err := strconv.Atoi(os.Getenv("SUM_AMOUNT"))
	if err != nil || sumAmount <= 0 {
		return join.JoinConfig{}, errors.New("SUM_AMOUNT environment variable is required and must be a positive number")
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
		SumAmount:        sumAmount,
	}, nil
}

func run() int {
	config, err := loadConfig()
	if err != nil {
		slog.Error("While loading config", "err", err)
		return 1
	}

	server, err := join.NewJoin(config)
	if err != nil {
		slog.Error("While initializing join", "err", err)
		return 1
	}

	log.Println("[AvgJoiner] Service started.")

	if err := server.Run(); err != nil {
		slog.Error("While running join", "err", err)
		return 1
	}

	log.Println("[AvgJoiner] Shutting down cleanly.")
	return 0
}

func main() {
	os.Exit(run())
}
