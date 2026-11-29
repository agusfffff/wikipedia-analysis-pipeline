package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"tp-wikimedia/common/docker"
	"tp-wikimedia/common/logging"
	"tp-wikimedia/watchdog/watchdog"
)

func run() int {
	cfg, err := loadConfig()
	if err != nil {
		slog.Error("While loading config", "err", err)
		return 1
	}

	if err := logging.Init("watchdog", cfg.ID); err != nil {
		slog.Error("While initializing logs", "err", err)
		return 1
	}
	logger := slog.Default()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	generation := uint64(time.Now().UnixNano())
	containers := docker.NewClient(cfg.DockerSocket)
	wd := watchdog.New(cfg, generation, logger, containers)

	if err := wd.Run(ctx); err != nil {
		logger.Error("While running watchdog", "wd_id", cfg.ID, "err", err)
		return 1
	}

	logger.Info("watchdog stopped", "wd_id", cfg.ID)
	return 0
}

func main() {
	os.Exit(run())
}
