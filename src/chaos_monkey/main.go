package main

import (
	"fmt"
	"log/slog"
	"os"
	"strings"
	"time"

	"tp-wikimedia/chaos_monkey/docker"
	"tp-wikimedia/chaos_monkey/monkey"
	"tp-wikimedia/common/logging"
	"tp-wikimedia/common/ready"
)

type AppConfig struct {
	DockerSocket    string
	Interval        time.Duration
	InitialDelay    time.Duration
	TargetPrefixes  []string
	ExcludePrefixes []string
}

func getEnvOrDefault(key, fallback string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return fallback
}

func splitCSV(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	var result []string
	for _, p := range parts {
		trimmed := strings.TrimSpace(p)
		if trimmed != "" {
			result = append(result, trimmed)
		}
	}
	return result
}

func loadConfig() (AppConfig, error) {
	socketPath := getEnvOrDefault("DOCKER_SOCKET", "/var/run/docker.sock")

	intervalStr := getEnvOrDefault("CHAOS_INTERVAL", "15s")
	interval, err := time.ParseDuration(intervalStr)
	if err != nil || interval <= 0 {
		return AppConfig{}, fmt.Errorf("CHAOS_INTERVAL must be a positive duration (e.g. 15s), got %q", intervalStr)
	}

	delayStr := getEnvOrDefault("CHAOS_INITIAL_DELAY", "10s")
	initialDelay, err := time.ParseDuration(delayStr)
	if err != nil || initialDelay < 0 {
		return AppConfig{}, fmt.Errorf("CHAOS_INITIAL_DELAY must be a non-negative duration (e.g. 10s), got %q", delayStr)
	}

	targets := splitCSV(os.Getenv("CHAOS_TARGETS"))
	excludes := splitCSV(getEnvOrDefault("CHAOS_EXCLUDE", "rabbitmq,router,client,chaos_monkey"))

	return AppConfig{
		DockerSocket:    socketPath,
		Interval:        interval,
		InitialDelay:    initialDelay,
		TargetPrefixes:  targets,
		ExcludePrefixes: excludes,
	}, nil
}

func run() int {
	if err := logging.Init("chaos_monkey", 1); err != nil {
		slog.Error("While initializing logs", "err", err)
		return 1
	}

	cfg, err := loadConfig()
	if err != nil {
		slog.Error("While loading config", "err", err)
		return 1
	}

	dockerClient := docker.NewClient(cfg.DockerSocket)
	cm := monkey.NewChaosMonkey(dockerClient, monkey.Config{
		Interval:        cfg.Interval,
		InitialDelay:    cfg.InitialDelay,
		TargetPrefixes:  cfg.TargetPrefixes,
		ExcludePrefixes: cfg.ExcludePrefixes,
	})

	slog.Info("node started",
		"socket", cfg.DockerSocket,
		"interval", cfg.Interval,
		"initial_delay", cfg.InitialDelay,
		"targets", cfg.TargetPrefixes,
		"exclude", cfg.ExcludePrefixes,
	)

	ready.Mark()
	if err := cm.Run(); err != nil {
		slog.Error("While running chaos_monkey", "err", err)
		return 1
	}

	slog.Info("node stopped")
	return 0
}

func main() {
	os.Exit(run())
}

