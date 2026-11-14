package main

import (
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"tp-wikimedia/chaos_monkey/monkey"
	"tp-wikimedia/common/docker"
	"tp-wikimedia/common/logging"
	"tp-wikimedia/common/ready"
)

type AppConfig struct {
	DockerSocket    string
	Interval        time.Duration
	InitialDelay    time.Duration
	Cooldown        time.Duration
	Signal          string
	ControlPort     string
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
	if err != nil || interval < 0 {
		return AppConfig{}, fmt.Errorf("CHAOS_INTERVAL must be a non-negative duration (e.g. 15s or 0s for manual-only), got %q", intervalStr)
	}

	delayStr := getEnvOrDefault("CHAOS_INITIAL_DELAY", "10s")
	initialDelay, err := time.ParseDuration(delayStr)
	if err != nil || initialDelay < 0 {
		return AppConfig{}, fmt.Errorf("CHAOS_INITIAL_DELAY must be a non-negative duration (e.g. 10s), got %q", delayStr)
	}

	cooldownStr := getEnvOrDefault("CHAOS_COOLDOWN", "30s")
	cooldown, err := time.ParseDuration(cooldownStr)
	if err != nil || cooldown < 0 {
		return AppConfig{}, fmt.Errorf("CHAOS_COOLDOWN must be a non-negative duration (e.g. 30s), got %q", cooldownStr)
	}

	signalName := getEnvOrDefault("CHAOS_SIGNAL", "SIGTERM")
	controlPort := getEnvOrDefault("CHAOS_CONTROL_PORT", "9090")

	targets := splitCSV(os.Getenv("CHAOS_TARGETS"))
	excludes := splitCSV(getEnvOrDefault("CHAOS_EXCLUDE", "rabbitmq,client,chaos_monkey"))

	return AppConfig{
		DockerSocket:    socketPath,
		Interval:        interval,
		InitialDelay:    initialDelay,
		Cooldown:        cooldown,
		Signal:          signalName,
		ControlPort:     controlPort,
		TargetPrefixes:  targets,
		ExcludePrefixes: excludes,
	}, nil
}

// runManualKill sends a runtime kill request to the running chaos_monkey daemon over localhost.
func runManualKill(targets []string) int {
	port := getEnvOrDefault("CHAOS_CONTROL_PORT", "9090")
	client := &http.Client{Timeout: 10 * time.Second}

	exitCode := 0
	for _, target := range targets {
		endpoint := fmt.Sprintf("http://127.0.0.1:%s/kill?target=%s", port, url.QueryEscape(target))
		resp, err := client.Post(endpoint, "text/plain", nil)
		if err != nil {
			fmt.Fprintf(os.Stderr, "error contacting chaos_monkey daemon for target %q: %v\n", target, err)
			exitCode = 1
			continue
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			fmt.Fprintf(os.Stderr, "failed to kill %q (status %d): %s\n", target, resp.StatusCode, strings.TrimSpace(string(body)))
			exitCode = 1
			continue
		}
		fmt.Print(string(body))
	}
	return exitCode
}

func run() int {
	if len(os.Args) >= 3 && os.Args[1] == "kill" {
		return runManualKill(os.Args[2:])
	}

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
		Cooldown:        cfg.Cooldown,
		Signal:          cfg.Signal,
		ControlPort:     cfg.ControlPort,
		TargetPrefixes:  cfg.TargetPrefixes,
		ExcludePrefixes: cfg.ExcludePrefixes,
	})

	slog.Info("node started",
		"socket", cfg.DockerSocket,
		"interval", cfg.Interval,
		"initial_delay", cfg.InitialDelay,
		"cooldown", cfg.Cooldown,
		"signal", cfg.Signal,
		"control_port", cfg.ControlPort,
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
