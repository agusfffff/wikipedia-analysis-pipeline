package main

import (
	"os"
	"strconv"
	"time"
)

// Config holds the configuration parameters for the Client service.
type Config struct {
	RouterHost          string
	RouterPort          int
	RouterMaxRetries    int
	RouterRetryDelay    time.Duration
	ReconnectMaxRetries int
	ReconnectRetryDelay time.Duration
	GatewayHost         string
	GatewayPort         int
	ClientID            string
	EstimatedBytes      uint64
	DataDir             string
	OutputDir           string
	BatchSize           int
}

func getEnvOrDefault(key, fallback string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return fallback
}

// loadConfig loads configuration from environment variables with sensible defaults.
func loadConfig() Config {
	routerPort, err := strconv.Atoi(getEnvOrDefault("ROUTER_PORT", "8000"))
	if err != nil {
		routerPort = 8000
	}

	gatewayPort, err := strconv.Atoi(getEnvOrDefault("GATEWAY_PORT", "8000"))
	if err != nil {
		gatewayPort = 8000
	}

	batchSize, err := strconv.Atoi(getEnvOrDefault("BATCH_SIZE", "500"))
	if err != nil || batchSize <= 0 {
		batchSize = 500
	}

	return Config{
		RouterHost:  getEnvOrDefault("ROUTER_HOST", getEnvOrDefault("ROUTER_HOSTS", "")),
		RouterPort:  routerPort,
		GatewayHost: getEnvOrDefault("GATEWAY_HOST", getEnvOrDefault("GATEWAY_HOSTS", "gateway")),
		GatewayPort: gatewayPort,
		ClientID:    getEnvOrDefault("CLIENT_ID", ""),
		DataDir:     getEnvOrDefault("DATA_DIR", "/data"),
		OutputDir:   getEnvOrDefault("OUTPUT_DIR", "/output"),
		BatchSize:   batchSize,
	}
}
