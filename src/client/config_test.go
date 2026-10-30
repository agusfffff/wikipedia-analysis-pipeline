package main

import (
	"os"
	"testing"
)

func TestLoadConfig_Defaults(t *testing.T) {
	// Clear any relevant env vars
	os.Unsetenv("ROUTER_HOST")
	os.Unsetenv("ROUTER_PORT")
	os.Unsetenv("GATEWAY_HOST")
	os.Unsetenv("GATEWAY_HOSTS")
	os.Unsetenv("GATEWAY_PORT")
	os.Unsetenv("CLIENT_ID")
	os.Unsetenv("DATA_DIR")
	os.Unsetenv("OUTPUT_DIR")
	os.Unsetenv("BATCH_SIZE")

	cfg := loadConfig()

	if cfg.RouterHost != "" {
		t.Errorf("Expected empty RouterHost default, got %q", cfg.RouterHost)
	}
	if cfg.RouterPort != 8000 {
		t.Errorf("Expected RouterPort 8000, got %d", cfg.RouterPort)
	}
	if cfg.GatewayHost != "gateway" {
		t.Errorf("Expected GatewayHost 'gateway', got %q", cfg.GatewayHost)
	}
	if cfg.GatewayPort != 8000 {
		t.Errorf("Expected GatewayPort 8000, got %d", cfg.GatewayPort)
	}
	if cfg.DataDir != "/data" {
		t.Errorf("Expected DataDir '/data', got %q", cfg.DataDir)
	}
	if cfg.OutputDir != "/output" {
		t.Errorf("Expected OutputDir '/output', got %q", cfg.OutputDir)
	}
	if cfg.BatchSize != 500 {
		t.Errorf("Expected BatchSize 500, got %d", cfg.BatchSize)
	}
}

func TestLoadConfig_CustomEnvironment(t *testing.T) {
	os.Setenv("ROUTER_HOST", "router_svc")
	os.Setenv("ROUTER_PORT", "9000")
	os.Setenv("GATEWAY_HOSTS", "gw_custom")
	os.Setenv("GATEWAY_PORT", "8080")
	os.Setenv("CLIENT_ID", "custom-client-123")
	os.Setenv("DATA_DIR", "/custom/data")
	os.Setenv("OUTPUT_DIR", "/custom/output")
	os.Setenv("BATCH_SIZE", "250")
	defer func() {
		os.Unsetenv("ROUTER_HOST")
		os.Unsetenv("ROUTER_PORT")
		os.Unsetenv("GATEWAY_HOSTS")
		os.Unsetenv("GATEWAY_PORT")
		os.Unsetenv("CLIENT_ID")
		os.Unsetenv("DATA_DIR")
		os.Unsetenv("OUTPUT_DIR")
		os.Unsetenv("BATCH_SIZE")
	}()

	cfg := loadConfig()

	if cfg.RouterHost != "router_svc" || cfg.RouterPort != 9000 {
		t.Errorf("Router config mismatch: %s:%d", cfg.RouterHost, cfg.RouterPort)
	}
	if cfg.GatewayHost != "gw_custom" || cfg.GatewayPort != 8080 {
		t.Errorf("Gateway config mismatch: %s:%d", cfg.GatewayHost, cfg.GatewayPort)
	}
	if cfg.ClientID != "custom-client-123" {
		t.Errorf("ClientID mismatch: %s", cfg.ClientID)
	}
	if cfg.DataDir != "/custom/data" || cfg.OutputDir != "/custom/output" {
		t.Errorf("Dirs mismatch: %s, %s", cfg.DataDir, cfg.OutputDir)
	}
	if cfg.BatchSize != 250 {
		t.Errorf("BatchSize mismatch: %d", cfg.BatchSize)
	}
}

