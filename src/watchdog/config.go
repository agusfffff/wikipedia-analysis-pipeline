package main

import (
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"tp-wikimedia/watchdog/watchdog"
)

func getEnvOrDefault(key, fallback string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return fallback
}

func parsePositiveDuration(key, fallback string) (time.Duration, error) {
	raw := getEnvOrDefault(key, fallback)
	value, err := time.ParseDuration(raw)
	if err != nil || value <= 0 {
		return 0, fmt.Errorf("%s must be a positive duration (e.g. 2s), got %q", key, raw)
	}
	return value, nil
}

func parsePositiveInt(key, fallback string) (int, error) {
	raw := getEnvOrDefault(key, fallback)
	value, err := strconv.Atoi(raw)
	if err != nil || value <= 0 {
		return 0, fmt.Errorf("%s must be a positive integer, got %q", key, raw)
	}
	return value, nil
}

func parsePort(key, fallback string) (int, error) {
	raw := getEnvOrDefault(key, fallback)
	value, err := strconv.Atoi(raw)
	if err != nil || value < 1 || value > 65535 {
		return 0, fmt.Errorf("%s must be a port between 1 and 65535, got %q", key, raw)
	}
	return value, nil
}

func parsePeers(raw string) (map[int]string, error) {
	peers := make(map[int]string)
	parts := strings.Split(raw, ",")
	for i, part := range parts {
		entry := strings.TrimSpace(part)
		if entry == "" {
			return nil, fmt.Errorf("WD_PEERS has an empty entry at position %d", i+1)
		}
		host, portStr, err := net.SplitHostPort(entry)
		if err != nil || host == "" {
			return nil, fmt.Errorf("WD_PEERS entry %q must be a host:port address", entry)
		}
		port, err := strconv.Atoi(portStr)
		if err != nil || port < 1 || port > 65535 {
			return nil, fmt.Errorf("WD_PEERS entry %q has an invalid port", entry)
		}
		peers[i+1] = entry
	}
	return peers, nil
}

func loadConfig() (watchdog.Config, error) {
	idRaw := os.Getenv("WD_ID")
	if idRaw == "" {
		return watchdog.Config{}, fmt.Errorf("WD_ID is required")
	}
	id, err := strconv.Atoi(idRaw)
	if err != nil {
		return watchdog.Config{}, fmt.Errorf("WD_ID must be an integer, got %q", idRaw)
	}

	peersRaw := os.Getenv("WD_PEERS")
	if peersRaw == "" {
		return watchdog.Config{}, fmt.Errorf("WD_PEERS is required")
	}
	peers, err := parsePeers(peersRaw)
	if err != nil {
		return watchdog.Config{}, err
	}
	if id < 1 || id > len(peers) {
		return watchdog.Config{}, fmt.Errorf("WD_ID %d is out of range for %d peers", id, len(peers))
	}

	heartbeatInterval, err := parsePositiveDuration("WD_HEARTBEAT_INTERVAL", "2s")
	if err != nil {
		return watchdog.Config{}, err
	}
	heartbeatTimeout, err := parsePositiveDuration("WD_HEARTBEAT_TIMEOUT", "1s")
	if err != nil {
		return watchdog.Config{}, err
	}
	missedPings, err := parsePositiveInt("WD_MISSED_PINGS", "3")
	if err != nil {
		return watchdog.Config{}, err
	}
	electionTimeout, err := parsePositiveDuration("WD_ELECTION_TIMEOUT", "5s")
	if err != nil {
		return watchdog.Config{}, err
	}
	rejoinObserverPeriod, err := parsePositiveDuration("WD_REJOIN_OBSERVER_PERIOD", "10s")
	if err != nil {
		return watchdog.Config{}, err
	}
	controlPort, err := parsePort("WD_CONTROL_PORT", "9101")
	if err != nil {
		return watchdog.Config{}, err
	}
	heartbeatPort, err := parsePort("WD_HEARTBEAT_PORT", "9101")
	if err != nil {
		return watchdog.Config{}, err
	}

	return watchdog.Config{
		ID:                   id,
		Peers:                peers,
		HeartbeatInterval:    heartbeatInterval,
		HeartbeatTimeout:     heartbeatTimeout,
		MissedPings:          missedPings,
		ElectionTimeout:      electionTimeout,
		RejoinObserverPeriod: rejoinObserverPeriod,
		ControlPort:          controlPort,
		HeartbeatPort:        heartbeatPort,
	}, nil
}
