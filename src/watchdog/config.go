package main

import (
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"tp-wikimedia/watchdog/election"
	"tp-wikimedia/watchdog/executor"
	"tp-wikimedia/watchdog/mesh"
	"tp-wikimedia/watchdog/monitor"
	"tp-wikimedia/watchdog/watchdog"
)

const (
	minPortNumber = 1
	maxPortNumber = 65535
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
	if err != nil || value < 1 {
		return 0, fmt.Errorf("%s must be a positive integer, got %q", key, raw)
	}
	return value, nil
}

func parsePort(key, fallback string) (int, error) {
	raw := getEnvOrDefault(key, fallback)
	value, err := strconv.Atoi(raw)
	if err != nil || value < minPortNumber || value > maxPortNumber {
		return 0, fmt.Errorf("%s must be a port between 1 and 65535, got %q", key, raw)
	}
	return value, nil
}

func parseHostPort(envKey, entry string) (string, error) {
	host, portStr, err := net.SplitHostPort(entry)
	if err != nil || host == "" {
		return "", fmt.Errorf("%s entry %q must be a host:port address", envKey, entry)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port < minPortNumber || port > maxPortNumber {
		return "", fmt.Errorf("%s entry %q has an invalid port, must be between 1 and 65535", envKey, entry)
	}
	return host, nil
}

func parsePeers(raw string) (map[int]string, error) {
	peers := make(map[int]string)
	parts := strings.Split(raw, ",")
	for i, part := range parts {
		entry := strings.TrimSpace(part)
		if entry == "" {
			return nil, fmt.Errorf("WD_PEERS has an empty entry at position %d", i+1)
		}
		if _, err := parseHostPort("WD_PEERS", entry); err != nil {
			return nil, err
		}
		peers[i+1] = entry
	}
	return peers, nil
}

func parseNodes(raw string) ([]monitor.NodeTarget, error) {
	if raw == "" {
		return nil, fmt.Errorf("WD_NODES is required")
	}
	parts := strings.Split(raw, ",")
	targets := make([]monitor.NodeTarget, 0, len(parts))
	positions := make(map[string]int, len(parts))
	for i, part := range parts {
		entry := strings.TrimSpace(part)
		if entry == "" {
			return nil, fmt.Errorf("WD_NODES has an empty entry at position %d", i+1)
		}
		host, err := parseHostPort("WD_NODES", entry)
		if err != nil {
			return nil, err
		}
		if prev, dup := positions[host]; dup {
			return nil, fmt.Errorf("WD_NODES entry %q duplicates node id %q from position %d", entry, host, prev)
		}
		positions[host] = i + 1
		targets = append(targets, monitor.NodeTarget{
			ID:   host,
			Role: nodeRole(host),
			Addr: entry,
		})
	}
	return targets, nil
}

// parseNodeWindows parses WD_NODE_WINDOWS: comma-separated node=duration
// entries that override the stalled window for specific nodes by id. An
// empty value means no overrides.
func parseNodeWindows(raw string) (map[string]time.Duration, error) {
	windows := make(map[string]time.Duration)
	if raw == "" {
		return windows, nil
	}
	parts := strings.Split(raw, ",")
	for i, part := range parts {
		entry := strings.TrimSpace(part)
		node, windowRaw, ok := strings.Cut(entry, "=")
		node = strings.TrimSpace(node)
		if !ok || node == "" {
			return nil, fmt.Errorf("WD_NODE_WINDOWS entry %q at position %d must be node=duration", entry, i+1)
		}
		window, err := time.ParseDuration(strings.TrimSpace(windowRaw))
		if err != nil || window <= 0 {
			return nil, fmt.Errorf("WD_NODE_WINDOWS entry %q at position %d has an invalid duration", entry, i+1)
		}
		if _, dup := windows[node]; dup {
			return nil, fmt.Errorf("WD_NODE_WINDOWS duplicates node %q", node)
		}
		windows[node] = window
	}
	return windows, nil
}

// nodeRole derives the role of a node from its id by removing the final
// _<digits> suffix; ids without one are their own role.
func nodeRole(id string) string {
	idx := strings.LastIndex(id, "_")
	if idx <= 0 || idx == len(id)-1 {
		return id
	}
	for _, r := range id[idx+1:] {
		if r < '0' || r > '9' {
			return id
		}
	}
	return id[:idx]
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

	nodes, err := parseNodes(os.Getenv("WD_NODES"))
	if err != nil {
		return watchdog.Config{}, err
	}

	reconnectInterval, err := parsePositiveDuration("WD_RECONNECT_INTERVAL", "1s")
	if err != nil {
		return watchdog.Config{}, err
	}
	keepAlive, err := parsePositiveDuration("WD_TCP_KEEPALIVE", "5s")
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
	pingInterval, err := parsePositiveDuration("WD_PING_INTERVAL", "2s")
	if err != nil {
		return watchdog.Config{}, err
	}
	pingTimeout, err := parsePositiveDuration("WD_PING_TIMEOUT", "1s")
	if err != nil {
		return watchdog.Config{}, err
	}
	missedPings, err := parsePositiveInt("WD_MISSED_PINGS", "3")
	if err != nil {
		return watchdog.Config{}, err
	}
	noProgressWindow, err := parsePositiveDuration("WD_NO_PROGRESS_WINDOW", "30s")
	if err != nil {
		return watchdog.Config{}, err
	}
	nodeWindows, err := parseNodeWindows(os.Getenv("WD_NODE_WINDOWS"))
	if err != nil {
		return watchdog.Config{}, err
	}
	startGrace, err := parsePositiveDuration("WD_START_GRACE", "20s")
	if err != nil {
		return watchdog.Config{}, err
	}
	restartCooldown, err := parsePositiveDuration("WD_RESTART_COOLDOWN", "60s")
	if err != nil {
		return watchdog.Config{}, err
	}
	failBackoff, err := parsePositiveDuration("WD_FAIL_BACKOFF", "10m")
	if err != nil {
		return watchdog.Config{}, err
	}
	maxRestartAttempts, err := parsePositiveInt("WD_MAX_RESTART_ATTEMPTS", "5")
	if err != nil {
		return watchdog.Config{}, err
	}
	controlPort, err := parsePort("WD_CONTROL_PORT", "9101")
	if err != nil {
		return watchdog.Config{}, err
	}

	return watchdog.Config{
		ID:    id,
		Peers: peers,
		Mesh: mesh.MeshConfig{
			ReconnectInterval: reconnectInterval,
			KeepAlive:         keepAlive,
			// WD_ELECTION_TIMEOUT is also the dial+handshake deadline of
			// the peer mesh (spec §4.2), so the election timeout feeds the
			// mesh handshake timeout instead of the internal fallback.
			HandshakeTimeout: electionTimeout,
		},
		Election: election.ElectionConfig{
			Timeout:        electionTimeout,
			ObserverPeriod: rejoinObserverPeriod,
		},
		Monitor: monitor.MonitorConfig{
			Nodes:            nodes,
			Interval:         pingInterval,
			Timeout:          pingTimeout,
			NoProgressWindow: noProgressWindow,
			NodeWindows:      nodeWindows,
			MissedPings:      missedPings,
		},
		Executor: executor.ExecutorConfig{
			StartGrace:         startGrace,
			RestartCooldown:    restartCooldown,
			FailBackoff:        failBackoff,
			MaxRestartAttempts: maxRestartAttempts,
		},
		ControlPort:  controlPort,
		DockerSocket: getEnvOrDefault("WD_DOCKER_SOCKET", "/var/run/docker.sock"),
	}, nil
}
