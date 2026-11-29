package main

import (
	"strings"
	"testing"
	"time"

	"tp-wikimedia/watchdog/monitor"
	"tp-wikimedia/watchdog/watchdog"
)

func setValidBaseEnv(t *testing.T) {
	t.Helper()
	t.Setenv("WD_ID", "2")
	t.Setenv("WD_PEERS", "w1:9001, w2:9101, w3:9102")
	t.Setenv("WD_NODES", "parser_1:9201, filter_q5_2:9202, avg_joiner_3:9203")
}

func TestLoadConfigParsesNodeWindows(t *testing.T) {
	setValidBaseEnv(t)
	t.Setenv("WD_NODE_WINDOWS", "filter_q5_2=45s, parser_1=90s")

	cfg, err := loadConfig()
	if err != nil {
		t.Fatalf("loadConfig returned error: %v", err)
	}
	want := map[string]time.Duration{"filter_q5_2": 45 * time.Second, "parser_1": 90 * time.Second}
	if len(cfg.Monitor.NodeWindows) != len(want) {
		t.Fatalf("NodeWindows = %v, want %v", cfg.Monitor.NodeWindows, want)
	}
	for id, window := range want {
		if cfg.Monitor.NodeWindows[id] != window {
			t.Errorf("NodeWindows[%q] = %v, want %v", id, cfg.Monitor.NodeWindows[id], window)
		}
	}
}

func TestLoadConfigNodeWindowsDefaultEmpty(t *testing.T) {
	setValidBaseEnv(t)

	cfg, err := loadConfig()
	if err != nil {
		t.Fatalf("loadConfig returned error: %v", err)
	}
	if len(cfg.Monitor.NodeWindows) != 0 {
		t.Fatalf("NodeWindows = %v, want empty", cfg.Monitor.NodeWindows)
	}
}

func TestLoadConfigRejectsInvalidNodeWindows(t *testing.T) {
	for _, value := range []string{"parser_1", "parser_1=abc", "parser_1=-5s", "=90s", "parser_1=0s"} {
		t.Run(value, func(t *testing.T) {
			setValidBaseEnv(t)
			t.Setenv("WD_NODE_WINDOWS", value)
			if _, err := loadConfig(); err == nil {
				t.Fatalf("expected error for WD_NODE_WINDOWS=%q", value)
			}
		})
	}
}

func TestLoadConfigDefaults(t *testing.T) {
	setValidBaseEnv(t)

	cfg, err := loadConfig()
	if err != nil {
		t.Fatalf("loadConfig returned error: %v", err)
	}

	if cfg.ID != 2 {
		t.Errorf("ID = %d, want 2", cfg.ID)
	}
	wantPeers := map[int]string{1: "w1:9001", 2: "w2:9101", 3: "w3:9102"}
	if len(cfg.Peers) != len(wantPeers) {
		t.Fatalf("Peers = %v, want %v", cfg.Peers, wantPeers)
	}
	for id, addr := range wantPeers {
		if cfg.Peers[id] != addr {
			t.Errorf("Peers[%d] = %q, want %q", id, cfg.Peers[id], addr)
		}
	}

	if cfg.Election.Timeout != 5*time.Second {
		t.Errorf("Election.Timeout = %v, want 5s", cfg.Election.Timeout)
	}
	if cfg.Election.ObserverPeriod != 10*time.Second {
		t.Errorf("Election.ObserverPeriod = %v, want 10s", cfg.Election.ObserverPeriod)
	}
	if cfg.ControlPort != 9101 {
		t.Errorf("ControlPort = %d, want 9101", cfg.ControlPort)
	}
}

func TestLoadConfigAcceptsFullPortRange(t *testing.T) {
	for _, port := range []string{"1", "1999", "2000", "65535"} {
		t.Run("peer port "+port, func(t *testing.T) {
			t.Setenv("WD_ID", "1")
			t.Setenv("WD_PEERS", "w1:"+port+", w2:9101")
			t.Setenv("WD_NODES", "n_1:9201")

			if _, err := loadConfig(); err != nil {
				t.Fatalf("loadConfig rejected peer port %s: %v", port, err)
			}
		})
	}

	t.Run("control port 1999", func(t *testing.T) {
		setValidBaseEnv(t)
		t.Setenv("WD_CONTROL_PORT", "1999")

		if _, err := loadConfig(); err != nil {
			t.Fatalf("loadConfig rejected control port 1999: %v", err)
		}
	})
}

func TestLoadConfigRejectsOutOfRangePorts(t *testing.T) {
	cases := []struct {
		name  string
		peers string
	}{
		{"zero peer port", "w1:0, w2:9101"},
		{"peer port above max", "w1:65536, w2:9101"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("WD_ID", "1")
			t.Setenv("WD_PEERS", tc.peers)

			_, err := loadConfig()
			if err == nil || !strings.Contains(err.Error(), "invalid port") {
				t.Fatalf("loadConfig error = %v, want invalid port error", err)
			}
		})
	}

	for _, port := range []string{"0", "65536"} {
		t.Run("control port "+port, func(t *testing.T) {
			setValidBaseEnv(t)
			t.Setenv("WD_CONTROL_PORT", port)

			_, err := loadConfig()
			if err == nil || !strings.Contains(err.Error(), "between 1 and 65535") {
				t.Fatalf("loadConfig error = %v, want port range error", err)
			}
		})
	}
}

func TestLoadConfigRequiresIDAndPeers(t *testing.T) {
	t.Run("missing ID", func(t *testing.T) {
		t.Setenv("WD_PEERS", "w1:9001, w2:9101, w3:9102")
		_, err := loadConfig()
		if err == nil || !strings.Contains(err.Error(), "WD_ID") {
			t.Errorf("loadConfig error = %v, want error mentioning WD_ID", err)
		}
	})

	t.Run("missing peers", func(t *testing.T) {
		t.Setenv("WD_ID", "2")
		_, err := loadConfig()
		if err == nil || !strings.Contains(err.Error(), "WD_PEERS") {
			t.Errorf("loadConfig error = %v, want error mentioning WD_PEERS", err)
		}
	})
}

func TestLoadConfigRejectsInvalidValues(t *testing.T) {
	cases := []struct {
		name  string
		key   string
		value string
	}{
		{"zero election timeout", "WD_ELECTION_TIMEOUT", "0s"},
		{"negative rejoin period", "WD_REJOIN_OBSERVER_PERIOD", "-5s"},
		{"zero control port", "WD_CONTROL_PORT", "0"},
		{"unparsable control port", "WD_CONTROL_PORT", "abc"},
		{"zero ID", "WD_ID", "0"},
		{"ID out of CSV range", "WD_ID", "4"},
		{"unparsable ID", "WD_ID", "abc"},
		{"empty peer entry", "WD_PEERS", "w1:9001,, w3:9102"},
		{"invalid peer port", "WD_PEERS", "w1:9001, w2:notaport, w3:9102"},
		{"peer without port", "WD_PEERS", "w1:9001, w2, w3:9102"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			setValidBaseEnv(t)
			t.Setenv(tc.key, tc.value)

			_, err := loadConfig()
			if err == nil {
				t.Fatalf("loadConfig with %s=%q returned no error", tc.key, tc.value)
			}
			if !strings.Contains(err.Error(), tc.key) {
				t.Errorf("loadConfig error = %v, want error mentioning %s", err, tc.key)
			}
		})
	}
}

func TestLoadConfigParsesPeersByPosition(t *testing.T) {
	t.Setenv("WD_ID", "1")
	t.Setenv("WD_PEERS", "a:1, b:2")
	t.Setenv("WD_NODES", "n_1:9")

	cfg, err := loadConfig()
	if err != nil {
		t.Fatalf("loadConfig returned error: %v", err)
	}

	want := watchdog.Config{
		ID:    1,
		Peers: map[int]string{1: "a:1", 2: "b:2"},
	}
	if cfg.ID != want.ID {
		t.Errorf("ID = %d, want %d", cfg.ID, want.ID)
	}
	for id, addr := range want.Peers {
		if cfg.Peers[id] != addr {
			t.Errorf("Peers[%d] = %q, want %q", id, cfg.Peers[id], addr)
		}
	}
}

func TestLoadConfigComponentDefaults(t *testing.T) {
	setValidBaseEnv(t)

	cfg, err := loadConfig()
	if err != nil {
		t.Fatalf("loadConfig returned error: %v", err)
	}

	if cfg.Mesh.ReconnectInterval != time.Second {
		t.Errorf("Mesh.ReconnectInterval = %v, want 1s", cfg.Mesh.ReconnectInterval)
	}
	if cfg.Mesh.KeepAlive != 5*time.Second {
		t.Errorf("Mesh.KeepAlive = %v, want 5s", cfg.Mesh.KeepAlive)
	}
	// The spec makes WD_ELECTION_TIMEOUT the deadline for mesh dial and
	// handshake, so the default handshake timeout must be the default
	// election timeout, not the mesh-internal fallback.
	if cfg.Mesh.HandshakeTimeout != 5*time.Second {
		t.Errorf("Mesh.HandshakeTimeout = %v, want 5s (WD_ELECTION_TIMEOUT default)", cfg.Mesh.HandshakeTimeout)
	}
	if cfg.Monitor.Interval != 2*time.Second {
		t.Errorf("Monitor.Interval = %v, want 2s", cfg.Monitor.Interval)
	}
	if cfg.Monitor.Timeout != time.Second {
		t.Errorf("Monitor.Timeout = %v, want 1s", cfg.Monitor.Timeout)
	}
	if cfg.Monitor.MissedPings != 3 {
		t.Errorf("Monitor.MissedPings = %d, want 3", cfg.Monitor.MissedPings)
	}
	if cfg.Monitor.NoProgressWindow != 30*time.Second {
		t.Errorf("Monitor.NoProgressWindow = %v, want 30s", cfg.Monitor.NoProgressWindow)
	}
	if cfg.Executor.StartGrace != 20*time.Second {
		t.Errorf("Executor.StartGrace = %v, want 20s", cfg.Executor.StartGrace)
	}
	if cfg.Executor.RestartCooldown != time.Minute {
		t.Errorf("Executor.RestartCooldown = %v, want 1m", cfg.Executor.RestartCooldown)
	}
	if cfg.Executor.FailBackoff != 10*time.Minute {
		t.Errorf("Executor.FailBackoff = %v, want 10m", cfg.Executor.FailBackoff)
	}
	if cfg.Executor.MaxRestartAttempts != 5 {
		t.Errorf("Executor.MaxRestartAttempts = %d, want 5", cfg.Executor.MaxRestartAttempts)
	}
	if cfg.DockerSocket != "/var/run/docker.sock" {
		t.Errorf("DockerSocket = %q, want /var/run/docker.sock", cfg.DockerSocket)
	}
}

func TestLoadConfigParsesNodes(t *testing.T) {
	t.Setenv("WD_ID", "1")
	t.Setenv("WD_PEERS", "w1:9001, w2:9101")
	t.Setenv("WD_NODES", "parser_1:9201, images_downloader_2:9202,client_3:9203, avg_joiner:9204")

	cfg, err := loadConfig()
	if err != nil {
		t.Fatalf("loadConfig returned error: %v", err)
	}

	want := []monitor.NodeTarget{
		{ID: "parser_1", Role: "parser", Addr: "parser_1:9201"},
		{ID: "images_downloader_2", Role: "images_downloader", Addr: "images_downloader_2:9202"},
		{ID: "client_3", Role: "client", Addr: "client_3:9203"},
		{ID: "avg_joiner", Role: "avg_joiner", Addr: "avg_joiner:9204"},
	}
	if len(cfg.Monitor.Nodes) != len(want) {
		t.Fatalf("Monitor.Nodes = %v, want %v", cfg.Monitor.Nodes, want)
	}
	for i, target := range want {
		if cfg.Monitor.Nodes[i] != target {
			t.Errorf("Monitor.Nodes[%d] = %+v, want %+v", i, cfg.Monitor.Nodes[i], target)
		}
	}
}

func TestLoadConfigRequiresNodes(t *testing.T) {
	t.Setenv("WD_ID", "1")
	t.Setenv("WD_PEERS", "w1:9001, w2:9101")

	_, err := loadConfig()
	if err == nil || !strings.Contains(err.Error(), "WD_NODES") {
		t.Errorf("loadConfig error = %v, want error mentioning WD_NODES", err)
	}
}

func TestLoadConfigRejectsInvalidNodes(t *testing.T) {
	cases := []struct {
		name  string
		value string
		want  string
	}{
		{"duplicate node id", "parser_1:9201, parser_1:9202", "duplicates"},
		{"empty entry", "parser_1:9201,, filter_2:9202", "empty"},
		{"zero node port", "parser_1:0", "invalid port"},
		{"node port above max", "parser_1:65536", "invalid port"},
		{"node without port", "parser_1", "host:port"},
		{"unparsable node port", "parser_1:notaport", "invalid port"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("WD_ID", "1")
			t.Setenv("WD_PEERS", "w1:9001, w2:9101")
			t.Setenv("WD_NODES", tc.value)

			_, err := loadConfig()
			if err == nil {
				t.Fatalf("loadConfig with WD_NODES=%q returned no error", tc.value)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("loadConfig error = %v, want error mentioning %q", err, tc.want)
			}
		})
	}
}

func TestLoadConfigAcceptsFullNodePortRange(t *testing.T) {
	for _, port := range []string{"1", "65535"} {
		t.Run("node port "+port, func(t *testing.T) {
			t.Setenv("WD_ID", "1")
			t.Setenv("WD_PEERS", "w1:9001, w2:9101")
			t.Setenv("WD_NODES", "parser_1:"+port)

			if _, err := loadConfig(); err != nil {
				t.Fatalf("loadConfig rejected node port %s: %v", port, err)
			}
		})
	}
}

func TestLoadConfigRejectsInvalidPositiveValues(t *testing.T) {
	cases := []struct {
		name  string
		key   string
		value string
	}{
		{"zero reconnect interval", "WD_RECONNECT_INTERVAL", "0s"},
		{"negative tcp keepalive", "WD_TCP_KEEPALIVE", "-1s"},
		{"zero ping interval", "WD_PING_INTERVAL", "0s"},
		{"negative ping timeout", "WD_PING_TIMEOUT", "-500ms"},
		{"zero missed pings", "WD_MISSED_PINGS", "0"},
		{"negative missed pings", "WD_MISSED_PINGS", "-2"},
		{"unparsable missed pings", "WD_MISSED_PINGS", "abc"},
		{"zero no-progress window", "WD_NO_PROGRESS_WINDOW", "0s"},
		{"zero start grace", "WD_START_GRACE", "0s"},
		{"negative restart cooldown", "WD_RESTART_COOLDOWN", "-1s"},
		{"zero fail backoff", "WD_FAIL_BACKOFF", "0s"},
		{"zero max restart attempts", "WD_MAX_RESTART_ATTEMPTS", "0"},
		{"negative max restart attempts", "WD_MAX_RESTART_ATTEMPTS", "-1"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			setValidBaseEnv(t)
			t.Setenv(tc.key, tc.value)

			_, err := loadConfig()
			if err == nil {
				t.Fatalf("loadConfig with %s=%q returned no error", tc.key, tc.value)
			}
			if !strings.Contains(err.Error(), tc.key) {
				t.Errorf("loadConfig error = %v, want error mentioning %s", err, tc.key)
			}
		})
	}
}

func TestLoadConfigParsesOverrides(t *testing.T) {
	setValidBaseEnv(t)
	t.Setenv("WD_RECONNECT_INTERVAL", "250ms")
	t.Setenv("WD_TCP_KEEPALIVE", "3s")
	t.Setenv("WD_ELECTION_TIMEOUT", "7s")
	t.Setenv("WD_PING_INTERVAL", "500ms")
	t.Setenv("WD_PING_TIMEOUT", "250ms")
	t.Setenv("WD_MISSED_PINGS", "7")
	t.Setenv("WD_NO_PROGRESS_WINDOW", "45s")
	t.Setenv("WD_START_GRACE", "5s")
	t.Setenv("WD_RESTART_COOLDOWN", "30s")
	t.Setenv("WD_FAIL_BACKOFF", "2m")
	t.Setenv("WD_MAX_RESTART_ATTEMPTS", "9")
	t.Setenv("WD_DOCKER_SOCKET", "/tmp/docker.sock")

	cfg, err := loadConfig()
	if err != nil {
		t.Fatalf("loadConfig returned error: %v", err)
	}

	if cfg.Mesh.ReconnectInterval != 250*time.Millisecond ||
		cfg.Mesh.KeepAlive != 3*time.Second ||
		cfg.Mesh.HandshakeTimeout != 7*time.Second ||
		cfg.Monitor.Interval != 500*time.Millisecond ||
		cfg.Monitor.Timeout != 250*time.Millisecond ||
		cfg.Monitor.MissedPings != 7 ||
		cfg.Monitor.NoProgressWindow != 45*time.Second ||
		cfg.Executor.StartGrace != 5*time.Second ||
		cfg.Executor.RestartCooldown != 30*time.Second ||
		cfg.Executor.FailBackoff != 2*time.Minute ||
		cfg.Executor.MaxRestartAttempts != 9 ||
		cfg.DockerSocket != "/tmp/docker.sock" {
		t.Errorf("unexpected config: %+v", cfg)
	}
}

func TestLoadConfigIgnoresInventedEnvNames(t *testing.T) {
	// Names from an earlier draft are not part of the spec: setting them must
	// not change any value.
	setValidBaseEnv(t)
	t.Setenv("WD_MESH_RECONNECT_INTERVAL", "9s")
	t.Setenv("WD_MESH_KEEPALIVE", "9s")
	t.Setenv("WD_NODE_PING_INTERVAL", "9s")
	t.Setenv("WD_NODE_PING_TIMEOUT", "9s")
	t.Setenv("WD_NODE_MISSED_PINGS", "9")
	t.Setenv("WD_NODE_NO_PROGRESS_WINDOW", "9s")
	t.Setenv("WD_EXECUTOR_START_GRACE", "9s")
	t.Setenv("WD_EXECUTOR_RESTART_COOLDOWN", "9s")
	t.Setenv("WD_EXECUTOR_FAIL_BACKOFF", "9s")
	t.Setenv("WD_EXECUTOR_MAX_RESTART_ATTEMPTS", "9")

	cfg, err := loadConfig()
	if err != nil {
		t.Fatalf("loadConfig returned error: %v", err)
	}

	if cfg.Mesh.ReconnectInterval != time.Second ||
		cfg.Mesh.KeepAlive != 5*time.Second ||
		cfg.Monitor.Interval != 2*time.Second ||
		cfg.Monitor.Timeout != time.Second ||
		cfg.Monitor.MissedPings != 3 ||
		cfg.Monitor.NoProgressWindow != 30*time.Second ||
		cfg.Executor.StartGrace != 20*time.Second ||
		cfg.Executor.RestartCooldown != time.Minute ||
		cfg.Executor.FailBackoff != 10*time.Minute ||
		cfg.Executor.MaxRestartAttempts != 5 {
		t.Errorf("invented env names changed the config: %+v", cfg)
	}
}

func TestLoadConfigIgnoresRemovedHeartbeatEnv(t *testing.T) {
	// Heartbeat-era variables are gone; setting them must not affect the
	// config nor fail validation.
	setValidBaseEnv(t)
	t.Setenv("WD_HEARTBEAT_INTERVAL", "garbage")
	t.Setenv("WD_HEARTBEAT_TIMEOUT", "not-a-duration")
	t.Setenv("WD_HEARTBEAT_PORT", "0")
	t.Setenv("WD_ACTION_VERIFY_PINGS", "-1")

	if _, err := loadConfig(); err != nil {
		t.Fatalf("loadConfig failed with removed variables set: %v", err)
	}
}
