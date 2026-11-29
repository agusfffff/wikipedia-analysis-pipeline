package main

import (
	"strings"
	"testing"
	"time"

	"tp-wikimedia/watchdog/watchdog"
)

func setValidBaseEnv(t *testing.T) {
	t.Helper()
	t.Setenv("WD_ID", "2")
	t.Setenv("WD_PEERS", "w1:9001, w2:9101, w3:9102")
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
