package watchdog

import (
	"context"
	"log/slog"
	"net"
	"testing"
	"time"

	"tp-wikimedia/watchdog/election"
	"tp-wikimedia/watchdog/executor"
	"tp-wikimedia/watchdog/internal/testutil"
	"tp-wikimedia/watchdog/mesh"
	"tp-wikimedia/watchdog/monitor"
	"tp-wikimedia/watchdog/testutils"
)

func wdTestConfig(id int, peers map[int]string, controlPort int) Config {
	return Config{
		ID:    id,
		Peers: peers,
		Mesh: mesh.MeshConfig{
			ReconnectInterval: 20 * time.Millisecond,
			KeepAlive:         50 * time.Millisecond,
			HandshakeTimeout:  500 * time.Millisecond,
		},
		Election: election.ElectionConfig{
			Timeout:        800 * time.Millisecond,
			ObserverPeriod: 150 * time.Millisecond,
		},
		Monitor: monitor.MonitorConfig{
			Interval:         15 * time.Millisecond,
			Timeout:          10 * time.Millisecond,
			NoProgressWindow: time.Hour,
			MissedPings:      2,
		},
		Executor: executor.ExecutorConfig{
			StartGrace:         time.Hour,
			RestartCooldown:    10 * time.Millisecond,
			FailBackoff:        time.Hour,
			MaxRestartAttempts: 5,
		},
		ControlPort: controlPort,
	}
}

// startCluster reserves one control socket per id, builds the shared peer
// map and launches one watchdog per id through the internal run helper.
func startCluster(t *testing.T, ids []int, generation uint64, logger *slog.Logger) map[int]*watchdogHandle {
	return startClusterWithNodes(t, ids, generation, logger, nil, nil)
}

// startClusterWithNodes additionally wires every watchdog with the same
// monitored node list and a per-id container controller (nil entries get
// none).
func startClusterWithNodes(t *testing.T, ids []int, generation uint64, logger *slog.Logger,
	nodes []monitor.NodeTarget, controllers map[int]executor.ContainerController) map[int]*watchdogHandle {
	t.Helper()
	sockets := make(map[int]net.Listener, len(ids))
	addrs := make(map[int]string, len(ids))
	for _, id := range ids {
		tcp, addr := testutils.OpenSocket(t, 0)
		sockets[id] = tcp
		addrs[id] = addr
	}

	handles := make(map[int]*watchdogHandle, len(ids))
	for _, id := range ids {
		peers := make(map[int]string, len(addrs))
		for peerID, addr := range addrs {
			peers[peerID] = addr
		}
		cfg := wdTestConfig(id, peers, sockets[id].Addr().(*net.TCPAddr).Port)
		cfg.Monitor.Nodes = nodes
		containers := controllers[id]
		if containers == nil {
			containers = &testutil.FakeContainerController{}
		}
		wd := New(cfg, generation, logger, containers)
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func(tcp net.Listener) {
			done <- wd.run(ctx, tcp)
		}(sockets[id])
		handles[id] = &watchdogHandle{wd: wd, addr: addrs[id], cancel: cancel, done: done}
		t.Cleanup(func() {
			_ = handles[id].stop()
		})
	}
	return handles
}

func waitForLeader(t *testing.T, wd *Watchdog, want int) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if wd.Leader() == want {
			return
		}
		timer := time.NewTimer(10 * time.Millisecond)
		<-timer.C
	}
	t.Fatalf("leader did not converge to %d, current leader is %d", want, wd.Leader())
}
