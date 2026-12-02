package watchdog

import (
	"tp-wikimedia/watchdog/election"
	"tp-wikimedia/watchdog/executor"
	"tp-wikimedia/watchdog/mesh"
	"tp-wikimedia/watchdog/monitor"
)

// Config aggregates the per-component configurations of one watchdog node.
type Config struct {
	ID    int
	Peers map[int]string // includes self; address host:port

	Mesh     mesh.MeshConfig
	Election election.ElectionConfig
	Monitor  monitor.MonitorConfig
	Executor executor.ExecutorConfig

	ControlPort  int
	DockerSocket string
}
