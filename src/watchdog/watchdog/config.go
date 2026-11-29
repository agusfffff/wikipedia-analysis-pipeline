package watchdog

import "time"

type Config struct {
	ID    int
	Peers map[int]string // incluye self; address host:puerto

	Mesh     MeshConfig
	Election ElectionConfig
	Monitor  MonitorConfig
	Executor ExecutorConfig

	ControlPort  int
	DockerSocket string
}

type ElectionConfig struct {
	Timeout        time.Duration
	ObserverPeriod time.Duration
}
