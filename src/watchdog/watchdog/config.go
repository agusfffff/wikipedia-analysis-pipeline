package watchdog

import "time"

type Config struct {
	ID    int
	Peers map[int]string // incluye self; address host:puerto

	Mesh     MeshConfig
	Election ElectionConfig

	ControlPort int
}

type ElectionConfig struct {
	Timeout        time.Duration
	ObserverPeriod time.Duration
}
