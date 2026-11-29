package watchdog

import (
	"fmt"
	"time"
)

type Config struct {
	ID    int
	Peers map[int]string // includes self; address host:port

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

func (c ElectionConfig) validate() error {
	if c.Timeout <= 0 {
		return fmt.Errorf("election: timeout must be positive")
	}
	if c.ObserverPeriod < 0 {
		return fmt.Errorf("election: observer period must not be negative")
	}
	return nil
}
