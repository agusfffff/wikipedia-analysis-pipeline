package election

import (
	"fmt"
	"time"
)

const eventAttr = "event"

// ElectionConfig bounds the bully election timers.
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
