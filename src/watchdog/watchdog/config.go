package watchdog

import "time"

type Config struct {
	ID    int
	Peers map[int]string // incluye self; address host:puerto

	HeartbeatInterval time.Duration
	HeartbeatTimeout  time.Duration
	MissedPings       int
	ElectionTimeout   time.Duration

	RejoinObserverPeriod time.Duration
	ControlPort          int
	HeartbeatPort        int
}
