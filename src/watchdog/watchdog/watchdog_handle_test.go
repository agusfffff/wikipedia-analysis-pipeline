package watchdog

import (
	"context"
	"sync"
)

type watchdogHandle struct {
	wd       *Watchdog
	addr     string
	cancel   context.CancelFunc
	done     <-chan error
	stopOnce sync.Once
}

// stop cancels the watchdog and waits for run to return exactly once, so
// both the test body and the cleanup can call it safely.
func (h *watchdogHandle) stop() error {
	var err error
	h.stopOnce.Do(func() {
		h.cancel()
		err = <-h.done
	})
	return err
}
