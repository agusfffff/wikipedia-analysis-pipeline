package executor

import (
	"context"
	"sync"
	"sync/atomic"
)

// cancelBlockingController blocks KillContainer until the context is done and
// then returns ctx.Err(), mimicking a Docker client aborting an in-flight kill
// when the executor's term ends. StartContainer calls are counted.
type cancelBlockingController struct {
	killSeen chan struct{}
	killOnce sync.Once
	starts   int32
}

func newCancelBlockingController() *cancelBlockingController {
	return &cancelBlockingController{killSeen: make(chan struct{})}
}

func (c *cancelBlockingController) KillContainer(ctx context.Context, _, _ string) error {
	c.killOnce.Do(func() { close(c.killSeen) })
	<-ctx.Done()
	return ctx.Err()
}

func (c *cancelBlockingController) StartContainer(_ context.Context, _ string) error {
	atomic.AddInt32(&c.starts, 1)
	return nil
}
