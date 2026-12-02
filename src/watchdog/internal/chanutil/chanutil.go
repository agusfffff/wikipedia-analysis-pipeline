// Package chanutil holds the channel helpers shared by the watchdog
// components.
package chanutil

import "context"

// SendOrDone delivers v on ch and reports whether it arrived. It gives up
// once ctx is done, so producers never block past their component's
// lifetime.
func SendOrDone[T any](ctx context.Context, ch chan<- T, v T) bool {
	if ctx.Err() != nil {
		return false
	}
	select {
	case ch <- v:
		return true
	case <-ctx.Done():
		return false
	}
}
