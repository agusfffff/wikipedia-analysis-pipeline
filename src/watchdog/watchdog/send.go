package watchdog

import "context"

// sendOrDone delivers v on ch and reports whether it arrived. It gives up
// once ctx is done, so producers never block past their component's
// lifetime.
func sendOrDone[T any](ctx context.Context, ch chan<- T, v T) bool {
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
