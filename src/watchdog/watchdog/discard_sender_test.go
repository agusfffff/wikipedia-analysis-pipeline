package watchdog

import (
	"context"

	"tp-wikimedia/watchdog/protocol"
)

// discardSender drops every control message; the stress test only needs the
// election's sends to fail fast, exactly as if every peer were disconnected.
type discardSender struct{}

func (discardSender) Send(context.Context, int, protocol.Control) bool { return false }
