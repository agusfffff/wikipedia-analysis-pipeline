package logging

import (
	"fmt"
	"log/slog"
	"os"
)

// Init sets the default slog logger of the node: every line carries node and replica, so the
// logs of all containers can be mixed and still told apart. The level comes from LOG_LEVEL
// (debug, info, warn or error) and is info when it is not set
func Init(node string, replica int) error {
	level := slog.LevelInfo
	if value := os.Getenv("LOG_LEVEL"); value != "" {
		if err := level.UnmarshalText([]byte(value)); err != nil {
			return fmt.Errorf("LOG_LEVEL must be debug, info, warn or error, got %q", value)
		}
	}

	handler := slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: level})
	slog.SetDefault(slog.New(handler).With("node", node, "replica", replica))
	return nil
}
