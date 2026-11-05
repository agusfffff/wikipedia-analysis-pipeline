package ready

import (
	"log/slog"
	"os"
)

var Path = "/tmp/ready"

func Mark() {
	if err := os.WriteFile(Path, nil, 0o644); err != nil {
		slog.Error("while marking node as ready", "err", err)
	}
}
