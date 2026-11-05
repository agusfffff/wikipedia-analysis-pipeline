package ready

import (
	"os"
	"path/filepath"
	"testing"
)

func TestMarkCreatesTheFile(t *testing.T) {
	Path = filepath.Join(t.TempDir(), "ready")

	Mark()

	if _, err := os.Stat(Path); err != nil {
		t.Errorf("ready file not created: %v", err)
	}
}
