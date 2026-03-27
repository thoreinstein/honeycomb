package config

import (
	"os"
	"path/filepath"
)

// findRepoConfig walks from startDir upward, looking for
// .honeycomb/config.toml. Returns the path of the first match,
// or empty string if none found.
func findRepoConfig(startDir string) string {
	dir := startDir
	for {
		candidate := filepath.Join(dir, ".honeycomb", "config.toml")
		if _, err := os.Stat(candidate); err == nil {
			return candidate
		}

		parent := filepath.Dir(dir)
		if parent == dir {
			return "" // reached filesystem root
		}
		dir = parent
	}
}
