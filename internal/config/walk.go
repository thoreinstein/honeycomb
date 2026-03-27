package config

import (
	"os"
	"path/filepath"
)

// findRepoConfig walks from startDir upward, looking for
// .honeycomb/config.toml. Returns the path of the first match,
// or empty string if none found. Stops walking on non-ENOENT
// errors (e.g., permission denied) to avoid silently skipping
// a valid but unreadable config.
func findRepoConfig(startDir string) string {
	dir := startDir
	for {
		candidate := filepath.Join(dir, ".honeycomb", "config.toml")
		_, err := os.Stat(candidate)
		if err == nil {
			return candidate
		}
		if !os.IsNotExist(err) {
			return "" // permission error or other — stop walking
		}

		parent := filepath.Dir(dir)
		if parent == dir {
			return "" // reached filesystem root
		}
		dir = parent
	}
}
