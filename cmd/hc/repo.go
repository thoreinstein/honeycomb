package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/theappiary/honeycomb/internal/config"
)

// resolveRepoName picks the repo name used to derive newsgroups.
// Prefer cfg.RepoRoot's basename (set by config.Resolve when a .honeycomb/
// was found), then fall back to the working directory's basename.
// Returning "" here makes validateRepoName reject it downstream.
func resolveRepoName(cfg *config.Config) string {
	if trimmed := strings.TrimSpace(cfg.RepoRoot); trimmed != "" {
		return filepath.Base(trimmed)
	}
	if wd, err := os.Getwd(); err == nil {
		return filepath.Base(wd)
	}
	return ""
}

// validateRepoName checks that the directory basename is safe for use
// in NNTP newsgroup names (no control chars, tabs, or whitespace).
func validateRepoName(name string) error {
	if name == "" || name == "." || name == "/" {
		return fmt.Errorf("invalid repo name: %q", name)
	}
	for _, c := range name {
		if c < 0x20 || c == '\t' || c == ' ' {
			return fmt.Errorf("repo name %q contains invalid character %q", name, c)
		}
	}
	return nil
}
