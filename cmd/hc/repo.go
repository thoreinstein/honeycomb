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

// isValidNewsgroupComponentChar reports whether b is allowed inside a
// dot-separated newsgroup component per RFC 5536 §3.1.4: ASCII letters,
// digits, '+', '-', and '_'. This mirrors the accepted charset used by
// internal/nntp/server's validateNewsgroupName so a repo basename that
// passes here will also pass the spool's stricter check.
func isValidNewsgroupComponentChar(b byte) bool {
	switch {
	case b >= 'a' && b <= 'z',
		b >= 'A' && b <= 'Z',
		b >= '0' && b <= '9',
		b == '+', b == '-', b == '_':
		return true
	}
	return false
}

// validateRepoName checks that the directory basename is safe for use
// in NNTP newsgroup names. The repo basename becomes a single dotted
// component of the derived newsgroup (e.g. honeycomb.<repo>.pipeline.*),
// so it must satisfy the same dot-component and charset rules enforced
// by internal/nntp/server.validateNewsgroupName: RFC 5536 charset, no
// empty components, no leading/trailing dot, and no path separators.
func validateRepoName(name string) error {
	if name == "" || name == "." || name == "/" {
		return fmt.Errorf("invalid repo name: %q", name)
	}
	if strings.ContainsAny(name, "/\\") {
		return fmt.Errorf("repo name %q contains path separator", name)
	}
	if strings.HasPrefix(name, ".") || strings.HasSuffix(name, ".") {
		return fmt.Errorf("repo name %q has leading or trailing '.'", name)
	}
	for comp := range strings.SplitSeq(name, ".") {
		if comp == "" {
			return fmt.Errorf("repo name %q has empty dot-separated component", name)
		}
		for i := 0; i < len(comp); i++ {
			if !isValidNewsgroupComponentChar(comp[i]) {
				return fmt.Errorf("repo name %q contains invalid character %q", name, comp[i])
			}
		}
	}
	return nil
}
