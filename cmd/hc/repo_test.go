package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/theappiary/honeycomb/internal/config"
)

// TestResolveRepoName_PrefersRepoRoot verifies the fallback chain:
// cfg.RepoRoot's basename wins over the working directory because
// config.Resolve sets it explicitly when a .honeycomb/ was discovered,
// and that is the same basename the daemon uses for newsgroup
// derivation.
func TestResolveRepoName_PrefersRepoRoot(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "myrepo")
	require.NoError(t, os.MkdirAll(dir, 0o755))
	got := resolveRepoName(&config.Config{RepoRoot: dir})
	assert.Equal(t, "myrepo", got)
}

// TestResolveRepoName_FallsBackToCwd exercises the second branch: no
// RepoRoot set (greenfield invocation without a config file), so the
// helper uses the working directory's basename. An empty return here
// would ripple into validateRepoName rejecting the name.
func TestResolveRepoName_FallsBackToCwd(t *testing.T) {
	got := resolveRepoName(&config.Config{})
	assert.NotEmpty(t, got, "must fall back to some non-empty name")
}

// TestValidateRepoName exercises the safety gate: newsgroup-safe
// characters only (no whitespace, tabs, or control chars).
func TestValidateRepoName(t *testing.T) {
	tests := []struct {
		name    string
		input   string
		wantErr bool
	}{
		{"valid", "my-repo", false},
		{"valid_underscore", "my_repo", false},
		{"empty", "", true},
		{"dot", ".", true},
		{"slash", "/", true},
		{"space", "my repo", true},
		{"tab", "my\trepo", true},
		{"newline", "my\nrepo", true},
		{"control", "my\x01repo", true},
		{"empty_dot_component", "bad..repo", true},
		{"invalid_rfc5536_char", "repo@name", true},
		{"leading_dot", ".repo", true},
		{"trailing_dot", "repo.", true},
		{"forward_slash", "repo/name", true},
		{"backslash", "repo\\name", true},
		{"windows_drive_root", "C:\\", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateRepoName(tt.input)
			if tt.wantErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}
