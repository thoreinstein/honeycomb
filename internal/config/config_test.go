package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func noEnv(string) string { return "" }

func TestResolve_Defaults(t *testing.T) {
	cfg, err := Resolve(
		WithHomeDir(t.TempDir()),
		WithWorkDir(t.TempDir()),
		WithEnvFunc(noEnv),
	)
	require.NoError(t, err)

	assert.Equal(t, 1119, cfg.NNTPPort)
	assert.Equal(t, 3307, cfg.DoltPort)
	assert.NotEmpty(t, cfg.User)
	assert.Contains(t, cfg.DataDir, ".honeycomb")
	// hc-4ni.20 default: an hour is short enough to suppress the
	// "every comment ever" replay after a parser fix and long enough
	// to forgive a brief restart that might genuinely have missed
	// activity. Operators can override per-repo via TOML or env.
	assert.Equal(t, time.Hour, cfg.PRComments.BaselineCutoffWindow,
		"baseline-cutoff window should default to 1h")
	// Default ticket backend is beads — preserves the historical
	// behaviour for installations that haven't set the new key.
	assert.Equal(t, TicketBackendBeads, cfg.Ticket.Backend,
		"ticket backend should default to beads")
}

// TestResolve_TicketBackendEnvOverride pins env-based selection of
// the ticket backend, including normalisation (case/whitespace) and
// rejection of unknown values. The wiring layer keys off the
// canonical lower-case name; an unknown value must refuse to boot
// the daemon rather than silently falling back to the default,
// because dispatching IDs against the wrong tracker is worse than
// failing fast.
func TestResolve_TicketBackendEnvOverride(t *testing.T) {
	t.Run("explicit github", func(t *testing.T) {
		envFunc := func(key string) string {
			if key == "HONEYCOMB_TICKET_BACKEND" {
				return "github"
			}
			return ""
		}
		cfg, err := Resolve(
			WithHomeDir(t.TempDir()),
			WithWorkDir(t.TempDir()),
			WithEnvFunc(envFunc),
		)
		require.NoError(t, err)
		assert.Equal(t, TicketBackendGitHub, cfg.Ticket.Backend)
	})
	t.Run("normalises mixed case and whitespace", func(t *testing.T) {
		envFunc := func(key string) string {
			if key == "HONEYCOMB_TICKET_BACKEND" {
				return "  GitHub "
			}
			return ""
		}
		cfg, err := Resolve(
			WithHomeDir(t.TempDir()),
			WithWorkDir(t.TempDir()),
			WithEnvFunc(envFunc),
		)
		require.NoError(t, err)
		assert.Equal(t, TicketBackendGitHub, cfg.Ticket.Backend,
			"backend identifier should be canonicalised to lower-case")
	})
	t.Run("unknown backend rejected", func(t *testing.T) {
		envFunc := func(key string) string {
			if key == "HONEYCOMB_TICKET_BACKEND" {
				return "jira"
			}
			return ""
		}
		_, err := Resolve(
			WithHomeDir(t.TempDir()),
			WithWorkDir(t.TempDir()),
			WithEnvFunc(envFunc),
		)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "ticket.backend")
	})
}

func TestResolve_PRCommentsBaselineCutoffEnvOverride(t *testing.T) {
	// Operators tuning the cohort gate via env should be able to set
	// any non-negative duration string parseable by time.ParseDuration.
	// "0" disables the gate explicitly; this test pins both branches.
	t.Run("explicit duration", func(t *testing.T) {
		envFunc := func(key string) string {
			if key == "HONEYCOMB_PR_COMMENTS_BASELINE_CUTOFF_WINDOW" {
				return "30m"
			}
			return ""
		}
		cfg, err := Resolve(
			WithHomeDir(t.TempDir()),
			WithWorkDir(t.TempDir()),
			WithEnvFunc(envFunc),
		)
		require.NoError(t, err)
		assert.Equal(t, 30*time.Minute, cfg.PRComments.BaselineCutoffWindow)
	})
	t.Run("zero disables gate", func(t *testing.T) {
		envFunc := func(key string) string {
			if key == "HONEYCOMB_PR_COMMENTS_BASELINE_CUTOFF_WINDOW" {
				return "0"
			}
			return ""
		}
		cfg, err := Resolve(
			WithHomeDir(t.TempDir()),
			WithWorkDir(t.TempDir()),
			WithEnvFunc(envFunc),
		)
		require.NoError(t, err)
		assert.Equal(t, time.Duration(0), cfg.PRComments.BaselineCutoffWindow,
			"explicit zero must override the 1h default so operators can disable the gate")
	})
	t.Run("invalid value errors", func(t *testing.T) {
		envFunc := func(key string) string {
			if key == "HONEYCOMB_PR_COMMENTS_BASELINE_CUTOFF_WINDOW" {
				return "garbage"
			}
			return ""
		}
		_, err := Resolve(
			WithHomeDir(t.TempDir()),
			WithWorkDir(t.TempDir()),
			WithEnvFunc(envFunc),
		)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "HONEYCOMB_PR_COMMENTS_BASELINE_CUTOFF_WINDOW")
	})
	t.Run("negative rejected", func(t *testing.T) {
		envFunc := func(key string) string {
			if key == "HONEYCOMB_PR_COMMENTS_BASELINE_CUTOFF_WINDOW" {
				return "-5m"
			}
			return ""
		}
		_, err := Resolve(
			WithHomeDir(t.TempDir()),
			WithWorkDir(t.TempDir()),
			WithEnvFunc(envFunc),
		)
		require.Error(t, err)
	})
}

// TestResolve_PRCommentsTriagerEnvOverride pins the env override for
// the PR-comments triager selector. The wiring layer is responsible
// for mapping the string value to a concrete Triager; config only has
// to surface the operator's choice verbatim. An unknown value is NOT
// rejected here — the wiring layer logs a WARN and falls back to the
// pipeline default so a typo doesn't refuse to boot the daemon.
func TestResolve_PRCommentsTriagerEnvOverride(t *testing.T) {
	envFunc := func(key string) string {
		if key == "HONEYCOMB_PR_COMMENTS_TRIAGER" {
			return "claude-cli"
		}
		return ""
	}
	cfg, err := Resolve(
		WithHomeDir(t.TempDir()),
		WithWorkDir(t.TempDir()),
		WithEnvFunc(envFunc),
	)
	require.NoError(t, err)
	assert.Equal(t, "claude-cli", cfg.PRComments.Triager,
		"env override must surface the operator's triager selection verbatim")
}

func TestResolve_EnvOverrides(t *testing.T) {
	envMap := map[string]string{
		"HONEYCOMB_NNTP_PORT": "2000",
		"HONEYCOMB_DOLT_PORT": "4000",
		"HONEYCOMB_DOLT_BIN":  "/custom/dolt",
	}
	envFunc := func(key string) string { return envMap[key] }

	cfg, err := Resolve(
		WithHomeDir(t.TempDir()),
		WithWorkDir(t.TempDir()),
		WithEnvFunc(envFunc),
	)
	require.NoError(t, err)

	assert.Equal(t, 2000, cfg.NNTPPort)
	assert.Equal(t, 4000, cfg.DoltPort)
	assert.Equal(t, "/custom/dolt", cfg.DoltBin)
}

func TestResolve_InvalidEnvPort(t *testing.T) {
	envFunc := func(key string) string {
		if key == "HONEYCOMB_NNTP_PORT" {
			return "not-a-number"
		}
		return ""
	}

	_, err := Resolve(
		WithHomeDir(t.TempDir()),
		WithWorkDir(t.TempDir()),
		WithEnvFunc(envFunc),
	)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "HONEYCOMB_NNTP_PORT")
}

func TestResolve_PortOutOfRange(t *testing.T) {
	envFunc := func(key string) string {
		if key == "HONEYCOMB_NNTP_PORT" {
			return "99999"
		}
		return ""
	}

	_, err := Resolve(
		WithHomeDir(t.TempDir()),
		WithWorkDir(t.TempDir()),
		WithEnvFunc(envFunc),
	)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "out of range")
}

func TestEnsureDataDirs(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{DataDir: dir}

	err := cfg.EnsureDataDirs()
	require.NoError(t, err)

	expectedDirs := []string{
		dir,
		filepath.Join(dir, "leafnode"),
		filepath.Join(dir, "leafnode", "spool"),
		filepath.Join(dir, "dolt", "data"),
		filepath.Join(dir, "gocache"),
		filepath.Join(dir, "gomodcache"),
	}
	for _, d := range expectedDirs {
		assert.DirExists(t, d, "expected dir %s", d)
	}

	// The embedded NNTP server has no use for the old leafnode
	// bookkeeping directories or groupinfo file. Assert they are NOT
	// created so we don't silently bring them back in a future change.
	for _, d := range []string{"failed.postings", "interesting.groups", "leaf.node", "out.going", "message.id"} {
		path := filepath.Join(dir, "leafnode", "spool", d)
		assert.NoDirExists(t, path, "leafnode bookkeeping dir should not be seeded: %s", path)
	}
	assert.NoFileExists(t, filepath.Join(dir, "leafnode", "spool", "leaf.node", "groupinfo"))
}

func TestEnsureDataDirs_Idempotent(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{DataDir: dir}

	require.NoError(t, cfg.EnsureDataDirs())
	require.NoError(t, cfg.EnsureDataDirs())
}

func TestResolve_CoordinatorAPIKeyFromEnv(t *testing.T) {
	cfg, err := Resolve(
		WithHomeDir(t.TempDir()),
		WithWorkDir(t.TempDir()),
		WithEnvFunc(func(key string) string {
			if key == "HONEYCOMB_COORDINATOR_API_KEY" {
				return "test-secret-key"
			}
			return ""
		}),
	)
	require.NoError(t, err)
	assert.Equal(t, "test-secret-key", cfg.Coordinator.APIKey)
}

func TestResolve_CoordinatorDefaults(t *testing.T) {
	cfg, err := Resolve(
		WithHomeDir(t.TempDir()),
		WithWorkDir(t.TempDir()),
		WithEnvFunc(func(string) string { return "" }),
	)
	require.NoError(t, err)
	assert.Equal(t, 30, cfg.Coordinator.TimeoutSeconds)
	assert.Empty(t, cfg.Coordinator.Model)
	assert.Empty(t, cfg.Coordinator.APIKey)
	// Tool-loop budget defaults: 20 rounds and 5s per tool. Pinning the
	// exact values here keeps a future refactor that "rounds them down a
	// bit" from silently regressing the operator-visible budget.
	assert.Equal(t, 20, cfg.Coordinator.MaxToolRounds,
		"MaxToolRounds default should be 20 — the budget the chatter ships with")
	assert.Equal(t, 5, cfg.Coordinator.ToolCallTimeoutSeconds,
		"ToolCallTimeoutSeconds default should be 5 — matches the legacy hardcoded value")
}

// TestResolve_CoordinatorToolBudgetEnvOverrides pins the env override
// path and the post-merge validation. We intentionally do NOT reject
// out-of-range values inside applyEnvOverrides — the validation runs
// after all cascade layers have merged so the error message reports
// the canonical TOML key, regardless of which layer set the value.
func TestResolve_CoordinatorToolBudgetEnvOverrides(t *testing.T) {
	t.Run("explicit values", func(t *testing.T) {
		envFunc := func(key string) string {
			switch key {
			case "HONEYCOMB_COORDINATOR_MAX_TOOL_ROUNDS":
				return "30"
			case "HONEYCOMB_COORDINATOR_TOOL_CALL_TIMEOUT_SECONDS":
				return "10"
			}
			return ""
		}
		cfg, err := Resolve(
			WithHomeDir(t.TempDir()),
			WithWorkDir(t.TempDir()),
			WithEnvFunc(envFunc),
		)
		require.NoError(t, err)
		assert.Equal(t, 30, cfg.Coordinator.MaxToolRounds)
		assert.Equal(t, 10, cfg.Coordinator.ToolCallTimeoutSeconds)
	})
	t.Run("unparseable rounds errors", func(t *testing.T) {
		envFunc := func(key string) string {
			if key == "HONEYCOMB_COORDINATOR_MAX_TOOL_ROUNDS" {
				return "garbage"
			}
			return ""
		}
		_, err := Resolve(
			WithHomeDir(t.TempDir()),
			WithWorkDir(t.TempDir()),
			WithEnvFunc(envFunc),
		)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "HONEYCOMB_COORDINATOR_MAX_TOOL_ROUNDS")
	})
	t.Run("zero rounds rejected", func(t *testing.T) {
		// A one-round budget would still call the model once but never
		// invoke a tool — zero is unambiguously a misconfiguration.
		envFunc := func(key string) string {
			if key == "HONEYCOMB_COORDINATOR_MAX_TOOL_ROUNDS" {
				return "0"
			}
			return ""
		}
		_, err := Resolve(
			WithHomeDir(t.TempDir()),
			WithWorkDir(t.TempDir()),
			WithEnvFunc(envFunc),
		)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "coordinator.max_tool_rounds")
		assert.Contains(t, err.Error(), "out of range")
	})
	t.Run("rounds above max rejected", func(t *testing.T) {
		envFunc := func(key string) string {
			if key == "HONEYCOMB_COORDINATOR_MAX_TOOL_ROUNDS" {
				return "201"
			}
			return ""
		}
		_, err := Resolve(
			WithHomeDir(t.TempDir()),
			WithWorkDir(t.TempDir()),
			WithEnvFunc(envFunc),
		)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "coordinator.max_tool_rounds")
	})
	t.Run("rounds at min boundary accepted", func(t *testing.T) {
		envFunc := func(key string) string {
			if key == "HONEYCOMB_COORDINATOR_MAX_TOOL_ROUNDS" {
				return "1"
			}
			return ""
		}
		cfg, err := Resolve(
			WithHomeDir(t.TempDir()),
			WithWorkDir(t.TempDir()),
			WithEnvFunc(envFunc),
		)
		require.NoError(t, err)
		assert.Equal(t, 1, cfg.Coordinator.MaxToolRounds)
	})
	t.Run("rounds at max boundary accepted", func(t *testing.T) {
		envFunc := func(key string) string {
			if key == "HONEYCOMB_COORDINATOR_MAX_TOOL_ROUNDS" {
				return "200"
			}
			return ""
		}
		cfg, err := Resolve(
			WithHomeDir(t.TempDir()),
			WithWorkDir(t.TempDir()),
			WithEnvFunc(envFunc),
		)
		require.NoError(t, err)
		assert.Equal(t, 200, cfg.Coordinator.MaxToolRounds)
	})
	t.Run("zero timeout rejected", func(t *testing.T) {
		envFunc := func(key string) string {
			if key == "HONEYCOMB_COORDINATOR_TOOL_CALL_TIMEOUT_SECONDS" {
				return "0"
			}
			return ""
		}
		_, err := Resolve(
			WithHomeDir(t.TempDir()),
			WithWorkDir(t.TempDir()),
			WithEnvFunc(envFunc),
		)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "coordinator.tool_call_timeout_seconds")
	})
	t.Run("timeout above max rejected", func(t *testing.T) {
		envFunc := func(key string) string {
			if key == "HONEYCOMB_COORDINATOR_TOOL_CALL_TIMEOUT_SECONDS" {
				return "301"
			}
			return ""
		}
		_, err := Resolve(
			WithHomeDir(t.TempDir()),
			WithWorkDir(t.TempDir()),
			WithEnvFunc(envFunc),
		)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "coordinator.tool_call_timeout_seconds")
	})
	t.Run("unparseable timeout errors", func(t *testing.T) {
		envFunc := func(key string) string {
			if key == "HONEYCOMB_COORDINATOR_TOOL_CALL_TIMEOUT_SECONDS" {
				return "abc"
			}
			return ""
		}
		_, err := Resolve(
			WithHomeDir(t.TempDir()),
			WithWorkDir(t.TempDir()),
			WithEnvFunc(envFunc),
		)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "HONEYCOMB_COORDINATOR_TOOL_CALL_TIMEOUT_SECONDS")
	})
}

func TestResolve_RepoRootSetWhenConfigFound(t *testing.T) {
	// Resolve must stash the repo root — the directory that holds the
	// .honeycomb/config.toml — so downstream consumers (the TUI header
	// bar) can derive a display label without re-walking the filesystem.
	// This test writes a config into a temp repo, invokes Resolve with
	// that dir as the working dir, and asserts RepoRoot points at the
	// repo (not the config file, not the .honeycomb/ subdir).
	repo := t.TempDir()
	hcDir := filepath.Join(repo, ".honeycomb")
	require.NoError(t, os.MkdirAll(hcDir, 0700))
	require.NoError(t, os.WriteFile(filepath.Join(hcDir, "config.toml"), []byte("[substrate]"), 0600))

	cfg, err := Resolve(
		WithHomeDir(t.TempDir()),
		WithWorkDir(repo),
		WithEnvFunc(noEnv),
	)
	require.NoError(t, err)
	assert.Equal(t, repo, cfg.RepoRoot,
		"RepoRoot must be the directory containing .honeycomb/, not the config file or the .honeycomb/ subdir")
}

func TestResolve_RepoRootEmptyWhenNoConfig(t *testing.T) {
	// Without a .honeycomb/config.toml in the walk path RepoRoot stays
	// empty — the header bar treats that as "no repo context", which the
	// component renders as a collapsed session section rather than a
	// dangling "@".
	cfg, err := Resolve(
		WithHomeDir(t.TempDir()),
		WithWorkDir(t.TempDir()),
		WithEnvFunc(noEnv),
	)
	require.NoError(t, err)
	assert.Empty(t, cfg.RepoRoot,
		"RepoRoot should be empty when Resolve didn't find a repo config")
}
