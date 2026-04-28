package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMergeFromTOML_AllFields(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.toml")
	require.NoError(t, os.WriteFile(path, []byte(`
[substrate]
data_dir = "/custom/data"
nntp_port = 2119
dolt_port = 4307
dolt_bin = "/opt/dolt"
`), 0600))

	cfg := &Config{
		DataDir:  "/original",
		NNTPPort: 1119,
		DoltPort: 3307,
	}

	err := mergeFromTOML(cfg, path)
	require.NoError(t, err)

	assert.Equal(t, "/custom/data", cfg.DataDir)
	assert.Equal(t, 2119, cfg.NNTPPort)
	assert.Equal(t, 4307, cfg.DoltPort)
	assert.Equal(t, "/opt/dolt", cfg.DoltBin)
}

// TestMergeFromTOML_KnowledgeFields pins the [knowledge] cascade
// section: every field is decoded into Config.Knowledge so the
// pipeline's knowledge indexer / searcher build path can wire the
// OpenAI-compatible embedder with the right endpoint, model, API
// credentials, and sidecar location. Pointer fields on tomlKnowledge
// let an unset key inherit defaults rather than zero out the upstream
// layer's value.
func TestMergeFromTOML_KnowledgeFields(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.toml")
	require.NoError(t, os.WriteFile(path, []byte(`
[knowledge]
embedder_endpoint = "http://localhost:9999"
embedder_model = "nomic-embed-text"
embedder_api_key = "sk-test-static"
embedder_api_key_helper = "/usr/local/bin/print-token"
store_file = "/srv/honeycomb/vectors.json"
`), 0600))

	cfg := &Config{}
	require.NoError(t, mergeFromTOML(cfg, path))
	assert.Equal(t, "http://localhost:9999", cfg.Knowledge.EmbedderEndpoint)
	assert.Equal(t, "nomic-embed-text", cfg.Knowledge.EmbedderModel)
	assert.Equal(t, "sk-test-static", cfg.Knowledge.EmbedderAPIKey)
	assert.Equal(t, "/usr/local/bin/print-token", cfg.Knowledge.EmbedderAPIKeyHelper)
	assert.Equal(t, "/srv/honeycomb/vectors.json", cfg.Knowledge.StoreFile)
}

// TestResolve_KnowledgeAPIKeyEnvOverrides pins the env-cascade for the
// new credential knobs. Operators commonly prefer to set hosted-provider
// keys via env (avoiding TOML / git history) so this exercises both
// HONEYCOMB_KNOWLEDGE_EMBEDDER_API_KEY and the helper variant.
func TestResolve_KnowledgeAPIKeyEnvOverrides(t *testing.T) {
	envMap := map[string]string{
		"HONEYCOMB_KNOWLEDGE_EMBEDDER_API_KEY":        "sk-from-env",
		"HONEYCOMB_KNOWLEDGE_EMBEDDER_API_KEY_HELPER": "/opt/honeycomb/print-token.sh",
	}
	envFunc := func(key string) string { return envMap[key] }

	cfg, err := Resolve(
		WithHomeDir(t.TempDir()),
		WithWorkDir(t.TempDir()),
		WithEnvFunc(envFunc),
	)
	require.NoError(t, err)
	assert.Equal(t, "sk-from-env", cfg.Knowledge.EmbedderAPIKey)
	assert.Equal(t, "/opt/honeycomb/print-token.sh", cfg.Knowledge.EmbedderAPIKeyHelper)
}

func TestMergeFromTOML_PartialOverride(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.toml")
	require.NoError(t, os.WriteFile(path, []byte(`
[substrate]
nntp_port = 9999
`), 0600))

	cfg := &Config{
		DataDir:  "/original",
		NNTPPort: 1119,
		DoltPort: 3307,
	}

	err := mergeFromTOML(cfg, path)
	require.NoError(t, err)

	assert.Equal(t, 9999, cfg.NNTPPort)
	assert.Equal(t, "/original", cfg.DataDir, "unset fields should not be overwritten")
	assert.Equal(t, 3307, cfg.DoltPort, "unset fields should not be overwritten")
}

func TestMergeFromTOML_MissingFile(t *testing.T) {
	cfg := &Config{NNTPPort: 1119}
	err := mergeFromTOML(cfg, "/no/such/file.toml")
	require.NoError(t, err, "missing file should be silently skipped")
	assert.Equal(t, 1119, cfg.NNTPPort, "config should be unchanged")
}

func TestMergeFromTOML_InvalidTOML(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.toml")
	require.NoError(t, os.WriteFile(path, []byte("this is not [valid toml"), 0600))

	cfg := &Config{}
	err := mergeFromTOML(cfg, path)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "parse")
}

func TestMergeFromTOML_EmptyFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.toml")
	require.NoError(t, os.WriteFile(path, []byte(""), 0600))

	cfg := &Config{NNTPPort: 1119}
	err := mergeFromTOML(cfg, path)
	require.NoError(t, err)
	assert.Equal(t, 1119, cfg.NNTPPort, "empty file should not change anything")
}

func TestResolve_InvalidPortInTOML(t *testing.T) {
	home := t.TempDir()
	configDir := filepath.Join(home, ".config", "honeycomb")
	require.NoError(t, os.MkdirAll(configDir, 0700))
	require.NoError(t, os.WriteFile(filepath.Join(configDir, "config.toml"), []byte(`
[substrate]
nntp_port = 99999
`), 0600))

	_, err := Resolve(
		WithHomeDir(home),
		WithWorkDir(t.TempDir()),
		WithEnvFunc(noEnv),
	)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "out of range")
}

func TestResolve_UserConfigOverridesDefaults(t *testing.T) {
	home := t.TempDir()
	configDir := filepath.Join(home, ".config", "honeycomb")
	require.NoError(t, os.MkdirAll(configDir, 0700))
	require.NoError(t, os.WriteFile(filepath.Join(configDir, "config.toml"), []byte(`
[substrate]
nntp_port = 8888
`), 0600))

	cfg, err := Resolve(
		WithHomeDir(home),
		WithWorkDir(t.TempDir()),
		WithEnvFunc(noEnv),
	)
	require.NoError(t, err)
	assert.Equal(t, 8888, cfg.NNTPPort)
	assert.Equal(t, 3307, cfg.DoltPort, "non-overridden field keeps default")
}

func TestResolve_RepoOverridesUser(t *testing.T) {
	home := t.TempDir()
	configDir := filepath.Join(home, ".config", "honeycomb")
	require.NoError(t, os.MkdirAll(configDir, 0700))
	require.NoError(t, os.WriteFile(filepath.Join(configDir, "config.toml"), []byte(`
[substrate]
nntp_port = 8888
dolt_port = 2222
`), 0600))

	workDir := t.TempDir()
	repoDir := filepath.Join(workDir, ".honeycomb")
	require.NoError(t, os.MkdirAll(repoDir, 0700))
	require.NoError(t, os.WriteFile(filepath.Join(repoDir, "config.toml"), []byte(`
[substrate]
nntp_port = 9999
`), 0600))

	cfg, err := Resolve(
		WithHomeDir(home),
		WithWorkDir(workDir),
		WithEnvFunc(noEnv),
	)
	require.NoError(t, err)
	assert.Equal(t, 9999, cfg.NNTPPort, "repo overrides user")
	assert.Equal(t, 2222, cfg.DoltPort, "user override preserved when repo doesn't set it")
}

func TestMergeFromTOML_Coordinator(t *testing.T) {
	content := `
[coordinator]
model = "openai/gpt-4o-mini"
endpoint = "http://localhost:11434/v1"
timeout_seconds = 60
system_prompt_path = "/custom/prompt.txt"
`
	path := filepath.Join(t.TempDir(), "config.toml")
	require.NoError(t, os.WriteFile(path, []byte(content), 0600))

	cfg := &Config{Coordinator: CoordinatorConfig{TimeoutSeconds: 30}}
	require.NoError(t, mergeFromTOML(cfg, path))

	assert.Equal(t, "openai/gpt-4o-mini", cfg.Coordinator.Model)
	assert.Equal(t, "http://localhost:11434/v1", cfg.Coordinator.Endpoint)
	assert.Equal(t, 60, cfg.Coordinator.TimeoutSeconds)
	assert.Equal(t, "/custom/prompt.txt", cfg.Coordinator.SystemPromptPath)
}

func TestMergeFromTOML_CoordinatorPartial(t *testing.T) {
	content := `
[coordinator]
model = "ollama/llama3"
`
	path := filepath.Join(t.TempDir(), "config.toml")
	require.NoError(t, os.WriteFile(path, []byte(content), 0600))

	cfg := &Config{Coordinator: CoordinatorConfig{TimeoutSeconds: 30}}
	require.NoError(t, mergeFromTOML(cfg, path))

	assert.Equal(t, "ollama/llama3", cfg.Coordinator.Model)
	assert.Equal(t, 30, cfg.Coordinator.TimeoutSeconds)
	assert.Empty(t, cfg.Coordinator.Endpoint)
}

func TestMergeFromTOML_CoordinatorToolBudget(t *testing.T) {
	// The [coordinator] section exposes the chatter's tool-loop budget
	// (max_tool_rounds, tool_call_timeout_seconds) so an operator can
	// grow the loop for legitimately complex multi-step prompts. The
	// merge-only test pins the decode; range validation lives in
	// Resolve and is exercised in config_test.go.
	content := `
[coordinator]
max_tool_rounds = 40
tool_call_timeout_seconds = 15
`
	path := filepath.Join(t.TempDir(), "config.toml")
	require.NoError(t, os.WriteFile(path, []byte(content), 0600))

	cfg := &Config{Coordinator: CoordinatorConfig{
		MaxToolRounds:          20,
		ToolCallTimeoutSeconds: 5,
	}}
	require.NoError(t, mergeFromTOML(cfg, path))

	assert.Equal(t, 40, cfg.Coordinator.MaxToolRounds)
	assert.Equal(t, 15, cfg.Coordinator.ToolCallTimeoutSeconds)
}

// TestResolve_CoordinatorToolBudgetTOMLRejectedOnBounds proves that
// bounds validation fires on the merged value — not just on env input —
// so a misconfigured TOML can't slip through. The error surfaces the
// canonical TOML key (coordinator.max_tool_rounds), so the operator can
// jump straight to the offending line.
func TestResolve_CoordinatorToolBudgetTOMLRejectedOnBounds(t *testing.T) {
	home := t.TempDir()
	configDir := filepath.Join(home, ".config", "honeycomb")
	require.NoError(t, os.MkdirAll(configDir, 0700))
	require.NoError(t, os.WriteFile(filepath.Join(configDir, "config.toml"), []byte(`
[coordinator]
max_tool_rounds = 999
`), 0600))

	_, err := Resolve(
		WithHomeDir(home),
		WithWorkDir(t.TempDir()),
		WithEnvFunc(noEnv),
	)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "coordinator.max_tool_rounds")
	assert.Contains(t, err.Error(), "out of range")
}

func TestMergeFromTOML_CoordinatorChatPromptPath(t *testing.T) {
	content := `
[coordinator]
model = "openai/gpt-4o-mini"
chat_prompt_path = "/custom/chat.prompt"
`
	path := filepath.Join(t.TempDir(), "config.toml")
	require.NoError(t, os.WriteFile(path, []byte(content), 0600))

	cfg := &Config{Coordinator: CoordinatorConfig{TimeoutSeconds: 30}}
	require.NoError(t, mergeFromTOML(cfg, path))

	assert.Equal(t, "openai/gpt-4o-mini", cfg.Coordinator.Model)
	assert.Equal(t, "/custom/chat.prompt", cfg.Coordinator.ChatPromptPath)
}

func TestMergeFromTOML_GitHub(t *testing.T) {
	content := `
[github]
poll_interval_seconds = 45
jitter_seconds = 7
rate_limit_log_every = 10
`
	path := filepath.Join(t.TempDir(), "config.toml")
	require.NoError(t, os.WriteFile(path, []byte(content), 0600))

	cfg := &Config{}
	require.NoError(t, mergeFromTOML(cfg, path))

	assert.Equal(t, 45, cfg.GitHub.PollIntervalSeconds)
	assert.Equal(t, 7, cfg.GitHub.JitterSeconds)
	assert.Equal(t, 10, cfg.GitHub.RateLimitLogEvery)
}

func TestMergeFromTOML_GitHubPartial(t *testing.T) {
	// A repo config that sets only one field must leave the others alone
	// so a sparse override doesn't reset values seeded by the user-level
	// config or Go defaults.
	content := `
[github]
poll_interval_seconds = 60
`
	path := filepath.Join(t.TempDir(), "config.toml")
	require.NoError(t, os.WriteFile(path, []byte(content), 0600))

	cfg := &Config{GitHub: GitHubConfig{JitterSeconds: 3, RateLimitLogEvery: 5}}
	require.NoError(t, mergeFromTOML(cfg, path))

	assert.Equal(t, 60, cfg.GitHub.PollIntervalSeconds)
	assert.Equal(t, 3, cfg.GitHub.JitterSeconds, "unset jitter should remain")
	assert.Equal(t, 5, cfg.GitHub.RateLimitLogEvery, "unset log cadence should remain")
}

func TestResolve_GitHubFromUserAndRepoConfig(t *testing.T) {
	// The repo config wins over the user config for the fields it
	// specifies; the user config wins for the field the repo omits.
	home := t.TempDir()
	configDir := filepath.Join(home, ".config", "honeycomb")
	require.NoError(t, os.MkdirAll(configDir, 0700))
	require.NoError(t, os.WriteFile(filepath.Join(configDir, "config.toml"), []byte(`
[github]
poll_interval_seconds = 90
jitter_seconds = 4
`), 0600))

	workDir := t.TempDir()
	repoDir := filepath.Join(workDir, ".honeycomb")
	require.NoError(t, os.MkdirAll(repoDir, 0700))
	require.NoError(t, os.WriteFile(filepath.Join(repoDir, "config.toml"), []byte(`
[github]
poll_interval_seconds = 15
rate_limit_log_every = 2
`), 0600))

	cfg, err := Resolve(
		WithHomeDir(home),
		WithWorkDir(workDir),
		WithEnvFunc(noEnv),
	)
	require.NoError(t, err)
	assert.Equal(t, 15, cfg.GitHub.PollIntervalSeconds, "repo overrides user")
	assert.Equal(t, 4, cfg.GitHub.JitterSeconds, "user value preserved when repo omits")
	assert.Equal(t, 2, cfg.GitHub.RateLimitLogEvery)
}

func TestResolve_EnvOverridesEverything(t *testing.T) {
	home := t.TempDir()
	configDir := filepath.Join(home, ".config", "honeycomb")
	require.NoError(t, os.MkdirAll(configDir, 0700))
	require.NoError(t, os.WriteFile(filepath.Join(configDir, "config.toml"), []byte(`
[substrate]
nntp_port = 8888
`), 0600))

	envFunc := func(key string) string {
		if key == "HONEYCOMB_NNTP_PORT" {
			return "5555"
		}
		return ""
	}

	cfg, err := Resolve(
		WithHomeDir(home),
		WithWorkDir(t.TempDir()),
		WithEnvFunc(envFunc),
	)
	require.NoError(t, err)
	assert.Equal(t, 5555, cfg.NNTPPort, "env overrides TOML")
}

func TestMergeFromTOML_PRComments(t *testing.T) {
	// hc-4ni.20: operators set the baseline-cutoff window via a Go
	// duration string so "1h"/"30m"/"0" all work without an integer
	// encoding gotcha. Negative or unparseable values are rejected at
	// the cascade boundary so the agent never sees a sentinel that
	// silently disables the gate.
	t.Run("happy path", func(t *testing.T) {
		content := `
[pr_comments]
baseline_cutoff_window = "30m"
`
		path := filepath.Join(t.TempDir(), "config.toml")
		require.NoError(t, os.WriteFile(path, []byte(content), 0600))

		cfg := &Config{PRComments: PRCommentsConfig{BaselineCutoffWindow: time.Hour}}
		require.NoError(t, mergeFromTOML(cfg, path))
		assert.Equal(t, 30*time.Minute, cfg.PRComments.BaselineCutoffWindow)
	})
	t.Run("zero disables", func(t *testing.T) {
		content := `
[pr_comments]
baseline_cutoff_window = "0"
`
		path := filepath.Join(t.TempDir(), "config.toml")
		require.NoError(t, os.WriteFile(path, []byte(content), 0600))

		cfg := &Config{PRComments: PRCommentsConfig{BaselineCutoffWindow: time.Hour}}
		require.NoError(t, mergeFromTOML(cfg, path))
		assert.Equal(t, time.Duration(0), cfg.PRComments.BaselineCutoffWindow)
	})
	t.Run("invalid duration errors", func(t *testing.T) {
		content := `
[pr_comments]
baseline_cutoff_window = "garbage"
`
		path := filepath.Join(t.TempDir(), "config.toml")
		require.NoError(t, os.WriteFile(path, []byte(content), 0600))

		cfg := &Config{}
		err := mergeFromTOML(cfg, path)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "baseline_cutoff_window")
	})
	t.Run("negative rejected", func(t *testing.T) {
		content := `
[pr_comments]
baseline_cutoff_window = "-1h"
`
		path := filepath.Join(t.TempDir(), "config.toml")
		require.NoError(t, os.WriteFile(path, []byte(content), 0600))

		cfg := &Config{}
		err := mergeFromTOML(cfg, path)
		require.Error(t, err)
	})
	t.Run("triager string surfaces verbatim", func(t *testing.T) {
		// The wiring layer maps the string to a concrete Triager; the
		// TOML loader only has to surface the operator's choice so
		// downstream code can route on it. An unknown value is NOT
		// rejected here because the wiring layer logs a WARN and
		// falls back to the pipeline default rather than refusing
		// to boot.
		content := `
[pr_comments]
triager = "claude-cli"
`
		path := filepath.Join(t.TempDir(), "config.toml")
		require.NoError(t, os.WriteFile(path, []byte(content), 0600))

		cfg := &Config{}
		require.NoError(t, mergeFromTOML(cfg, path))
		assert.Equal(t, "claude-cli", cfg.PRComments.Triager,
			"TOML loader must surface the operator's triager selection verbatim")
	})
}

// TestResolve_GitHubRateLimitLogEveryDefault pins the default
// behaviour for the legacy INFO heartbeat cadence: OFF (N=0). The
// broker now emits a per-tick DEBUG heartbeat and a threshold-WARN
// independently of this knob, so the cadence-based INFO line is
// pure noise at the default 30s tick on a healthy install. Operators
// who want a periodic INFO trace (e.g. for log dashboards) can opt
// in via [github] rate_limit_log_every in TOML.
func TestResolve_GitHubRateLimitLogEveryDefault(t *testing.T) {
	// Greenfield Resolve (no TOML overrides, no env).
	home := t.TempDir()
	workDir := t.TempDir() // no .honeycomb/config.toml

	cfg, err := Resolve(
		WithHomeDir(home),
		WithWorkDir(workDir),
		WithEnvFunc(func(string) string { return "" }),
	)
	require.NoError(t, err)
	assert.Equal(t, 0, cfg.GitHub.RateLimitLogEvery,
		"RateLimitLogEvery must default to 0 (INFO heartbeat off) — DEBUG heartbeat and threshold-WARN cover operator visibility without polluting INFO logs")
}
