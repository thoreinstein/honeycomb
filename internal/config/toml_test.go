package config

import (
	"os"
	"path/filepath"
	"testing"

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

// TestResolve_GitHubRateLimitLogEveryDefault pins the Copilot nit on
// the config default: the GitHubConfig doc promises N=1 (heartbeat
// every tick) as the default, but nothing in Resolve set the field,
// so the zero value flowed through and disabled the heartbeat
// entirely. SetupPipelineWithDeps passed the zero through to
// WithPRPollRateLimitLogEvery, which treats 0 as "never log" — the
// operator-facing behavior matched neither the doc nor the intent.
// Fix explicitly sets 1 in the Go-defaults layer.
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
	assert.Equal(t, 1, cfg.GitHub.RateLimitLogEvery,
		"RateLimitLogEvery must default to 1 (every tick) as the doc advertises — a zero value would disable the heartbeat entirely")
}
