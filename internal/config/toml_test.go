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
irc_port = 7667
nntp_port = 2119
dolt_port = 4307
ngircd_bin = "/opt/ngircd"
leafnode_bin = "/opt/leafnode"
dolt_bin = "/opt/dolt"
`), 0600))

	cfg := &Config{
		DataDir:  "/original",
		IRCPort:  6667,
		NNTPPort: 1119,
		DoltPort: 3307,
	}

	err := mergeFromTOML(cfg, path)
	require.NoError(t, err)

	assert.Equal(t, "/custom/data", cfg.DataDir)
	assert.Equal(t, 7667, cfg.IRCPort)
	assert.Equal(t, 2119, cfg.NNTPPort)
	assert.Equal(t, 4307, cfg.DoltPort)
	assert.Equal(t, "/opt/ngircd", cfg.NGIRCdBin)
	assert.Equal(t, "/opt/leafnode", cfg.LeafnodeBin)
	assert.Equal(t, "/opt/dolt", cfg.DoltBin)
}

func TestMergeFromTOML_PartialOverride(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.toml")
	require.NoError(t, os.WriteFile(path, []byte(`
[substrate]
irc_port = 9999
`), 0600))

	cfg := &Config{
		DataDir:  "/original",
		IRCPort:  6667,
		NNTPPort: 1119,
		DoltPort: 3307,
	}

	err := mergeFromTOML(cfg, path)
	require.NoError(t, err)

	assert.Equal(t, 9999, cfg.IRCPort)
	assert.Equal(t, "/original", cfg.DataDir, "unset fields should not be overwritten")
	assert.Equal(t, 1119, cfg.NNTPPort, "unset fields should not be overwritten")
	assert.Equal(t, 3307, cfg.DoltPort, "unset fields should not be overwritten")
}

func TestMergeFromTOML_MissingFile(t *testing.T) {
	cfg := &Config{IRCPort: 6667}
	err := mergeFromTOML(cfg, "/no/such/file.toml")
	require.NoError(t, err, "missing file should be silently skipped")
	assert.Equal(t, 6667, cfg.IRCPort, "config should be unchanged")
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

	cfg := &Config{IRCPort: 6667}
	err := mergeFromTOML(cfg, path)
	require.NoError(t, err)
	assert.Equal(t, 6667, cfg.IRCPort, "empty file should not change anything")
}

func TestResolve_InvalidPortInTOML(t *testing.T) {
	home := t.TempDir()
	configDir := filepath.Join(home, ".config", "honeycomb")
	require.NoError(t, os.MkdirAll(configDir, 0700))
	require.NoError(t, os.WriteFile(filepath.Join(configDir, "config.toml"), []byte(`
[substrate]
irc_port = 99999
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
irc_port = 8888
`), 0600))

	cfg, err := Resolve(
		WithHomeDir(home),
		WithWorkDir(t.TempDir()),
		WithEnvFunc(noEnv),
	)
	require.NoError(t, err)
	assert.Equal(t, 8888, cfg.IRCPort)
	assert.Equal(t, 1119, cfg.NNTPPort, "non-overridden field keeps default")
}

func TestResolve_RepoOverridesUser(t *testing.T) {
	home := t.TempDir()
	configDir := filepath.Join(home, ".config", "honeycomb")
	require.NoError(t, os.MkdirAll(configDir, 0700))
	require.NoError(t, os.WriteFile(filepath.Join(configDir, "config.toml"), []byte(`
[substrate]
irc_port = 8888
nntp_port = 2222
`), 0600))

	workDir := t.TempDir()
	repoDir := filepath.Join(workDir, ".honeycomb")
	require.NoError(t, os.MkdirAll(repoDir, 0700))
	require.NoError(t, os.WriteFile(filepath.Join(repoDir, "config.toml"), []byte(`
[substrate]
irc_port = 9999
`), 0600))

	cfg, err := Resolve(
		WithHomeDir(home),
		WithWorkDir(workDir),
		WithEnvFunc(noEnv),
	)
	require.NoError(t, err)
	assert.Equal(t, 9999, cfg.IRCPort, "repo overrides user")
	assert.Equal(t, 2222, cfg.NNTPPort, "user override preserved when repo doesn't set it")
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

func TestResolve_EnvOverridesEverything(t *testing.T) {
	home := t.TempDir()
	configDir := filepath.Join(home, ".config", "honeycomb")
	require.NoError(t, os.MkdirAll(configDir, 0700))
	require.NoError(t, os.WriteFile(filepath.Join(configDir, "config.toml"), []byte(`
[substrate]
irc_port = 8888
`), 0600))

	envFunc := func(key string) string {
		if key == "HONEYCOMB_IRC_PORT" {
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
	assert.Equal(t, 5555, cfg.IRCPort, "env overrides TOML")
}
