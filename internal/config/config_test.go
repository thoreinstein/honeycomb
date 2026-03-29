package config

import (
	"path/filepath"
	"testing"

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

	assert.Equal(t, 6667, cfg.IRCPort)
	assert.Equal(t, 1119, cfg.NNTPPort)
	assert.Equal(t, 3307, cfg.DoltPort)
	assert.NotEmpty(t, cfg.User)
	assert.NotEmpty(t, cfg.Group)
	assert.Contains(t, cfg.DataDir, ".honeycomb")
}

func TestResolve_EnvOverrides(t *testing.T) {
	envMap := map[string]string{
		"HONEYCOMB_IRC_PORT":     "7000",
		"HONEYCOMB_NNTP_PORT":    "2000",
		"HONEYCOMB_DOLT_PORT":    "4000",
		"HONEYCOMB_NGIRCD_BIN":   "/custom/ngircd",
		"HONEYCOMB_LEAFNODE_BIN": "/custom/leafnode",
		"HONEYCOMB_DOLT_BIN":     "/custom/dolt",
	}
	envFunc := func(key string) string { return envMap[key] }

	cfg, err := Resolve(
		WithHomeDir(t.TempDir()),
		WithWorkDir(t.TempDir()),
		WithEnvFunc(envFunc),
	)
	require.NoError(t, err)

	assert.Equal(t, 7000, cfg.IRCPort)
	assert.Equal(t, 2000, cfg.NNTPPort)
	assert.Equal(t, 4000, cfg.DoltPort)
	assert.Equal(t, "/custom/ngircd", cfg.NGIRCdBin)
	assert.Equal(t, "/custom/leafnode", cfg.LeafnodeBin)
	assert.Equal(t, "/custom/dolt", cfg.DoltBin)
}

func TestResolve_InvalidEnvPort(t *testing.T) {
	envFunc := func(key string) string {
		if key == "HONEYCOMB_IRC_PORT" {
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
	assert.Contains(t, err.Error(), "HONEYCOMB_IRC_PORT")
}

func TestResolve_PortOutOfRange(t *testing.T) {
	envFunc := func(key string) string {
		if key == "HONEYCOMB_IRC_PORT" {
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
		filepath.Join(dir, "leafnode", "spool", "failed.postings"),
		filepath.Join(dir, "leafnode", "spool", "interesting.groups"),
		filepath.Join(dir, "leafnode", "spool", "leaf.node"),
		filepath.Join(dir, "leafnode", "spool", "out.going"),
		filepath.Join(dir, "leafnode", "spool", "message.id"),
		filepath.Join(dir, "dolt", "data"),
	}
	for _, d := range expectedDirs {
		assert.DirExists(t, d, "expected dir %s", d)
	}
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
}
