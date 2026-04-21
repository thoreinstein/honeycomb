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

	assert.Equal(t, 1119, cfg.NNTPPort)
	assert.Equal(t, 3307, cfg.DoltPort)
	assert.NotEmpty(t, cfg.User)
	assert.Contains(t, cfg.DataDir, ".honeycomb")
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
}
