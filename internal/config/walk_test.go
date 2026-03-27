package config

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFindRepoConfig_InCurrentDir(t *testing.T) {
	dir := t.TempDir()
	hcDir := filepath.Join(dir, ".honeycomb")
	require.NoError(t, os.MkdirAll(hcDir, 0700))
	configPath := filepath.Join(hcDir, "config.toml")
	require.NoError(t, os.WriteFile(configPath, []byte("[substrate]"), 0600))

	got := findRepoConfig(dir)
	assert.Equal(t, configPath, got)
}

func TestFindRepoConfig_InParentDir(t *testing.T) {
	root := t.TempDir()
	child := filepath.Join(root, "sub", "dir")
	require.NoError(t, os.MkdirAll(child, 0700))

	hcDir := filepath.Join(root, ".honeycomb")
	require.NoError(t, os.MkdirAll(hcDir, 0700))
	configPath := filepath.Join(hcDir, "config.toml")
	require.NoError(t, os.WriteFile(configPath, []byte("[substrate]"), 0600))

	got := findRepoConfig(child)
	assert.Equal(t, configPath, got)
}

func TestFindRepoConfig_ClosestWins(t *testing.T) {
	root := t.TempDir()
	child := filepath.Join(root, "sub")
	require.NoError(t, os.MkdirAll(child, 0700))

	rootHC := filepath.Join(root, ".honeycomb")
	require.NoError(t, os.MkdirAll(rootHC, 0700))
	require.NoError(t, os.WriteFile(filepath.Join(rootHC, "config.toml"), []byte("[substrate]"), 0600))

	childHC := filepath.Join(child, ".honeycomb")
	require.NoError(t, os.MkdirAll(childHC, 0700))
	childConfig := filepath.Join(childHC, "config.toml")
	require.NoError(t, os.WriteFile(childConfig, []byte("[substrate]"), 0600))

	got := findRepoConfig(child)
	assert.Equal(t, childConfig, got)
}

func TestFindRepoConfig_NotFound(t *testing.T) {
	dir := t.TempDir()
	got := findRepoConfig(dir)
	assert.Empty(t, got)
}
