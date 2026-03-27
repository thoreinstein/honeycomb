package substrate

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/theappiary/honeycomb/internal/config"
)

func TestDoltServer_GenerateConfig(t *testing.T) {
	d := &DoltServer{cfg: &config.Config{DoltPort: 3307}}

	content, err := d.generateConfig()
	require.NoError(t, err)

	assert.Contains(t, content, "port: 3307")
	assert.Contains(t, content, "host: 127.0.0.1")
}

func TestDoltServer_WriteConfig(t *testing.T) {
	dir := t.TempDir()
	cfg := &config.Config{DataDir: dir}
	require.NoError(t, cfg.EnsureDataDirs()) // creates dolt subdir

	d := &DoltServer{cfg: cfg}
	path, err := d.writeConfig()
	require.NoError(t, err)
	assert.Contains(t, path, "config.yaml")
}

func TestDoltServer_DataDir(t *testing.T) {
	d := &DoltServer{cfg: &config.Config{DataDir: "/data"}}
	assert.Equal(t, "/data/dolt/data", d.dataDir())
}

func TestDoltServer_NeedsInit(t *testing.T) {
	dir := t.TempDir()
	cfg := &config.Config{DataDir: dir}
	require.NoError(t, cfg.EnsureDataDirs())

	d := &DoltServer{cfg: cfg}

	// No .dolt directory — needs init.
	assert.True(t, d.needsInit())

	// Create .dolt directory — no longer needs init.
	require.NoError(t, os.MkdirAll(filepath.Join(d.dataDir(), ".dolt"), 0700))
	assert.False(t, d.needsInit())
}

func TestDoltServer_StartFailsWithoutBinary(t *testing.T) {
	d := &DoltServer{cfg: &config.Config{DoltBin: ""}}
	err := d.Start(t.Context())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "binary not found")
}
