package substrate

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/theappiary/honeycomb/internal/config"
)

func TestLeafnode_GenerateConfig(t *testing.T) {
	l := &Leafnode{cfg: &config.Config{User: "testuser"}}

	content, err := l.generateConfig()
	require.NoError(t, err)

	assert.Contains(t, content, "hostname = honeycomb.local")
	assert.Contains(t, content, "run_as_user = testuser")
}

func TestLeafnode_WriteConfig(t *testing.T) {
	dir := t.TempDir()
	cfg := &config.Config{DataDir: dir, User: "u"}
	require.NoError(t, cfg.EnsureDataDirs()) // creates leafnode subdir

	l := &Leafnode{cfg: cfg}
	path, err := l.writeConfig()
	require.NoError(t, err)
	assert.True(t, strings.HasSuffix(path, "config"))
}

func TestLeafnode_SpoolDir(t *testing.T) {
	l := &Leafnode{cfg: &config.Config{DataDir: "/data"}}
	assert.Equal(t, "/data/leafnode/spool", l.spoolDir())
}

func TestLeafnode_StartFailsWithoutBinary(t *testing.T) {
	l := &Leafnode{cfg: &config.Config{LeafnodeBin: ""}}
	err := l.Start(t.Context())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "binary not found")
}
