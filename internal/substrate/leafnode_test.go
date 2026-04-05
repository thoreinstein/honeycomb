package substrate

import (
	"os"
	"path/filepath"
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

func TestLeafnode_EnsureNewsgroups(t *testing.T) {
	dir := t.TempDir()
	cfg := &config.Config{DataDir: dir}
	require.NoError(t, cfg.EnsureDataDirs())

	l := &Leafnode{cfg: cfg}
	groups := []string{
		"honeycomb.myapp.pipeline.refine",
		"honeycomb.myapp.pipeline.analyze",
		"honeycomb.myapp.knowledge",
	}

	require.NoError(t, l.EnsureNewsgroups(groups))

	// Verify groupinfo file content.
	data, err := os.ReadFile(filepath.Join(l.spoolDir(), "leaf.node", "groupinfo"))
	require.NoError(t, err)

	content := string(data)
	assert.Contains(t, content, "#A 3\n")
	assert.Contains(t, content, "honeycomb.myapp.pipeline.refine\ty\t0\t1\t0\t-x-\n")
	assert.Contains(t, content, "honeycomb.myapp.pipeline.analyze\ty\t0\t1\t0\t-x-\n")
	assert.Contains(t, content, "honeycomb.myapp.knowledge\ty\t0\t1\t0\t-x-\n")

	// Verify spool directories exist.
	for _, g := range groups {
		spoolPath := filepath.Join(l.spoolDir(), filepath.FromSlash(dotToSlash(g)))
		_, err := os.Stat(spoolPath)
		assert.NoError(t, err, "spool dir should exist for %s", g)
	}
}

func TestLeafnode_EnsureNewsgroups_EmptyInput(t *testing.T) {
	dir := t.TempDir()
	cfg := &config.Config{DataDir: dir}
	require.NoError(t, cfg.EnsureDataDirs())

	l := &Leafnode{cfg: cfg}
	require.NoError(t, l.EnsureNewsgroups(nil))

	data, err := os.ReadFile(filepath.Join(l.spoolDir(), "leaf.node", "groupinfo"))
	require.NoError(t, err)
	assert.Equal(t, "#A 0\n", string(data))
}

func TestLeafnode_EnsureNewsgroups_Idempotent(t *testing.T) {
	dir := t.TempDir()
	cfg := &config.Config{DataDir: dir}
	require.NoError(t, cfg.EnsureDataDirs())

	l := &Leafnode{cfg: cfg}
	groups := []string{"honeycomb.test.pipeline.refine"}

	require.NoError(t, l.EnsureNewsgroups(groups))
	require.NoError(t, l.EnsureNewsgroups(groups))

	data, err := os.ReadFile(filepath.Join(l.spoolDir(), "leaf.node", "groupinfo"))
	require.NoError(t, err)
	assert.Equal(t, "#A 1\nhoneycomb.test.pipeline.refine\ty\t0\t1\t0\t-x-\n", string(data))
}

func TestDotToSlash(t *testing.T) {
	tests := []struct {
		input string
		want  string
	}{
		{"honeycomb.myapp.pipeline.refine", "honeycomb/myapp/pipeline/refine"},
		{"simple", "simple"},
		{"a.b", "a/b"},
		{"", ""},
	}
	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			assert.Equal(t, tt.want, dotToSlash(tt.input))
		})
	}
}
