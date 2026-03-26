package substrate

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDoltServer_GenerateConfig(t *testing.T) {
	tests := []struct {
		name     string
		cfg      Config
		contains []string
	}{
		{
			name: "default config",
			cfg: Config{
				DataDir:  "/tmp/test-honeycomb",
				DoltPort: 3307,
			},
			contains: []string{
				"host: 127.0.0.1",
				"port: 3307",
			},
		},
		{
			name: "custom port",
			cfg: Config{
				DataDir:  "/tmp/test-honeycomb",
				DoltPort: 3400,
			},
			contains: []string{
				"port: 3400",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d := &DoltServer{cfg: tt.cfg}
			content, err := d.generateConfig()
			require.NoError(t, err)
			for _, s := range tt.contains {
				assert.Contains(t, content, s)
			}
		})
	}
}

func TestDoltServer_NeedsInit(t *testing.T) {
	tmpDir := t.TempDir()
	dataDir := filepath.Join(tmpDir, "dolt", "data")
	require.NoError(t, os.MkdirAll(dataDir, 0700))

	d := &DoltServer{cfg: Config{DataDir: tmpDir}}

	// No .dolt directory — needs init
	assert.True(t, d.needsInit())

	// Create .dolt directory — no longer needs init
	require.NoError(t, os.MkdirAll(filepath.Join(dataDir, ".dolt"), 0700))
	assert.False(t, d.needsInit())
}
