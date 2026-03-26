package substrate

import (
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLeafnode_GenerateConfig(t *testing.T) {
	tests := []struct {
		name     string
		cfg      Config
		contains []string
	}{
		{
			name: "default config",
			cfg: Config{
				DataDir:  "/tmp/test-honeycomb",
				NNTPPort: 1119,
				User:     "testuser",
			},
			contains: []string{
				"hostname = honeycomb.local",
				"expire = 365",
				"run_as_user = testuser",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			l := &Leafnode{cfg: tt.cfg}
			content, err := l.generateConfig()
			require.NoError(t, err)
			for _, s := range tt.contains {
				assert.Contains(t, content, s)
			}
		})
	}
}

func TestLeafnode_WriteConfig(t *testing.T) {
	tmpDir := t.TempDir()
	cfg := Config{
		DataDir:  tmpDir,
		NNTPPort: 1119,
	}
	require.NoError(t, os.MkdirAll(tmpDir+"/leafnode", 0700))

	l := &Leafnode{cfg: cfg}
	path, err := l.writeConfig()
	require.NoError(t, err)

	data, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Contains(t, string(data), "honeycomb.local")
}
