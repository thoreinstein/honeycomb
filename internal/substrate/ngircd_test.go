package substrate

import (
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNGIRCd_GenerateConfig(t *testing.T) {
	tests := []struct {
		name     string
		cfg      Config
		contains []string
	}{
		{
			name: "default config",
			cfg: Config{
				DataDir: "/tmp/test-honeycomb",
				IRCPort: 6667,
				User:    "testuser",
				Group:   "testgroup",
			},
			contains: []string{
				"Name = honeycomb.local",
				"Listen = 127.0.0.1",
				"Ports = 6667",
				"ServerUID = testuser",
				"ServerGID = testgroup",
				"PidFile = /tmp/test-honeycomb/ngircd.pid",
				"PAM = no",
				"#honeycomb",
			},
		},
		{
			name: "custom port",
			cfg: Config{
				DataDir: "/tmp/test-honeycomb",
				IRCPort: 7000,
				User:    "alice",
				Group:   "staff",
			},
			contains: []string{
				"Ports = 7000",
				"ServerUID = alice",
				"ServerGID = staff",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n := &NGIRCd{cfg: tt.cfg}
			content, err := n.generateConfig()
			require.NoError(t, err)
			for _, s := range tt.contains {
				assert.Contains(t, content, s)
			}
		})
	}
}

func TestNGIRCd_WriteConfig(t *testing.T) {
	tmpDir := t.TempDir()
	cfg := Config{
		DataDir: tmpDir,
		IRCPort: 6667,
		User:    "testuser",
		Group:   "testgroup",
	}
	n := &NGIRCd{cfg: cfg}

	path, err := n.writeConfig()
	require.NoError(t, err)

	data, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Contains(t, string(data), "honeycomb.local")
}
