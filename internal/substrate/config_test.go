package substrate

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDefaultConfig_Ports(t *testing.T) {
	cfg, err := DefaultConfig()
	require.NoError(t, err)

	assert.Equal(t, 6667, cfg.IRCPort)
	assert.Equal(t, 1119, cfg.NNTPPort)
	assert.Equal(t, 3307, cfg.DoltPort)
}

func TestDefaultConfig_PortOverrides(t *testing.T) {
	tests := []struct {
		name   string
		envVar string
		envVal string
		check  func(Config) int
		want   int
	}{
		{"IRC port override", "HONEYCOMB_IRC_PORT", "7000", func(c Config) int { return c.IRCPort }, 7000},
		{"NNTP port override", "HONEYCOMB_NNTP_PORT", "1199", func(c Config) int { return c.NNTPPort }, 1199},
		{"Dolt port override", "HONEYCOMB_DOLT_PORT", "3308", func(c Config) int { return c.DoltPort }, 3308},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(tt.envVar, tt.envVal)
			cfg, err := DefaultConfig()
			require.NoError(t, err)
			assert.Equal(t, tt.want, tt.check(cfg))
		})
	}
}

func TestDefaultConfig_InvalidPort(t *testing.T) {
	t.Setenv("HONEYCOMB_IRC_PORT", "not-a-number")
	_, err := DefaultConfig()
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "HONEYCOMB_IRC_PORT")
}

func TestDefaultConfig_DataDir(t *testing.T) {
	cfg, err := DefaultConfig()
	require.NoError(t, err)

	home, err := os.UserHomeDir()
	require.NoError(t, err)
	assert.Equal(t, filepath.Join(home, ".honeycomb"), cfg.DataDir)
}

func TestDefaultConfig_BinaryOverride(t *testing.T) {
	t.Setenv("HONEYCOMB_NGIRCD_BIN", "/custom/path/ngircd")
	cfg, err := DefaultConfig()
	require.NoError(t, err)
	assert.Equal(t, "/custom/path/ngircd", cfg.NGIRCdBin)
}

func TestDefaultConfig_UserGroup(t *testing.T) {
	cfg, err := DefaultConfig()
	require.NoError(t, err)

	assert.NotEmpty(t, cfg.User, "User should be set from os/user")
	assert.NotEmpty(t, cfg.Group, "Group should be set from os/user")
}

func TestEnsureDataDirs(t *testing.T) {
	tmpDir := t.TempDir()
	cfg := Config{DataDir: tmpDir}

	err := cfg.EnsureDataDirs()
	require.NoError(t, err)

	for _, sub := range []string{
		"leafnode",
		filepath.Join("leafnode", "spool"),
		filepath.Join("dolt", "data"),
	} {
		info, err := os.Stat(filepath.Join(tmpDir, sub))
		require.NoError(t, err, "expected directory %s to exist", sub)
		assert.True(t, info.IsDir())
	}
}
