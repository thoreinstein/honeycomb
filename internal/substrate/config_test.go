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
	dir := t.TempDir()
	cfg := Config{DataDir: dir}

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
	cfg := Config{DataDir: dir}

	require.NoError(t, cfg.EnsureDataDirs())
	require.NoError(t, cfg.EnsureDataDirs()) // second call should not error
}

func TestEnvPort(t *testing.T) {
	tests := []struct {
		name    string
		value   string
		want    int
		wantErr string
	}{
		{name: "unset", value: "", want: 9999},
		{name: "valid", value: "8080", want: 8080},
		{name: "not a number", value: "abc", wantErr: "invalid port"},
		{name: "zero", value: "0", wantErr: "out of range"},
		{name: "negative", value: "-1", wantErr: "out of range"},
		{name: "too high", value: "65536", wantErr: "out of range"},
		{name: "max valid", value: "65535", want: 65535},
		{name: "min valid", value: "1", want: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			key := "TEST_ENVPORT_" + tt.name
			if tt.value != "" {
				t.Setenv(key, tt.value)
			}

			dst := 9999
			err := envPort(key, &dst)

			if tt.wantErr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErr)
			} else {
				require.NoError(t, err)
				assert.Equal(t, tt.want, dst)
			}
		})
	}
}

func TestResolveBin(t *testing.T) {
	t.Run("env var override", func(t *testing.T) {
		t.Setenv("TEST_BIN_PATH", "/custom/path/bin")
		got := resolveBin("nonexistent-binary", "TEST_BIN_PATH")
		assert.Equal(t, "/custom/path/bin", got)
	})

	t.Run("not found", func(t *testing.T) {
		t.Setenv("TEST_BIN_EMPTY", "")
		got := resolveBin("definitely-not-a-real-binary-xyz", "TEST_BIN_EMPTY")
		assert.Empty(t, got)
	})

	t.Run("found on PATH", func(t *testing.T) {
		// "go" should always be on PATH in this environment
		got := resolveBin("go", "TEST_BIN_GO_UNUSED")
		assert.NotEmpty(t, got)
	})
}
