package substrate

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/theappiary/honeycomb/internal/config"
)

func TestNGIRCd_GenerateConfig(t *testing.T) {
	n := &NGIRCd{cfg: &config.Config{
		IRCPort: 6667,
		User:    "testuser",
		Group:   "testgroup",
		DataDir: "/tmp/test",
	}}

	content, err := n.generateConfig()
	require.NoError(t, err)

	assert.Contains(t, content, "Ports = 6667")
	assert.Contains(t, content, "ServerUID = testuser")
	assert.Contains(t, content, "ServerGID = testgroup")
	assert.Contains(t, content, "PidFile = /tmp/test/ngircd.pid")
	assert.Contains(t, content, "Listen = 127.0.0.1")
}

func TestNGIRCd_WriteConfig(t *testing.T) {
	dir := t.TempDir()
	n := &NGIRCd{cfg: &config.Config{
		DataDir: dir,
		IRCPort: 7777,
		User:    "u",
		Group:   "g",
	}}

	path, err := n.writeConfig()
	require.NoError(t, err)
	assert.True(t, strings.HasSuffix(path, "ngircd.conf"))
}

func TestNGIRCd_StartFailsWithoutBinary(t *testing.T) {
	n := &NGIRCd{cfg: &config.Config{NGIRCdBin: ""}}
	err := n.Start(t.Context())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "binary not found")
}
