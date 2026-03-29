package substrate

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/theappiary/honeycomb/internal/config"
)

func TestNewManager(t *testing.T) {
	cfg := &config.Config{
		DataDir:     "/tmp/test-honeycomb",
		IRCPort:     6667,
		NNTPPort:    1119,
		DoltPort:    3307,
		User:        "testuser",
		Group:       "testgroup",
		NGIRCdBin:   "/usr/bin/ngircd",
		LeafnodeBin: "/usr/bin/leafnode",
		DoltBin:     "/usr/bin/dolt",
	}

	mgr := NewManager(cfg)

	assert.NotNil(t, mgr)
	assert.False(t, mgr.running)
	assert.NotNil(t, mgr.ngircd)
	assert.NotNil(t, mgr.leafnode)
	assert.NotNil(t, mgr.dolt)
}

func TestManager_DownWithoutUp(t *testing.T) {
	cfg := &config.Config{DataDir: t.TempDir()}
	mgr := NewManager(cfg)

	err := mgr.Down(context.Background())
	assert.NoError(t, err)
}
