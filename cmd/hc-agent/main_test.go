package main

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/theappiary/honeycomb/internal/config"
)

func TestConfigResolvesSubstratePorts(t *testing.T) {
	cfg, err := config.Resolve()
	require.NoError(t, err)
	assert.Equal(t, 1119, cfg.NNTPPort, "default NNTP port")
	assert.Equal(t, 6667, cfg.IRCPort, "default IRC port")
}
