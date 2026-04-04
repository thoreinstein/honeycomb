package main

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestMainUsage(t *testing.T) {
	// Verify the constants are set to standard ports.
	assert.Equal(t, "localhost:119", nntpAddr)
	assert.Equal(t, "localhost:6667", ircAddr)
}
