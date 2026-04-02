package main

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestEnvOrDefault(t *testing.T) {
	t.Setenv("TEST_KEY", "value")
	assert.Equal(t, "value", envOrDefault("TEST_KEY", "fallback"))
	assert.Equal(t, "fallback", envOrDefault("MISSING_KEY", "fallback"))
}
