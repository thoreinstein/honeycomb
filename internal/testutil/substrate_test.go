package testutil

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestRequireSubstrate_DoesNotPanic(t *testing.T) {
	// RequireSubstrate should either skip (if binaries missing)
	// or succeed (if inside nix develop). Either way, no panic.
	RequireSubstrate(t)
}

func TestBinAvailable_EnvOverride(t *testing.T) {
	// Point env var at a file that exists (the test binary itself).
	t.Setenv("TEST_BIN_OVERRIDE", "/bin/sh")
	assert.True(t, binAvailable("nonexistent-xyz", "TEST_BIN_OVERRIDE"))
}

func TestBinAvailable_EnvOverride_BadPath(t *testing.T) {
	t.Setenv("TEST_BIN_OVERRIDE", "/no/such/path")
	assert.False(t, binAvailable("nonexistent-xyz", "TEST_BIN_OVERRIDE"))
}

func TestBinAvailable_NotFound(t *testing.T) {
	assert.False(t, binAvailable("definitely-not-a-real-binary-xyz", "UNSET_VAR_XYZ"))
}
