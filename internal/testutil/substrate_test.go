package testutil

import (
	"testing"
)

func TestRequireSubstrate_DoesNotPanic(t *testing.T) {
	// RequireSubstrate should either skip (if binaries missing)
	// or succeed (if inside nix develop). Either way, no panic.
	RequireSubstrate(t)
}
