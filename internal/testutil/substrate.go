// Package testutil exposes lightweight helpers (skip guards, env
// checks) for honeycomb integration tests.
//
// Helpers that spin up substrate services live in the dolttest
// subpackage to avoid an import cycle with internal/substrate.
package testutil

import (
	"os"
	"os/exec"
	"testing"
)

// binAvailable returns true if the binary is on PATH or the env var
// override points to an existing file.
func binAvailable(name, envVar string) bool {
	if v := os.Getenv(envVar); v != "" {
		_, err := os.Stat(v)
		return err == nil
	}
	_, err := exec.LookPath(name)
	return err == nil
}

// RequireSubstrate skips the test if any substrate dependency (dolt)
// is unavailable. Checks both PATH and HONEYCOMB_DOLT_BIN env override.
// The NNTP server is embedded, so it has no external binary dependency;
// this helper is retained for integration tests that expect both
// services via the Manager lifecycle.
func RequireSubstrate(t *testing.T) {
	t.Helper()
	RequireDolt(t)
}

// RequireDolt skips the test if the dolt binary is unavailable.
func RequireDolt(t *testing.T) {
	t.Helper()
	if !binAvailable("dolt", "HONEYCOMB_DOLT_BIN") {
		t.Skipf("dolt not available; set HONEYCOMB_DOLT_BIN or run inside nix develop")
	}
}

// RequireNNTP is a no-op retained for symmetry. The embedded NNTP
// server has no binary to skip on; the shim keeps older test callers
// that reference a per-service guard compiling during the transition.
func RequireNNTP(t *testing.T) {
	t.Helper()
}
