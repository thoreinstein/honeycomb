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

// RequireSubstrate skips the test if any substrate binary (ngircd,
// leafnode, dolt) is unavailable. Checks both PATH and HONEYCOMB_*_BIN
// env var overrides. Call at the top of integration tests that need
// all three services.
func RequireSubstrate(t *testing.T) {
	t.Helper()
	RequireDolt(t)
	RequireNGIRCd(t)
	RequireLeafnode(t)
}

// RequireDolt skips the test if the dolt binary is unavailable.
func RequireDolt(t *testing.T) {
	t.Helper()
	if !binAvailable("dolt", "HONEYCOMB_DOLT_BIN") {
		t.Skipf("dolt not available; set HONEYCOMB_DOLT_BIN or run inside nix develop")
	}
}

// RequireNGIRCd skips the test if the ngircd binary is unavailable.
func RequireNGIRCd(t *testing.T) {
	t.Helper()
	if !binAvailable("ngircd", "HONEYCOMB_NGIRCD_BIN") {
		t.Skipf("ngircd not available; set HONEYCOMB_NGIRCD_BIN or run inside nix develop")
	}
}

// RequireLeafnode skips the test if the leafnode binary is unavailable.
func RequireLeafnode(t *testing.T) {
	t.Helper()
	if !binAvailable("leafnode", "HONEYCOMB_LEAFNODE_BIN") {
		t.Skipf("leafnode not available; set HONEYCOMB_LEAFNODE_BIN or run inside nix develop")
	}
}
