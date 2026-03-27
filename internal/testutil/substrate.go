package testutil

import (
	"os/exec"
	"testing"
)

// RequireSubstrate skips the test if substrate binaries (ngircd, leafnode,
// dolt) are not available on PATH. Call at the top of integration tests
// that need live services.
func RequireSubstrate(t *testing.T) {
	t.Helper()
	for _, bin := range []string{"ngircd", "leafnode", "dolt"} {
		if _, err := exec.LookPath(bin); err != nil {
			t.Skipf("substrate binary %q not found in PATH; run inside nix develop", bin)
		}
	}
}
