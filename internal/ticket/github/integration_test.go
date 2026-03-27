//go:build integration

package github

import (
	"os/exec"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func requireGH(t *testing.T) {
	t.Helper()
	if _, err := exec.LookPath("gh"); err != nil {
		t.Skip("gh CLI not found on PATH")
	}
	// Verify gh is authenticated.
	out, err := exec.Command("gh", "auth", "status").CombinedOutput()
	if err != nil {
		t.Skipf("gh not authenticated: %s", out)
	}
}

func TestIntegration_List(t *testing.T) {
	requireGH(t)

	// Use a well-known public repo that has issues.
	c := NewClient("cli/cli")
	issues, err := c.List(t.Context(), StatusOpen)
	require.NoError(t, err)

	// cli/cli always has open issues.
	assert.NotEmpty(t, issues)
	assert.NotEmpty(t, issues[0].ID)
	assert.NotEmpty(t, issues[0].Title)
	assert.Equal(t, StatusOpen, issues[0].Status)
}

func TestIntegration_Get(t *testing.T) {
	requireGH(t)

	// Issue #1 on cli/cli should always exist.
	c := NewClient("cli/cli")
	issue, err := c.Get(t.Context(), "1")
	require.NoError(t, err)

	assert.Equal(t, "1", issue.ID)
	assert.NotEmpty(t, issue.Title)
}
