package main

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// withLintCommand swaps in a stub lintCommand for the duration of a test
// and restores the production default on cleanup. Used to exercise the
// status-mapping branches of preLintReview without requiring a real
// golangci-lint binary or caring about which PATH the test host has.
func withLintCommand(t *testing.T, stub func(ctx context.Context) *exec.Cmd) {
	t.Helper()
	prev := lintCommand
	lintCommand = stub
	t.Cleanup(func() { lintCommand = prev })
}

// withLintTimeout shrinks the package-level lint timeout for tests that
// need to exercise the deadline-exceeded path without a two-minute wait.
func withLintTimeout(t *testing.T, d time.Duration) {
	t.Helper()
	prev := lintTimeout
	lintTimeout = d
	t.Cleanup(func() { lintTimeout = prev })
}

// withLintOutputCap shrinks the output cap so truncation tests can use
// small fixtures.
func withLintOutputCap(t *testing.T, cap int) {
	t.Helper()
	prev := lintOutputCap
	lintOutputCap = cap
	t.Cleanup(func() { lintOutputCap = prev })
}

// writeGoMod drops a minimal go.mod into dir. preLintReview only cares
// that the file exists; its contents are irrelevant because the linter
// invocation is stubbed out.
func writeGoMod(t *testing.T, dir string) {
	t.Helper()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "go.mod"), []byte("module test\n\ngo 1.26\n"), 0o644))
}

// shCommand returns an exec.Cmd running a /bin/sh -c script. Used by the
// lint-command stub to simulate golangci-lint's observable behavior:
// exit code (distinguishing pass from fail) and stdout+stderr output.
//
// Matches the pattern used elsewhere in cmd/hc's test suite
// (installFakeGemini in agent_verbose_test.go): these stubs are
// POSIX-only and tests that rely on them must skip on Windows rather
// than fail. Any caller of this helper must first call
// skipIfNoPOSIXShell(t) so the suite stays green on Windows runners.
func shCommand(ctx context.Context, script string) *exec.Cmd {
	return exec.CommandContext(ctx, "/bin/sh", "-c", script)
}

// skipIfNoPOSIXShell marks the current test as skipped on Windows, where
// /bin/sh is not available. Tests that drive preLintReview through a
// shell-based stub (anything via shCommand) must call this so `go test
// ./...` on a Windows runner skips them cleanly instead of failing.
func skipIfNoPOSIXShell(t *testing.T) {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("shell-script lint stub is POSIX-only; Windows doesn't ship /bin/sh")
	}
}

func TestPreLintReview_NoGoMod_ReturnsEmpty(t *testing.T) {
	t.Chdir(t.TempDir())
	assert.Empty(t, preLintReview(context.Background()),
		"non-Go project (no go.mod) must produce no Pre-Lint Results section so the review prompt reports Status: skipped")
}

func TestPreLintReview_CleanRun_ReportsPass(t *testing.T) {
	skipIfNoPOSIXShell(t)
	dir := t.TempDir()
	writeGoMod(t, dir)
	t.Chdir(dir)
	withLintCommand(t, func(ctx context.Context) *exec.Cmd { return shCommand(ctx, "exit 0") })

	section := preLintReview(context.Background())

	assert.Contains(t, section, "## Pre-Lint Results")
	assert.Contains(t, section, "- Status: pass")
	assert.Contains(t, section, "No issues.",
		"empty output on a clean lint run must be rendered as 'No issues.' in findings")
}

func TestPreLintReview_Findings_ReportsFail(t *testing.T) {
	skipIfNoPOSIXShell(t)
	dir := t.TempDir()
	writeGoMod(t, dir)
	t.Chdir(dir)
	// golangci-lint exits non-zero when it has findings. Mirror that so
	// preLintReview sees an *exec.ExitError with findings on stdout.
	withLintCommand(t, func(ctx context.Context) *exec.Cmd {
		return shCommand(ctx, `printf "file.go:10:5: error: something bad (govet)\n"; exit 1`)
	})

	section := preLintReview(context.Background())

	assert.Contains(t, section, "- Status: fail")
	assert.Contains(t, section, "file.go:10:5: error: something bad (govet)",
		"lint findings must appear verbatim in the Pre-Lint Results section")
}

func TestPreLintReview_BinaryMissing_ReportsUnavailable(t *testing.T) {
	dir := t.TempDir()
	writeGoMod(t, dir)
	t.Chdir(dir)
	// A binary that definitely isn't on PATH. exec.CommandContext's Start
	// path returns a *PathError, not an *exec.ExitError — that's the
	// signal preLintReview uses to classify this as "unavailable" rather
	// than a lint failure.
	withLintCommand(t, func(ctx context.Context) *exec.Cmd {
		return exec.CommandContext(ctx, "/nonexistent/definitely/not/a/binary")
	})

	section := preLintReview(context.Background())

	assert.Contains(t, section, "- Status: unavailable",
		"exec errors (missing binary) must be classified differently from a lint failure so operators can tell them apart")
	assert.Contains(t, section, "failed to invoke golangci-lint")
}

func TestPreLintReview_Timeout_ReportsTimeout(t *testing.T) {
	skipIfNoPOSIXShell(t)
	dir := t.TempDir()
	writeGoMod(t, dir)
	t.Chdir(dir)
	// Shrink the deadline so the test completes in milliseconds instead
	// of the production two-minute cap.
	withLintTimeout(t, 100*time.Millisecond)
	withLintCommand(t, func(ctx context.Context) *exec.Cmd {
		return shCommand(ctx, "sleep 5")
	})

	section := preLintReview(context.Background())

	assert.Contains(t, section, "- Status: timeout",
		"hitting lintTimeout must be reported as timeout, not unavailable — they're distinct operational failure modes")
	assert.Contains(t, section, "exceeded")
}

func TestPreLintReview_LargeOutput_Truncated(t *testing.T) {
	skipIfNoPOSIXShell(t)
	dir := t.TempDir()
	writeGoMod(t, dir)
	t.Chdir(dir)
	// Shrink the cap to a size we can exceed in a single printf call
	// without relying on real golangci-lint output.
	withLintOutputCap(t, 64)
	withLintCommand(t, func(ctx context.Context) *exec.Cmd {
		// Emit 512 bytes of output so the 64-byte cap definitely fires.
		// Exit 0 so we land in the "pass" branch — the cap should still
		// apply regardless of status.
		return shCommand(ctx, `printf %s "`+strings.Repeat("x", 512)+`"; exit 0`)
	})

	section := preLintReview(context.Background())

	assert.Contains(t, section, "truncated: lint output exceeded 64 bytes",
		"output beyond the cap must be replaced with a visible marker so reviewers know the section is partial")
	// The rendered section wraps findings in a fenced block plus framing,
	// so it's a few hundred bytes — but orders-of-magnitude smaller than
	// the 512-byte raw input.
	assert.Less(t, len(section), 512,
		"the whole Pre-Lint section must stay well under the raw input size once truncation has fired")
}

func TestPreLintReview_ParentCanceled_ReportsCanceled(t *testing.T) {
	skipIfNoPOSIXShell(t)
	dir := t.TempDir()
	writeGoMod(t, dir)
	t.Chdir(dir)
	withLintCommand(t, func(ctx context.Context) *exec.Cmd {
		return shCommand(ctx, "sleep 5")
	})

	ctx, cancel := context.WithCancel(context.Background())
	// Cancel on a short timer so the long-running stub is interrupted
	// before lintTimeout would fire.
	time.AfterFunc(50*time.Millisecond, cancel)
	defer cancel()

	section := preLintReview(ctx)

	assert.Contains(t, section, "- Status: canceled",
		"parent-context cancellation must be reported distinctly from a timeout — they mean different things (stage aborted vs hit the 2-min cap)")
}

func TestTruncateLintOutput(t *testing.T) {
	tests := []struct {
		name          string
		input         string
		cap           int
		wantPrefix    string
		wantTruncated bool
	}{
		{
			name:          "under cap passes through unchanged",
			input:         "line1\nline2\n",
			cap:           1024,
			wantPrefix:    "line1\nline2\n",
			wantTruncated: false,
		},
		{
			name:          "at cap passes through unchanged",
			input:         "abcdef",
			cap:           6,
			wantPrefix:    "abcdef",
			wantTruncated: false,
		},
		{
			name:          "over cap gets truncated with marker",
			input:         strings.Repeat("x", 200),
			cap:           50,
			wantPrefix:    strings.Repeat("x", 50),
			wantTruncated: true,
		},
		{
			name:          "non-positive cap disables truncation",
			input:         strings.Repeat("y", 500),
			cap:           0,
			wantPrefix:    strings.Repeat("y", 500),
			wantTruncated: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := truncateLintOutput([]byte(tt.input), tt.cap)
			assert.True(t, strings.HasPrefix(got, tt.wantPrefix),
				"truncated output must begin with the first cap bytes of input")
			if tt.wantTruncated {
				assert.Contains(t, got, "truncated: lint output exceeded",
					"truncation marker must name the cap so reviewers understand output is partial")
			} else {
				assert.NotContains(t, got, "truncated:",
					"output under cap must not carry a spurious truncation marker")
			}
		})
	}
}
