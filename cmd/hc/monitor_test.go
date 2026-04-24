package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/theappiary/honeycomb/internal/config"
	"github.com/theappiary/honeycomb/internal/protocol"
)

// TestCmdRunClient_DaemonNotRunning pins the operator-friendly error
// shape when `hc run` is invoked without `hc up` first. The message
// must name the alternate path so an operator doesn't have to
// guess — the daemon-not-running failure is the most common first-
// run pitfall in the client/server split, and a generic "not
// running" error would send them digging through source.
//
// Exercises the testable core (cmdRunClientWithConfig) directly so
// the test can pin the DataDir at a hermetic temp directory without
// relying on env-var plumbing into config.Resolve.
func TestCmdRunClient_DaemonNotRunning(t *testing.T) {
	cfg := &config.Config{
		DataDir:  t.TempDir(),
		NNTPPort: 11900,
	}

	err := cmdRunClientWithConfig(t.Context(), cfg, "hc-123")
	require.Error(t, err, "missing daemon must surface as an error")
	msg := err.Error()
	assert.Contains(t, msg, "daemon is not running",
		"error must name the daemon so operators know what to start")
	assert.Contains(t, msg, "hc up",
		"error must tell the operator how to start the daemon")
	assert.Contains(t, msg, "--foreground",
		"error must point operators at the legacy in-process path")
}

// TestBuildRunRequestBody pins the wire format of the request body.
// An operator opening the article in the spool sees a self-
// describing block without having to decode the custom headers first.
func TestBuildRunRequestBody(t *testing.T) {
	body := buildRunRequestBody("hc-42", "client-abc123")
	assert.Contains(t, body, "Ticket: hc-42")
	assert.Contains(t, body, "Client-Run-ID: client-abc123")
	assert.Contains(t, body, "Requested-By: hc run")
}

// TestResolveRepoName_PrefersRepoRoot verifies the fallback chain:
// cfg.RepoRoot's basename wins over the working directory because
// config.Resolve sets it explicitly when a .honeycomb/ was discovered,
// and that is the same basename the daemon uses for newsgroup
// derivation.
func TestResolveRepoName_PrefersRepoRoot(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "myrepo")
	require.NoError(t, os.MkdirAll(dir, 0o755))
	got := resolveRepoName(&config.Config{RepoRoot: dir})
	assert.Equal(t, "myrepo", got)
}

// TestResolveRepoName_FallsBackToCwd exercises the second branch: no
// RepoRoot set (greenfield invocation without a config file), so the
// helper uses the working directory's basename. An empty return here
// would ripple into validateRepoName rejecting the name.
func TestResolveRepoName_FallsBackToCwd(t *testing.T) {
	got := resolveRepoName(&config.Config{})
	assert.NotEmpty(t, got, "must fall back to some non-empty name")
}

// TestCmdRunClient_FormatsValidArticle is an indirect round-trip: we
// reconstruct the exact article cmdRunClient would post and feed it
// through FormatArticle/ParseArticle to prove the ControlPoller's
// qualifies() gate will accept it.
func TestCmdRunClient_FormatsValidArticle(t *testing.T) {
	body := buildRunRequestBody("hc-99", "client-deadbeef")
	article := protocol.Article{
		From:        "hc@honeycomb.local",
		Newsgroups:  protocol.ControlNewsgroup("myrepo"),
		Subject:     "run_request: hc-99",
		MessageID:   "<test@honeycomb.local>",
		Date:        "Wed, 26 Mar 2026 14:30:00 -0500",
		Stage:       protocol.StageControl,
		RunID:       "client-deadbeef",
		TicketID:    "hc-99",
		Status:      protocol.StatusSubmitted,
		Repo:        "myrepo",
		ControlKind: protocol.ControlKindRunRequest,
		Body:        body,
	}
	raw, err := protocol.FormatArticle(article)
	require.NoError(t, err, "cmdRunClient's article shape must format cleanly")

	parsed, err := protocol.ParseArticle(raw)
	require.NoError(t, err)
	assert.Equal(t, protocol.StageControl, parsed.Stage)
	assert.Equal(t, protocol.StatusSubmitted, parsed.Status)
	assert.Equal(t, protocol.ControlKindRunRequest, parsed.ControlKind)
	assert.Equal(t, "hc-99", parsed.TicketID)
	assert.Contains(t, parsed.Body, "Client-Run-ID: client-deadbeef")
}
