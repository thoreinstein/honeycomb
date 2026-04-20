package server

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/theappiary/honeycomb/internal/nntp"
)

// TestIntegration_ClientRoundTrip verifies that the embedded server is
// wire-compatible with the existing nntp.Client. POST → GROUP →
// ARTICLE-by-id → XHDR should all succeed in a single session.
func TestIntegration_ClientRoundTrip(t *testing.T) {
	srv := newServer(t)
	const group = "honeycomb.integration.pipeline.refine"
	require.NoError(t, srv.EnsureNewsgroups([]string{group}))

	const msgID = "<integration-1@honeycomb.local>"
	article := string(buildArticle(msgID, group, "integration body"))

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	c, err := nntp.DialContext(ctx, srv.Addr())
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })

	require.NoError(t, c.Post(article))

	require.NoError(t, c.Group(group))

	got, err := c.ArticleByID(msgID)
	require.NoError(t, err)
	assert.Contains(t, got, "Message-ID: "+msgID)
	assert.Contains(t, got, "integration body")

	entries, err := c.XHDR("X-Test-Run", "1-")
	require.NoError(t, err)
	require.Len(t, entries, 1)
	assert.Equal(t, 1, entries[0].ArticleNum)
	assert.Equal(t, msgID, entries[0].Value)
}

// TestIntegration_ReindexAfterRestart ensures articles posted before a
// stop/start cycle are still retrievable afterwards — the index must
// be rebuilt from the spool on startup.
func TestIntegration_ReindexAfterRestart(t *testing.T) {
	dir := t.TempDir()

	srv := New(Options{SpoolRoot: dir, Addr: "127.0.0.1:0"})
	require.NoError(t, srv.Start(t.Context()))

	const group = "honeycomb.integration.pipeline.refine"
	require.NoError(t, srv.EnsureNewsgroups([]string{group}))

	const msgID = "<reboot-1@honeycomb.local>"
	article := string(buildArticle(msgID, group, "persist"))

	c, err := nntp.Dial(srv.Addr())
	require.NoError(t, err)
	require.NoError(t, c.Post(article))
	require.NoError(t, c.Close())

	require.NoError(t, srv.Stop())

	// Start a fresh server on the same spool and confirm the article is
	// visible after reindex.
	srv2 := New(Options{SpoolRoot: dir, Addr: "127.0.0.1:0"})
	require.NoError(t, srv2.Start(t.Context()))
	t.Cleanup(func() { _ = srv2.Stop() })

	c2, err := nntp.Dial(srv2.Addr())
	require.NoError(t, err)
	t.Cleanup(func() { _ = c2.Close() })

	got, err := c2.ArticleByID(msgID)
	require.NoError(t, err)
	assert.Contains(t, got, "persist")
}
