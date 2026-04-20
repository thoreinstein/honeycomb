package server

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// buildArticle returns a canonical NNTP article body with the given
// message-id and newsgroups. The body is deliberately simple so tests
// can assert on specific substrings.
func buildArticle(msgID, groups, body string) []byte {
	return []byte(
		"From: test@honeycomb.local\r\n" +
			"Newsgroups: " + groups + "\r\n" +
			"Subject: test article\r\n" +
			"Message-ID: " + msgID + "\r\n" +
			"Date: Wed, 01 Apr 2026 12:00:00 +0000\r\n" +
			"X-Test-Run: " + msgID + "\r\n" +
			"\r\n" +
			body,
	)
}

func TestSpool_WriteReadArticle(t *testing.T) {
	dir := t.TempDir()
	sp := &Spool{Root: dir}

	group := "honeycomb.unit.pipeline.refine"
	raw := buildArticle("<a1@honeycomb.local>", group, "hello")
	require.NoError(t, sp.WriteArticle(group, 1, raw))

	got, err := sp.ReadArticle(group, 1)
	require.NoError(t, err)
	assert.Equal(t, raw, got)

	// Spool path must match leafnode's convention (dots → slashes).
	expectedPath := filepath.Join(dir, "honeycomb", "unit", "pipeline", "refine", "1")
	_, err = os.Stat(expectedPath)
	require.NoError(t, err, "article must live at leafnode-compatible path")
}

// TestSpool_CopyFileAtomic_DurableAndIdempotent guards the EXDEV
// fallback used by LinkArticle/RenameArticle. When the spool spans
// filesystems, the hard-link optimization can't apply and we fall
// through to a byte-for-byte copy via temp+rename. The copy must:
//   - place the exact source bytes at dst,
//   - leave no .article-copy-* temp file behind on success,
//   - overwrite cleanly when the caller retries into the same dst
//     (Windows os.Rename rejects existing dst, so this case has to
//     hold even where the underlying primitive would otherwise fail).
func TestSpool_CopyFileAtomic_DurableAndIdempotent(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "src")
	dst := filepath.Join(dir, "dst")
	payload := []byte("article bytes\n")

	require.NoError(t, os.WriteFile(src, payload, 0600))
	require.NoError(t, copyFileAtomic(src, dst))

	got, err := os.ReadFile(dst)
	require.NoError(t, err)
	assert.Equal(t, payload, got)

	// No stray .article-copy-* temp file must linger in the target dir.
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	for _, e := range entries {
		assert.NotContainsf(t, e.Name(), ".article-copy-",
			"temp file must not remain after successful copy")
	}

	// Overwrite-into-existing-dst: a rollback-then-retry sequence
	// rewrites src and re-runs copyFileAtomic into the same dst. The
	// second payload must replace the first, and no temp file must
	// linger.
	updated := []byte("replacement bytes\n")
	require.NoError(t, os.WriteFile(src, updated, 0600))
	require.NoError(t, copyFileAtomic(src, dst),
		"second copyFileAtomic into the same dst must succeed (overwrite)")

	got, err = os.ReadFile(dst)
	require.NoError(t, err)
	assert.Equal(t, updated, got, "second copy must replace the first payload")

	entries, err = os.ReadDir(dir)
	require.NoError(t, err)
	for _, e := range entries {
		assert.NotContainsf(t, e.Name(), ".article-copy-",
			"temp file must not remain after successful overwrite copy")
	}
}

// TestSpool_IsCrossDeviceError recognises the EXDEV path. Without it
// LinkArticle would try to copyFileAtomic on every link failure —
// including legitimate errors (permissions, missing source) — which
// would mask real bugs.
func TestSpool_IsCrossDeviceError(t *testing.T) {
	assert.True(t, isCrossDeviceError(&os.LinkError{
		Op:  "link",
		Old: "a",
		New: "b",
		Err: syscall.EXDEV,
	}), "EXDEV must be recognised as cross-device")

	assert.False(t, isCrossDeviceError(os.ErrNotExist),
		"non-EXDEV errors must not trigger the cross-device fallback")
	assert.False(t, isCrossDeviceError(nil),
		"nil must not look like a cross-device error")
}

func TestSpool_ListGroupArticles_IgnoresJunk(t *testing.T) {
	dir := t.TempDir()
	sp := &Spool{Root: dir}

	group := "honeycomb.unit.pipeline.refine"
	require.NoError(t, sp.EnsureGroup(group))
	groupDir := filepath.Join(dir, "honeycomb", "unit", "pipeline", "refine")

	// Mix numeric and non-numeric files.
	for _, name := range []string{"1", "2", "10", ".hidden", "junk"} {
		require.NoError(t, os.WriteFile(filepath.Join(groupDir, name), []byte("x"), 0600))
	}

	seqs, err := sp.ListGroupArticles(group)
	require.NoError(t, err)
	assert.Equal(t, []int{1, 2, 10}, seqs)
}

func TestExtractHeader_CaseInsensitive(t *testing.T) {
	raw := []byte("From: a@b\r\nmessage-id: <xyz>\r\nSubject: t\r\n\r\nbody")
	assert.Equal(t, "<xyz>", ExtractHeader(raw, "Message-ID"))
	assert.Equal(t, "t", ExtractHeader(raw, "subject"))
	assert.Equal(t, "", ExtractHeader(raw, "missing"))
}

func TestExtractHeader_StopsAtBlankLine(t *testing.T) {
	// Message-ID in the body must NOT be returned.
	raw := []byte("From: a@b\r\n\r\nMessage-ID: <in-body>\r\n")
	assert.Equal(t, "", ExtractHeader(raw, "Message-ID"))
}

func TestReindex_BuildsIndexFromSpool(t *testing.T) {
	dir := t.TempDir()
	sp := &Spool{Root: dir}

	group := "honeycomb.unit.pipeline.refine"
	require.NoError(t, sp.WriteArticle(group, 1, buildArticle("<a@honeycomb.local>", group, "one")))
	require.NoError(t, sp.WriteArticle(group, 2, buildArticle("<b@honeycomb.local>", group, "two")))
	require.NoError(t, sp.WriteArticle(group, 3, buildArticle("<c@honeycomb.local>", group, "three")))

	srv := New(Options{SpoolRoot: dir, Addr: "127.0.0.1:0"})
	require.NoError(t, srv.reindex())

	first, last, count, ok := srv.groupInfo(group)
	require.True(t, ok)
	assert.Equal(t, 1, first)
	assert.Equal(t, 3, last)
	assert.Equal(t, 3, count)

	ref, raw, ok := srv.resolveByMsgID("<b@honeycomb.local>", "")
	require.True(t, ok)
	assert.Equal(t, group, ref.Group)
	assert.Equal(t, 2, ref.Seq)
	assert.Contains(t, string(raw), "two")
}

func TestReindex_SkipsLeafnodeBookkeeping(t *testing.T) {
	dir := t.TempDir()
	sp := &Spool{Root: dir}

	group := "honeycomb.unit.pipeline.refine"
	require.NoError(t, sp.WriteArticle(group, 1, buildArticle("<a@honeycomb.local>", group, "one")))

	// Create leafnode-style bookkeeping dirs that must not be indexed.
	for _, skip := range []string{"leaf.node", "message.id", "interesting.groups", "out.going"} {
		require.NoError(t, os.MkdirAll(filepath.Join(dir, skip), 0770))
		require.NoError(t, os.WriteFile(
			filepath.Join(dir, skip, "1"),
			[]byte("garbage"),
			0600,
		))
	}

	srv := New(Options{SpoolRoot: dir, Addr: "127.0.0.1:0"})
	require.NoError(t, srv.reindex())

	groups := srv.knownGroups()
	assert.Equal(t, []string{group}, groups)
}

// TestReindex_SkipsStagedTempFiles is the regression for Approach C
// crash recovery: any file sitting in <SpoolRoot>/temp.files at startup
// is a staged-but-not-yet-finalized article from a crashed POST, and
// must NOT be indexed. If it were, a crash between CreateTempArticle
// and LinkArticle would smuggle the article into the msgid index without
// a matching file under any group directory — every subsequent
// resolveByMsgID would then fail to fetch it (the article was never
// linked into a group dir) while still claiming the Message-ID is
// "seen", which breaks both legitimate re-POST retries and cross-post
// rollback atomicity.
func TestReindex_SkipsStagedTempFiles(t *testing.T) {
	dir := t.TempDir()
	sp := &Spool{Root: dir}

	// A legitimate, fully-committed article must survive untouched.
	const legit = "honeycomb.unit.staged.legit"
	require.NoError(t, sp.WriteArticle(
		legit, 1, buildArticle("<legit-staged@honeycomb.local>", legit, "legit"),
	))

	// Simulate a staged-but-not-finalized article: bytes written to
	// temp.files with a realistic Message-ID and Newsgroups header,
	// the way storeArticleMulti would leave them if the process died
	// between CreateTempArticle and LinkArticle.
	tempDir := filepath.Join(dir, "temp.files")
	require.NoError(t, os.MkdirAll(tempDir, 0770))
	stagedMsgID := "<staged-ghost@honeycomb.local>"
	require.NoError(t, os.WriteFile(
		filepath.Join(tempDir, "art-abc123"),
		buildArticle(stagedMsgID, legit, "ghost body"),
		0600,
	))
	// Also drop a name that *could* parse as a numeric sequence to
	// tighten the guarantee — the skip must be based on the parent
	// directory, not the file name.
	require.NoError(t, os.WriteFile(
		filepath.Join(tempDir, "1"),
		buildArticle("<staged-numeric@honeycomb.local>", legit, "numeric-named ghost"),
		0600,
	))

	srv := New(Options{SpoolRoot: dir, Addr: "127.0.0.1:0"})
	require.NoError(t, srv.reindex())

	// Only the legitimate group is known; the staged file must not
	// have registered any group or advanced any sequence.
	assert.Equal(t, []string{legit}, srv.knownGroups(),
		"reindex must skip temp.files entries")

	first, last, count, ok := srv.groupInfo(legit)
	require.True(t, ok, "legitimate group must be indexed")
	assert.Equal(t, 1, first)
	assert.Equal(t, 1, last,
		"staged temp.files entry must not have bumped the last seq")
	assert.Equal(t, 1, count,
		"staged temp.files entry must not appear in the group's seq map")

	// The staged Message-IDs must not be resolvable — that's the
	// user-observable invariant the skip protects: a ghost msgid in
	// byMsgID without a backing file would break resolveByMsgID for
	// any real retry.
	_, _, ok = srv.resolveByMsgID(stagedMsgID, "")
	assert.False(t, ok, "staged Message-ID must not appear in the index")
	_, _, ok = srv.resolveByMsgID("<staged-numeric@honeycomb.local>", "")
	assert.False(t, ok, "numeric-named staged entry must not appear in the index")
}

// TestReindex_SkipsNonCanonicalGroups is the defense-in-depth regression
// for the skip at server.go reindex (the validateNewsgroupName guard
// inside filepath.WalkDir). If a non-canonical directory somehow lands
// in the spool (operator tampering, a migration from a pre-validation
// version, or a partial restore from backup), reindex must skip it
// rather than load it into an in-memory group whose name could alias a
// legitimate dotted group on disk. Any article under such a directory
// must be invisible post-restart — otherwise a smuggled Message-ID
// would be reachable via resolveByMsgID even though POST and
// EnsureNewsgroups rejected the name.
func TestReindex_SkipsNonCanonicalGroups(t *testing.T) {
	dir := t.TempDir()
	sp := &Spool{Root: dir}

	// A legitimate group co-exists in the same spool tree and must
	// survive the walk untouched.
	const legit = "honeycomb.unit.reindex.legit"
	require.NoError(t, sp.WriteArticle(
		legit, 1, buildArticle("<legit@honeycomb.local>", legit, "legit"),
	))

	// Case 1: a directory whose derived group name contains '@', which
	// is outside the RFC 5536 component charset. The walker converts
	// "honeycomb/unit/reindex/bad@dir/1" → group "honeycomb.unit.reindex.bad@dir",
	// and validateNewsgroupName must reject it at the reindex guard.
	atDir := filepath.Join(dir, "honeycomb", "unit", "reindex", "bad@dir")
	require.NoError(t, os.MkdirAll(atDir, 0770))
	require.NoError(t, os.WriteFile(
		filepath.Join(atDir, "1"),
		buildArticle("<bogus-at@honeycomb.local>", "honeycomb.unit.reindex.bad@dir", "bogus-at"),
		0600,
	))

	// Case 2: a directory name containing a literal dot, which when
	// joined with its parent produces a double-dot in the derived group
	// name ("honeycomb.unit.reindex.double..dot"). This is the shape a
	// clumsy migration tool or manual mv could plausibly leave behind.
	doubleDotDir := filepath.Join(dir, "honeycomb", "unit", "reindex", "double..dot")
	require.NoError(t, os.MkdirAll(doubleDotDir, 0770))
	require.NoError(t, os.WriteFile(
		filepath.Join(doubleDotDir, "1"),
		buildArticle("<bogus-dd@honeycomb.local>", "honeycomb.unit.reindex.double..dot", "bogus-dd"),
		0600,
	))

	srv := New(Options{SpoolRoot: dir, Addr: "127.0.0.1:0"})
	require.NoError(t, srv.reindex())

	// Only the legitimate group is known — the non-canonical directories
	// left no trace.
	assert.Equal(t, []string{legit}, srv.knownGroups(),
		"reindex must skip non-canonical group directories")

	first, last, count, ok := srv.groupInfo(legit)
	require.True(t, ok, "legitimate group must be indexed")
	assert.Equal(t, 1, first)
	assert.Equal(t, 1, last)
	assert.Equal(t, 1, count)

	// The bogus Message-IDs must not be resolvable — the whole point of
	// the guard is to prevent a tampered-with spool from smuggling
	// reachable articles past restart.
	_, _, ok = srv.resolveByMsgID("<bogus-at@honeycomb.local>", "")
	assert.False(t, ok, "non-canonical @-group must not leak its Message-IDs")
	_, _, ok = srv.resolveByMsgID("<bogus-dd@honeycomb.local>", "")
	assert.False(t, ok, "double-dot group must not leak its Message-IDs")
}

// newServer starts a Server bound to an ephemeral port and returns it
// with a cleanup registered on t.
func newServer(t *testing.T) *Server {
	t.Helper()
	dir := t.TempDir()
	srv := New(Options{SpoolRoot: dir, Addr: "127.0.0.1:0"})
	require.NoError(t, srv.Start(t.Context()))
	t.Cleanup(func() { _ = srv.Stop() })
	return srv
}

// dialServer opens a TCP connection and wraps it in a bufio Reader/Writer.
func dialServer(t *testing.T, srv *Server) (net.Conn, *bufio.Reader, *bufio.Writer) {
	t.Helper()
	conn, err := net.Dial("tcp", srv.Addr())
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	r := bufio.NewReader(conn)
	w := bufio.NewWriter(conn)
	return conn, r, w
}

func readResp(t *testing.T, r *bufio.Reader) string {
	t.Helper()
	line, err := r.ReadString('\n')
	require.NoError(t, err)
	return strings.TrimRight(line, "\r\n")
}

func writeCmd(t *testing.T, w *bufio.Writer, cmd string) {
	t.Helper()
	_, err := fmt.Fprintf(w, "%s\r\n", cmd)
	require.NoError(t, err)
	require.NoError(t, w.Flush())
}

func TestServer_Greeting(t *testing.T) {
	srv := newServer(t)
	_, r, _ := dialServer(t, srv)
	resp := readResp(t, r)
	assert.True(t, strings.HasPrefix(resp, "200"), "got %q", resp)
}

func TestServer_HealthCheck(t *testing.T) {
	srv := newServer(t)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	assert.NoError(t, srv.HealthCheck(ctx))
}

func TestServer_HealthCheck_FailsWhenStopped(t *testing.T) {
	srv := newServer(t)
	require.NoError(t, srv.Stop())

	ctx, cancel := context.WithTimeout(t.Context(), 1*time.Second)
	defer cancel()
	assert.Error(t, srv.HealthCheck(ctx))
}

func TestServer_GroupUnknown(t *testing.T) {
	srv := newServer(t)
	_, r, w := dialServer(t, srv)
	_ = readResp(t, r) // greeting

	writeCmd(t, w, "GROUP honeycomb.doesnotexist")
	assert.True(t, strings.HasPrefix(readResp(t, r), "411"))
}

func TestServer_GroupEmpty(t *testing.T) {
	srv := newServer(t)
	require.NoError(t, srv.EnsureNewsgroups([]string{"honeycomb.test.empty"}))

	_, r, w := dialServer(t, srv)
	_ = readResp(t, r)

	writeCmd(t, w, "GROUP honeycomb.test.empty")
	resp := readResp(t, r)
	// Empty group → 211 0 1 0 name
	assert.True(t, strings.HasPrefix(resp, "211 0 1 0"), "got %q", resp)
}

func TestServer_PostAndRetrieve(t *testing.T) {
	srv := newServer(t)
	require.NoError(t, srv.EnsureNewsgroups([]string{"honeycomb.test.pipeline.refine"}))

	const msgID = "<post-1@honeycomb.local>"
	article := buildArticle(msgID, "honeycomb.test.pipeline.refine", "hello post")

	_, r, w := dialServer(t, srv)
	_ = readResp(t, r) // greeting

	writeCmd(t, w, "POST")
	assert.True(t, strings.HasPrefix(readResp(t, r), "340"))

	// Send article body + dot terminator.
	require.NoError(t, writeDotBody(w, article))
	assert.True(t, strings.HasPrefix(readResp(t, r), "240"))

	// Verify index.
	ref, raw, ok := srv.resolveByMsgID(msgID, "")
	require.True(t, ok)
	assert.Equal(t, "honeycomb.test.pipeline.refine", ref.Group)
	assert.Equal(t, 1, ref.Seq)
	assert.Contains(t, string(raw), "hello post")

	// ARTICLE <msgid> round-trip.
	writeCmd(t, w, "ARTICLE "+msgID)
	resp := readResp(t, r)
	assert.True(t, strings.HasPrefix(resp, "220"))
	body, err := readDotBody(r)
	require.NoError(t, err)
	assert.Contains(t, body, "Message-ID: "+msgID)
	assert.Contains(t, body, "hello post")
}

func TestServer_PostDuplicateMessageID(t *testing.T) {
	srv := newServer(t)
	require.NoError(t, srv.EnsureNewsgroups([]string{"honeycomb.test.dup"}))

	const msgID = "<dup-1@honeycomb.local>"
	article := buildArticle(msgID, "honeycomb.test.dup", "first")

	_, r, w := dialServer(t, srv)
	_ = readResp(t, r)

	writeCmd(t, w, "POST")
	_ = readResp(t, r)
	require.NoError(t, writeDotBody(w, article))
	assert.True(t, strings.HasPrefix(readResp(t, r), "240"))

	// Second POST with the same Message-ID must 441.
	writeCmd(t, w, "POST")
	_ = readResp(t, r)
	require.NoError(t, writeDotBody(w, article))
	resp := readResp(t, r)
	assert.True(t, strings.HasPrefix(resp, "441"), "got %q", resp)
}

func TestServer_PostMissingMessageID(t *testing.T) {
	srv := newServer(t)
	require.NoError(t, srv.EnsureNewsgroups([]string{"honeycomb.test.missing"}))

	// Article missing the Message-ID header.
	article := []byte(
		"From: x@y\r\n" +
			"Newsgroups: honeycomb.test.missing\r\n" +
			"Subject: no id\r\n" +
			"Date: Wed, 01 Apr 2026 12:00:00 +0000\r\n" +
			"\r\n" +
			"body\r\n",
	)

	_, r, w := dialServer(t, srv)
	_ = readResp(t, r)

	writeCmd(t, w, "POST")
	_ = readResp(t, r)
	require.NoError(t, writeDotBody(w, article))
	resp := readResp(t, r)
	assert.True(t, strings.HasPrefix(resp, "441"))
	assert.Contains(t, resp, "Message-ID")
}

func TestServer_XHDR(t *testing.T) {
	srv := newServer(t)
	group := "honeycomb.test.xhdr"
	require.NoError(t, srv.EnsureNewsgroups([]string{group}))

	// Post three articles with distinct X-Test-Run headers.
	_, r, w := dialServer(t, srv)
	_ = readResp(t, r)
	for i, mid := range []string{"<x1@honeycomb.local>", "<x2@honeycomb.local>", "<x3@honeycomb.local>"} {
		article := buildArticle(mid, group, fmt.Sprintf("body %d", i+1))
		writeCmd(t, w, "POST")
		_ = readResp(t, r)
		require.NoError(t, writeDotBody(w, article))
		assert.True(t, strings.HasPrefix(readResp(t, r), "240"))
	}

	writeCmd(t, w, "GROUP "+group)
	assert.True(t, strings.HasPrefix(readResp(t, r), "211"))

	writeCmd(t, w, "XHDR X-Test-Run 1-")
	assert.True(t, strings.HasPrefix(readResp(t, r), "221"))
	entries, err := readDotLines(r)
	require.NoError(t, err)
	// Each entry has the form "<seq> <msgid>" because X-Test-Run == msgid in buildArticle.
	assert.Equal(t, []string{
		"1 <x1@honeycomb.local>",
		"2 <x2@honeycomb.local>",
		"3 <x3@honeycomb.local>",
	}, entries)
}

func TestServer_XHDR_NoGroup(t *testing.T) {
	srv := newServer(t)
	_, r, w := dialServer(t, srv)
	_ = readResp(t, r)

	writeCmd(t, w, "XHDR X-Test-Run 1-")
	assert.True(t, strings.HasPrefix(readResp(t, r), "412"))
}

func TestServer_ArticleByMessageID_NotFound(t *testing.T) {
	srv := newServer(t)
	_, r, w := dialServer(t, srv)
	_ = readResp(t, r)

	writeCmd(t, w, "ARTICLE <missing@x>")
	assert.True(t, strings.HasPrefix(readResp(t, r), "430"))
}

func TestServer_Capabilities(t *testing.T) {
	srv := newServer(t)
	_, r, w := dialServer(t, srv)
	_ = readResp(t, r)

	writeCmd(t, w, "CAPABILITIES")
	assert.True(t, strings.HasPrefix(readResp(t, r), "101"))
	lines, err := readDotLines(r)
	require.NoError(t, err)
	assert.Contains(t, lines, "READER")
	assert.Contains(t, lines, "POST")
	assert.Contains(t, lines, "XHDR")

	// Regression: only advertise capabilities we actually implement.
	// OVER and LIST NEWSGROUPS were previously advertised without
	// handlers, causing 500/501 on capability-trusting clients.
	for _, line := range lines {
		assert.NotEqual(t, "OVER", line, "OVER must not be advertised without a handler")
		tokens := strings.Fields(line)
		if len(tokens) > 0 && tokens[0] == "LIST" {
			for _, v := range tokens[1:] {
				assert.NotEqual(t, "NEWSGROUPS", v, "LIST NEWSGROUPS must not be advertised without a handler")
			}
		}
	}
}

func TestServer_Quit(t *testing.T) {
	srv := newServer(t)
	_, r, w := dialServer(t, srv)
	_ = readResp(t, r)

	writeCmd(t, w, "QUIT")
	assert.True(t, strings.HasPrefix(readResp(t, r), "205"))
}

// TestServer_ArticleEmptyBody_PreservesSeparator is a regression for the
// writeDotBody bug that greedily stripped every trailing CRLF from an
// article before transmission. Assignment articles (e.g. gate-review
// dispatches) have an empty body: the stored form is "headers\r\n\r\n"
// where the blank line IS the RFC 2822 header/body separator. A greedy
// trim collapsed the article to headers-only on the wire, so
// protocol.ParseArticle on the consumer side failed with "missing
// header/body separator" and the downstream agent exited non-zero —
// which the broker surfaced as a gate rejection even though the gate
// process never really ran. Reproduces by storing an empty-body article
// and asserting the ARTICLE response contains the blank separator.
func TestServer_ArticleEmptyBody_PreservesSeparator(t *testing.T) {
	srv := newServer(t)
	const group = "honeycomb.test.emptybody"
	require.NoError(t, srv.EnsureNewsgroups([]string{group}))

	// Store directly via storeArticleMulti so the regression isolates
	// the ARTICLE read/write path from any client-side POST behaviour.
	msgID := "<empty-body@honeycomb.local>"
	article := buildArticle(msgID, group, "") // body arg is "" — headers + separator only.
	_, err := srv.storeArticleMulti([]string{group}, msgID, article)
	require.NoError(t, err)

	_, r, w := dialServer(t, srv)
	_ = readResp(t, r)

	writeCmd(t, w, "ARTICLE "+msgID)
	status := readResp(t, r)
	require.True(t, strings.HasPrefix(status, "220"), "ARTICLE status: %q", status)
	lines, err := readDotLines(r)
	require.NoError(t, err)

	// Response must include a blank line separating headers from body —
	// even when the body is empty. Without it, downstream parsers
	// reject the article as malformed.
	var sawBlank bool
	for _, line := range lines {
		if line == "" {
			sawBlank = true
			break
		}
	}
	assert.True(t, sawBlank,
		"ARTICLE response must contain a blank line separating headers from body; got lines: %q", lines)
}

// postBuiltArticle is a small helper for tests that want to push
// several articles before exercising some other verb. It assumes a
// fresh greeting has already been consumed.
func postBuiltArticle(t *testing.T, r *bufio.Reader, w *bufio.Writer, article []byte) {
	t.Helper()
	writeCmd(t, w, "POST")
	resp := readResp(t, r)
	require.True(t, strings.HasPrefix(resp, "340"), "POST prompt: %q", resp)
	require.NoError(t, writeDotBody(w, article))
	resp = readResp(t, r)
	require.True(t, strings.HasPrefix(resp, "240"), "POST reply: %q", resp)
}

// TestServer_CurrentArticle_GroupThenNoArg covers RFC 3977 §6.1.1:
// after GROUP selects a populated newsgroup, zero-argument ARTICLE
// must return the first article without an explicit number. Prior to
// this the session had no current-article state and always responded
// 420.
func TestServer_CurrentArticle_GroupThenNoArg(t *testing.T) {
	srv := newServer(t)
	const group = "honeycomb.test.curr"
	require.NoError(t, srv.EnsureNewsgroups([]string{group}))

	_, r, w := dialServer(t, srv)
	_ = readResp(t, r)
	postBuiltArticle(t, r, w, buildArticle("<curr-1@honeycomb.local>", group, "first"))
	postBuiltArticle(t, r, w, buildArticle("<curr-2@honeycomb.local>", group, "second"))

	writeCmd(t, w, "GROUP "+group)
	assert.True(t, strings.HasPrefix(readResp(t, r), "211"))

	// Zero-argument ARTICLE should resolve to article 1 (first in
	// group) rather than 420 no current article.
	writeCmd(t, w, "ARTICLE")
	resp := readResp(t, r)
	require.True(t, strings.HasPrefix(resp, "220"), "ARTICLE no-arg after GROUP: %q", resp)
	assert.Contains(t, resp, "<curr-1@honeycomb.local>")
	body, err := readDotBody(r)
	require.NoError(t, err)
	assert.Contains(t, body, "first")
}

// TestServer_CurrentArticle_AdvancesAfterNumericArticle verifies that
// a numeric ARTICLE command updates the session's current article
// pointer, so a subsequent zero-argument HEAD/BODY/STAT references the
// same article.
func TestServer_CurrentArticle_AdvancesAfterNumericArticle(t *testing.T) {
	srv := newServer(t)
	const group = "honeycomb.test.curr-advance"
	require.NoError(t, srv.EnsureNewsgroups([]string{group}))

	_, r, w := dialServer(t, srv)
	_ = readResp(t, r)
	postBuiltArticle(t, r, w, buildArticle("<adv-1@honeycomb.local>", group, "one"))
	postBuiltArticle(t, r, w, buildArticle("<adv-2@honeycomb.local>", group, "two"))
	postBuiltArticle(t, r, w, buildArticle("<adv-3@honeycomb.local>", group, "three"))

	writeCmd(t, w, "GROUP "+group)
	assert.True(t, strings.HasPrefix(readResp(t, r), "211"))

	// Jump to article 2 explicitly.
	writeCmd(t, w, "ARTICLE 2")
	resp := readResp(t, r)
	require.True(t, strings.HasPrefix(resp, "220"), "numeric ARTICLE: %q", resp)
	_, err := readDotBody(r)
	require.NoError(t, err)

	// HEAD with no argument must now reference article 2.
	writeCmd(t, w, "HEAD")
	resp = readResp(t, r)
	require.True(t, strings.HasPrefix(resp, "221"), "HEAD no-arg: %q", resp)
	assert.Contains(t, resp, "<adv-2@honeycomb.local>")
	_, err = readDotBody(r)
	require.NoError(t, err)

	// STAT with no argument should also still reference article 2 —
	// HEAD does not re-advance the pointer.
	writeCmd(t, w, "STAT")
	resp = readResp(t, r)
	require.True(t, strings.HasPrefix(resp, "223"), "STAT no-arg: %q", resp)
	assert.Contains(t, resp, "<adv-2@honeycomb.local>")

	// BODY with no argument likewise.
	writeCmd(t, w, "BODY")
	resp = readResp(t, r)
	require.True(t, strings.HasPrefix(resp, "222"), "BODY no-arg: %q", resp)
	assert.Contains(t, resp, "<adv-2@honeycomb.local>")
	body, err := readDotBody(r)
	require.NoError(t, err)
	assert.Contains(t, body, "two")
}

// TestServer_CurrentArticle_NoGroupSelected covers the case where no
// GROUP has been issued: zero-argument ARTICLE must return 412 (no
// newsgroup selected), not 420 — the review flagged that only the
// no-current branch was reachable previously.
func TestServer_CurrentArticle_NoGroupSelected(t *testing.T) {
	srv := newServer(t)
	_, r, w := dialServer(t, srv)
	_ = readResp(t, r)

	writeCmd(t, w, "ARTICLE")
	assert.True(t, strings.HasPrefix(readResp(t, r), "412"))
}

// TestServer_CurrentArticle_MessageIDDoesNotAdvance verifies that
// ARTICLE <msgid> does NOT update the current-article pointer (RFC
// 3977 §6.2.1.2). After a Message-ID retrieval, a zero-argument HEAD
// should still return the article pointed at by the prior current.
func TestServer_CurrentArticle_MessageIDDoesNotAdvance(t *testing.T) {
	srv := newServer(t)
	const group = "honeycomb.test.curr-msgid"
	require.NoError(t, srv.EnsureNewsgroups([]string{group}))

	_, r, w := dialServer(t, srv)
	_ = readResp(t, r)
	postBuiltArticle(t, r, w, buildArticle("<mid-1@honeycomb.local>", group, "one"))
	postBuiltArticle(t, r, w, buildArticle("<mid-2@honeycomb.local>", group, "two"))

	writeCmd(t, w, "GROUP "+group)
	_ = readResp(t, r) // 211 -> current=1

	// Fetch article 2 by Message-ID; per RFC, this must not move the
	// current pointer.
	writeCmd(t, w, "ARTICLE <mid-2@honeycomb.local>")
	resp := readResp(t, r)
	require.True(t, strings.HasPrefix(resp, "220"), "ARTICLE by msgid: %q", resp)
	_, err := readDotBody(r)
	require.NoError(t, err)

	// Zero-arg STAT must still reference article 1.
	writeCmd(t, w, "STAT")
	resp = readResp(t, r)
	require.True(t, strings.HasPrefix(resp, "223"), "STAT no-arg: %q", resp)
	assert.Contains(t, resp, "<mid-1@honeycomb.local>")
}

// TestServer_CurrentArticle_EmptyGroup covers RFC 3977 §6.1.1's empty-
// group case: GROUP on an empty newsgroup leaves no current article,
// so zero-argument ARTICLE must return 420.
func TestServer_CurrentArticle_EmptyGroup(t *testing.T) {
	srv := newServer(t)
	const group = "honeycomb.test.curr-empty"
	require.NoError(t, srv.EnsureNewsgroups([]string{group}))

	_, r, w := dialServer(t, srv)
	_ = readResp(t, r)

	writeCmd(t, w, "GROUP "+group)
	resp := readResp(t, r)
	require.True(t, strings.HasPrefix(resp, "211 0"), "empty GROUP: %q", resp)

	writeCmd(t, w, "ARTICLE")
	assert.True(t, strings.HasPrefix(readResp(t, r), "420"))
}

// TestServer_StopUnblocksIdleSession regression-tests the shutdown
// path. A session parked in ReadString under the long idle deadline
// must be force-closed by Stop() so goroutines don't leak past
// shutdown.
func TestServer_StopUnblocksIdleSession(t *testing.T) {
	dir := t.TempDir()
	srv := New(Options{SpoolRoot: dir, Addr: "127.0.0.1:0"})
	require.NoError(t, srv.Start(t.Context()))

	// Open a connection, consume the greeting, and then leave it
	// parked — no commands, no quit. The session handler is now
	// blocked inside bufio.Reader.ReadString.
	conn, err := net.Dial("tcp", srv.Addr())
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	r := bufio.NewReader(conn)
	_, err = r.ReadString('\n') // greeting
	require.NoError(t, err)

	// Stop must return quickly (well under the 5s cap) because the
	// Stop path force-closes every tracked connection.
	stopDone := make(chan error, 1)
	go func() { stopDone <- srv.Stop() }()

	select {
	case err := <-stopDone:
		assert.NoError(t, err)
	case <-time.After(3 * time.Second):
		t.Fatal("Stop() did not return — idle session likely leaked")
	}

	// The client side should see EOF (or a read error) on the already
	// open connection — confirm the socket was actually closed on the
	// server side.
	_ = conn.SetReadDeadline(time.Now().Add(time.Second))
	_, err = r.ReadString('\n')
	assert.Error(t, err, "client read should fail after Stop force-closes the session")
}

// TestServer_CrossPost_SecondaryGroupStatusLine exercises the
// previous regression where posting to "a, b" caused ARTICLE 1 in
// group b to report "<0>" for the Message-ID instead of the real
// value. The secondary copy must carry the same msgid as the primary
// so the status line is honest and XHDR / HEAD / BODY / STAT behave
// consistently across all groups the article was posted to.
func TestServer_CrossPost_SecondaryGroupStatusLine(t *testing.T) {
	srv := newServer(t)
	const groupA = "honeycomb.test.cross.a"
	const groupB = "honeycomb.test.cross.b"
	require.NoError(t, srv.EnsureNewsgroups([]string{groupA, groupB}))

	const msgID = "<cross-1@honeycomb.local>"
	article := buildArticle(msgID, groupA+", "+groupB, "cross-posted")

	_, r, w := dialServer(t, srv)
	_ = readResp(t, r) // greeting
	postBuiltArticle(t, r, w, article)

	// Both groups report count == 1.
	for _, g := range []string{groupA, groupB} {
		_, _, count, ok := srv.groupInfo(g)
		require.True(t, ok, "group %s must be known", g)
		assert.Equal(t, 1, count, "group %s must have one article", g)
	}

	// ARTICLE 1 in group B must report the real Message-ID, not "<0>".
	writeCmd(t, w, "GROUP "+groupB)
	assert.True(t, strings.HasPrefix(readResp(t, r), "211"))
	writeCmd(t, w, "ARTICLE 1")
	resp := readResp(t, r)
	require.True(t, strings.HasPrefix(resp, "220"), "ARTICLE 1 in group B: %q", resp)
	assert.Contains(t, resp, msgID,
		"status line must carry the real Message-ID, not the <0> placeholder")
	body, err := readDotBody(r)
	require.NoError(t, err)
	assert.Contains(t, body, "cross-posted")
}

// TestServer_CrossPost_MessageIDFromSecondaryGroup covers the second
// half of the regression: ARTICLE <msgid> issued while the secondary
// group is selected must return the seq for that group, not 0. NNTP's
// §6.2.1.2 rule — "article number MUST be the one for this group" —
// only works when byMsgID tracks all copies.
func TestServer_CrossPost_MessageIDFromSecondaryGroup(t *testing.T) {
	srv := newServer(t)
	const groupA = "honeycomb.test.msgid.a"
	const groupB = "honeycomb.test.msgid.b"
	require.NoError(t, srv.EnsureNewsgroups([]string{groupA, groupB}))

	// Put a decoy article in groupB so the secondary copy gets seq=2
	// — otherwise both groups assign seq=1 and a buggy implementation
	// could pass the test by accident.
	_, r, w := dialServer(t, srv)
	_ = readResp(t, r)
	postBuiltArticle(t, r, w, buildArticle("<decoy@honeycomb.local>", groupB, "decoy"))

	const msgID = "<cross-msgid@honeycomb.local>"
	postBuiltArticle(t, r, w, buildArticle(msgID, groupA+", "+groupB, "cross body"))

	// Primary copy is in groupA at seq=1; secondary copy is in groupB
	// at seq=2 (after the decoy).
	writeCmd(t, w, "GROUP "+groupB)
	assert.True(t, strings.HasPrefix(readResp(t, r), "211"))

	writeCmd(t, w, "ARTICLE "+msgID)
	resp := readResp(t, r)
	require.True(t, strings.HasPrefix(resp, "220"), "ARTICLE <msgid> in group B: %q", resp)
	// The status line must use the seq that applies to the selected
	// group, which is 2. A buggy implementation returns 0 here.
	assert.Contains(t, resp, "220 2 "+msgID,
		"ARTICLE <msgid> in selected group must report the correct sequence number, got %q", resp)
}

// TestServer_CrossPost_XHDR checks that XHDR over a secondary group
// sees the real Message-ID values. With the prior empty-string
// sentinel, the XHDR output for a cross-posted article in the
// secondary group showed a blank line instead of the msgid.
func TestServer_CrossPost_XHDR(t *testing.T) {
	srv := newServer(t)
	const groupA = "honeycomb.test.xhdr.a"
	const groupB = "honeycomb.test.xhdr.b"
	require.NoError(t, srv.EnsureNewsgroups([]string{groupA, groupB}))

	const msgID = "<xhdr-cross@honeycomb.local>"
	article := buildArticle(msgID, groupA+", "+groupB, "xhdr body")

	_, r, w := dialServer(t, srv)
	_ = readResp(t, r)
	postBuiltArticle(t, r, w, article)

	writeCmd(t, w, "GROUP "+groupB)
	assert.True(t, strings.HasPrefix(readResp(t, r), "211"))
	writeCmd(t, w, "XHDR Message-ID 1-")
	assert.True(t, strings.HasPrefix(readResp(t, r), "221"))
	entries, err := readDotLines(r)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	assert.Equal(t, "1 "+msgID, entries[0],
		"XHDR over secondary group must emit the real Message-ID")
}

// TestServer_CrossPost_DuplicateGroups ensures a Newsgroups header
// that repeats the same group ("a, a") yields a single copy — we
// don't want a retry-inducing client to consume two sequence numbers
// for the same article.
func TestServer_CrossPost_DuplicateGroups(t *testing.T) {
	srv := newServer(t)
	const group = "honeycomb.test.dup.groups"
	require.NoError(t, srv.EnsureNewsgroups([]string{group}))

	const msgID = "<dup-groups@honeycomb.local>"
	article := buildArticle(msgID, group+", "+group, "dedup")

	_, r, w := dialServer(t, srv)
	_ = readResp(t, r)
	postBuiltArticle(t, r, w, article)

	_, last, count, ok := srv.groupInfo(group)
	require.True(t, ok)
	assert.Equal(t, 1, count, "duplicate groups must produce a single copy")
	assert.Equal(t, 1, last)
}

// TestServer_CrossPost_PartialFailureRollsBack verifies the atomic
// store: if a write for one of the target groups fails after the
// primary succeeds, every copy — including the primary — must be
// rolled back and the client must see 441. Otherwise a silent
// partial cross-post would leave the system inconsistent while the
// client believed the post was accepted.
func TestServer_CrossPost_PartialFailureRollsBack(t *testing.T) {
	srv := newServer(t)
	const groupA = "honeycomb.test.partial.a"
	const groupB = "honeycomb.test.partial.b"
	require.NoError(t, srv.EnsureNewsgroups([]string{groupA, groupB}))

	// Sabotage the secondary group's spool directory by replacing it
	// with a regular file, so WriteArticle for groupB fails when
	// os.CreateTemp tries to create a temp file in a non-directory.
	sabotage := filepath.Join(srv.SpoolDir(), "honeycomb", "test", "partial", "b")
	// Remove the existing directory (EnsureNewsgroups created it).
	require.NoError(t, os.RemoveAll(sabotage))
	require.NoError(t, os.WriteFile(sabotage, []byte("not a directory"), 0600))

	const msgID = "<partial@honeycomb.local>"
	article := buildArticle(msgID, groupA+", "+groupB, "must roll back")

	_, r, w := dialServer(t, srv)
	_ = readResp(t, r)
	writeCmd(t, w, "POST")
	require.True(t, strings.HasPrefix(readResp(t, r), "340"))
	require.NoError(t, writeDotBody(w, article))
	resp := readResp(t, r)
	require.True(t, strings.HasPrefix(resp, "441"),
		"partial cross-post must be rejected with 441, got %q", resp)

	// Neither group should show the article, and the Message-ID must
	// not be indexed — a rollback-and-retry by the client is safe.
	_, _, ok := srv.resolveByMsgID(msgID, "")
	assert.False(t, ok, "Message-ID must not be indexed after rollback")

	// Primary group must not have leaked a file from the rolled-back
	// write. We can assert on the on-disk layout: no numeric file in
	// groupA's spool dir.
	primaryDir := filepath.Join(srv.SpoolDir(), "honeycomb", "test", "partial", "a")
	entries, err := os.ReadDir(primaryDir)
	require.NoError(t, err)
	for _, e := range entries {
		_, numErr := strconv.Atoi(e.Name())
		assert.Error(t, numErr, "primary dir must not contain a numbered article file: %s", e.Name())
	}
}

// TestServer_StoreArticleMulti_AllocatesDistinctSeqs is a unit-level
// guard on the allocation path — every group in a cross-post gets a
// fresh seq even when the groups had different pre-existing
// last-seen values.
func TestServer_StoreArticleMulti_AllocatesDistinctSeqs(t *testing.T) {
	srv := newServer(t)
	const groupA = "honeycomb.test.alloc.a"
	const groupB = "honeycomb.test.alloc.b"
	require.NoError(t, srv.EnsureNewsgroups([]string{groupA, groupB}))

	// Pre-populate groupB with two articles so its next seq is 3.
	_, err := srv.storeArticleMulti([]string{groupB}, "<pre-1@x>", buildArticle("<pre-1@x>", groupB, "one"))
	require.NoError(t, err)
	_, err = srv.storeArticleMulti([]string{groupB}, "<pre-2@x>", buildArticle("<pre-2@x>", groupB, "two"))
	require.NoError(t, err)

	refs, err := srv.storeArticleMulti([]string{groupA, groupB}, "<xp@x>",
		buildArticle("<xp@x>", groupA+", "+groupB, "cross"))
	require.NoError(t, err)
	require.Len(t, refs, 2)
	assert.Equal(t, ArticleRef{Group: groupA, Seq: 1}, refs[0])
	assert.Equal(t, ArticleRef{Group: groupB, Seq: 3}, refs[1])
}

func TestParseRange(t *testing.T) {
	cases := []struct {
		in         string
		from, to   int
		shouldFail bool
	}{
		{"1-", 1, 0, false},
		{"1-10", 1, 10, false},
		{"5", 5, 5, false},
		{"-10", 1, 10, false},
		{"", 0, 0, true},
		{"abc", 0, 0, true},
		{"1-x", 0, 0, true},
	}
	for _, c := range cases {
		t.Run(c.in, func(t *testing.T) {
			from, to, err := parseRange(c.in)
			if c.shouldFail {
				assert.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, c.from, from)
			assert.Equal(t, c.to, to)
		})
	}
}

func TestParseArticleArg(t *testing.T) {
	a, err := parseArticleArg("<foo@bar>")
	require.NoError(t, err)
	assert.Equal(t, "<foo@bar>", a.msgID)

	a, err = parseArticleArg("42")
	require.NoError(t, err)
	assert.Equal(t, 42, a.seq)
	assert.True(t, a.hasSeq)

	a, err = parseArticleArg("")
	require.NoError(t, err)
	assert.False(t, a.hasSeq)
	assert.Empty(t, a.msgID)

	_, err = parseArticleArg("garbage")
	assert.Error(t, err)
}

func TestSplitGroups(t *testing.T) {
	assert.Equal(t, []string{"a.b", "c.d"}, splitGroups("a.b, c.d"))
	assert.Equal(t, []string{"a"}, splitGroups("  a  "))
	assert.Empty(t, splitGroups(""))
	assert.Empty(t, splitGroups(" , "))
}

func TestCanonicalizeCRLF(t *testing.T) {
	assert.Equal(t, []byte("a\r\nb\r\nc"), canonicalizeCRLF([]byte("a\nb\r\nc")))
	assert.Equal(t, []byte("a\r\nb"), canonicalizeCRLF([]byte("a\rb")))
}

// TestValidateNewsgroupName covers the canonical-name guard that keeps
// a POSTed "foo/bar" (or other non-canonical form) from landing in the
// same spool directory as the legitimate dotted group "foo.bar". The
// guard is the last thing standing between externally supplied
// Newsgroups tokens and disk paths, so every boundary case deserves a
// regression entry.
func TestValidateNewsgroupName(t *testing.T) {
	cases := []struct {
		name    string
		wantErr bool
	}{
		{"honeycomb.test.group", false},
		{"a", false},
		{"a.b-c_d+e", false},
		{"honeycomb.123.numeric", false},

		// Rejected: empties and structural problems.
		{"", true},
		{".", true},
		{".leading", true},
		{"trailing.", true},
		{"double..dot", true},

		// Rejected: path separators and traversal.
		{"foo/bar", true},
		{"..", true},
		{"foo/../bar", true},
		{"/absolute", true},
		{`foo\bar`, true},

		// Rejected: whitespace and control characters.
		{"foo bar", true},
		{"foo\tbar", true},
		{"foo\nbar", true},

		// Rejected: characters outside the RFC 5536 component charset.
		{"foo:bar", true},
		{"foo*bar", true},
		{"foo?bar", true},
		{"foo!bar", true},
		{"foo@bar", true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := validateNewsgroupName(c.name)
			if c.wantErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

// TestServer_Post_RejectsNonCanonicalNewsgroup is the protocol-level
// regression: a client that puts a non-canonical name in the
// Newsgroups header must see 441 and no spool state must be created
// under the aliased path.
func TestServer_Post_RejectsNonCanonicalNewsgroup(t *testing.T) {
	srv := newServer(t)
	const legit = "honeycomb.test.alias"
	require.NoError(t, srv.EnsureNewsgroups([]string{legit}))

	// "honeycomb/test/alias" maps onto the same on-disk directory as
	// the legitimate "honeycomb.test.alias" group. Without the
	// validation guard, the POST would land there and reindex would
	// later reload it under the dotted name.
	const nonCanonical = "honeycomb/test/alias"
	const msgID = "<alias-attack@honeycomb.local>"
	article := buildArticle(msgID, nonCanonical, "aliased storage attempt")

	_, r, w := dialServer(t, srv)
	_ = readResp(t, r)

	writeCmd(t, w, "POST")
	require.True(t, strings.HasPrefix(readResp(t, r), "340"))
	require.NoError(t, writeDotBody(w, article))
	resp := readResp(t, r)
	require.True(t, strings.HasPrefix(resp, "441"),
		"non-canonical newsgroup must be rejected, got %q", resp)
	assert.Contains(t, resp, "invalid")

	// Nothing must be indexed under the legitimate group either — a
	// successful alias would cause the Message-ID to be findable via
	// resolveByMsgID even though the client was rejected.
	_, _, ok := srv.resolveByMsgID(msgID, "")
	assert.False(t, ok, "rejected POST must not have indexed the Message-ID")

	_, _, count, known := srv.groupInfo(legit)
	require.True(t, known)
	assert.Equal(t, 0, count, "legitimate group must not have received the aliased article")
}

// TestServer_EnsureNewsgroups_RejectsNonCanonical ensures invalid
// names are rejected up front — otherwise a typo in pipeline.toml or
// a test helper could silently create a non-canonical spool path.
func TestServer_EnsureNewsgroups_RejectsNonCanonical(t *testing.T) {
	srv := newServer(t)
	err := srv.EnsureNewsgroups([]string{"honeycomb/test/bad"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "invalid character")

	// A good name mixed with a bad one must still fail — all-or-
	// nothing validation keeps the call-site obvious.
	err = srv.EnsureNewsgroups([]string{"honeycomb.ok", "bad..name"})
	require.Error(t, err)
}

// TestServer_Post_ConcurrentDuplicateMessageID is the race regression.
// Multiple goroutines POST the same article on independent
// connections; exactly one must get 240 and the rest must get 441.
// Before the fix, the Message-ID check lived outside the write lock
// that committed byMsgID, so two concurrent POSTs could both pass the
// pre-check and both persist.
func TestServer_Post_ConcurrentDuplicateMessageID(t *testing.T) {
	srv := newServer(t)
	const group = "honeycomb.test.concurrent.dup"
	require.NoError(t, srv.EnsureNewsgroups([]string{group}))

	const msgID = "<concurrent-dup@honeycomb.local>"
	article := buildArticle(msgID, group, "concurrent")

	// One connection per worker to avoid session-level serialisation
	// making the race impossible to observe.
	const workers = 16
	var (
		start     = make(chan struct{})
		done      sync.WaitGroup
		successes atomic.Int32
		rejected  atomic.Int32
		other     atomic.Int32
	)

	for i := 0; i < workers; i++ {
		done.Add(1)
		go func() {
			defer done.Done()
			conn, err := net.Dial("tcp", srv.Addr())
			if err != nil {
				t.Errorf("dial: %v", err)
				return
			}
			defer conn.Close() //nolint:errcheck

			r := bufio.NewReader(conn)
			w := bufio.NewWriter(conn)
			if _, err := r.ReadString('\n'); err != nil { // greeting
				t.Errorf("read greeting: %v", err)
				return
			}

			<-start

			if _, err := fmt.Fprintf(w, "POST\r\n"); err != nil {
				t.Errorf("POST send: %v", err)
				return
			}
			if err := w.Flush(); err != nil {
				t.Errorf("POST flush: %v", err)
				return
			}
			if _, err := r.ReadString('\n'); err != nil { // 340
				t.Errorf("POST prompt: %v", err)
				return
			}
			if err := writeDotBody(w, article); err != nil {
				t.Errorf("write body: %v", err)
				return
			}
			line, err := r.ReadString('\n')
			if err != nil {
				t.Errorf("final resp: %v", err)
				return
			}
			switch {
			case strings.HasPrefix(line, "240"):
				successes.Add(1)
			case strings.HasPrefix(line, "441"):
				rejected.Add(1)
			default:
				other.Add(1)
				t.Errorf("unexpected response: %q", strings.TrimRight(line, "\r\n"))
			}
		}()
	}

	// Release all goroutines at once to maximise the chance of
	// overlapping POSTs in flight.
	close(start)
	done.Wait()

	assert.Equal(t, int32(0), other.Load(), "unexpected non-240/441 responses")
	assert.Equal(t, int32(1), successes.Load(),
		"exactly one POST must succeed, got %d successes and %d rejections",
		successes.Load(), rejected.Load())
	assert.Equal(t, int32(workers-1), rejected.Load(),
		"remaining POSTs must be 441-rejected as duplicates")

	// The spool must also show a single article on disk: a race that
	// committed two copies would leave seq=1 and seq=2 both present.
	_, last, count, known := srv.groupInfo(group)
	require.True(t, known)
	assert.Equal(t, 1, count, "only one article must be committed")
	assert.Equal(t, 1, last, "last seq must be 1 — a race could bump it past 1")

	// Spool directory must contain exactly one numbered article file.
	groupDir := filepath.Join(srv.SpoolDir(), filepath.FromSlash(strings.ReplaceAll(group, ".", "/")))
	entries, err := os.ReadDir(groupDir)
	require.NoError(t, err)
	var nums []int
	for _, e := range entries {
		if n, err := strconv.Atoi(e.Name()); err == nil {
			nums = append(nums, n)
		}
	}
	assert.Equal(t, []int{1}, nums, "exactly one article file must exist on disk")
}

// TestStoreArticleMulti_DuplicateMessageID is a unit-level check on
// the new sentinel. Calling storeArticleMulti twice with the same
// Message-ID must return ErrDuplicateMessageID on the second call and
// must not write a second copy to disk.
func TestStoreArticleMulti_DuplicateMessageID(t *testing.T) {
	srv := newServer(t)
	const group = "honeycomb.test.unit.dup"
	require.NoError(t, srv.EnsureNewsgroups([]string{group}))

	const msgID = "<unit-dup@honeycomb.local>"
	raw := buildArticle(msgID, group, "first")

	_, err := srv.storeArticleMulti([]string{group}, msgID, raw)
	require.NoError(t, err)

	_, err = srv.storeArticleMulti([]string{group}, msgID, raw)
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrDuplicateMessageID)

	// Second call must not have advanced the sequence counter.
	_, last, count, _ := srv.groupInfo(group)
	assert.Equal(t, 1, count)
	assert.Equal(t, 1, last)
}

// TestStoreArticleMulti_RejectsNonCanonicalGroup guards the direct
// call path used by tests and future internal callers. We don't want
// a caller to bypass the protocol-level check and silently land an
// article in an aliased directory.
func TestStoreArticleMulti_RejectsNonCanonicalGroup(t *testing.T) {
	srv := newServer(t)
	_, err := srv.storeArticleMulti(
		[]string{"honeycomb/bad/group"},
		"<x@y>",
		buildArticle("<x@y>", "honeycomb/bad/group", "nope"),
	)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "invalid character")
}

// --- helpers for reading/writing NNTP-style multi-line bodies ---

func writeDotBody(w *bufio.Writer, body []byte) error {
	// Canonicalise and dot-stuff.
	text := strings.ReplaceAll(string(body), "\r\n", "\n")
	text = strings.TrimRight(text, "\n")
	for line := range strings.SplitSeq(text, "\n") {
		if strings.HasPrefix(line, ".") {
			line = "." + line
		}
		if _, err := fmt.Fprintf(w, "%s\r\n", line); err != nil {
			return err
		}
	}
	if _, err := fmt.Fprint(w, ".\r\n"); err != nil {
		return err
	}
	return w.Flush()
}

// readDotBody reads a dot-terminated body and returns it as a single
// LF-joined string (test helper; wire content uses CRLF).
func readDotBody(r *bufio.Reader) (string, error) {
	var sb strings.Builder
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return "", err
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "." {
			break
		}
		if strings.HasPrefix(line, "..") {
			line = line[1:]
		}
		sb.WriteString(line)
		sb.WriteString("\n")
	}
	return sb.String(), nil
}

// readDotLines collects individual lines from a dot-terminated body,
// preserving order and stripping dot-stuffing.
func readDotLines(r *bufio.Reader) ([]string, error) {
	var out []string
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return nil, err
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "." {
			return out, nil
		}
		if strings.HasPrefix(line, "..") {
			line = line[1:]
		}
		out = append(out, line)
	}
}
