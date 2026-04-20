package server

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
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

	ref, raw, ok := srv.resolveByMsgID("<b@honeycomb.local>")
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
	ref, raw, ok := srv.resolveByMsgID(msgID)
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
}

func TestServer_Quit(t *testing.T) {
	srv := newServer(t)
	_, r, w := dialServer(t, srv)
	_ = readResp(t, r)

	writeCmd(t, w, "QUIT")
	assert.True(t, strings.HasPrefix(readResp(t, r), "205"))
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
