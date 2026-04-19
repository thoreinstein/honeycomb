package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/theappiary/honeycomb/internal/protocol"
)

// fakeNNTP is a tiny NNTP server that serves pre-staged articles by
// Message-ID and captures any articles POSTed to it. It exists only to
// exercise the runAgent/postVerbose wire path without depending on
// leafnode. Each honeycomb operation opens a fresh connection, so the
// server accepts connections in a loop until Close.
type fakeNNTP struct {
	addr     string
	listener net.Listener

	mu       sync.Mutex
	articles map[string]string // msgID → raw article text
	posted   []string          // captured articles, in POST order
}

func newFakeNNTP(t *testing.T) *fakeNNTP {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	f := &fakeNNTP{
		addr:     ln.Addr().String(),
		listener: ln,
		articles: map[string]string{},
	}

	go f.acceptLoop()

	t.Cleanup(func() {
		_ = ln.Close()
	})

	return f
}

func (f *fakeNNTP) acceptLoop() {
	for {
		conn, err := f.listener.Accept()
		if err != nil {
			return
		}
		go f.handle(conn)
	}
}

func (f *fakeNNTP) stage(msgID, article string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.articles[msgID] = article
}

func (f *fakeNNTP) postedArticles() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]string, len(f.posted))
	copy(out, f.posted)
	return out
}

func (f *fakeNNTP) handle(conn net.Conn) {
	defer conn.Close() //nolint:errcheck
	rw := bufio.NewReadWriter(bufio.NewReader(conn), bufio.NewWriter(conn))
	_, _ = fmt.Fprint(rw, "200 ready\r\n")
	_ = rw.Flush()

	for {
		line, err := rw.ReadString('\n')
		if err != nil {
			return
		}
		line = strings.TrimRight(line, "\r\n")

		switch {
		case strings.HasPrefix(line, "ARTICLE "):
			msgID := strings.TrimSpace(strings.TrimPrefix(line, "ARTICLE "))
			f.mu.Lock()
			art, ok := f.articles[msgID]
			f.mu.Unlock()
			if !ok {
				_, _ = fmt.Fprint(rw, "430 no such article\r\n")
				_ = rw.Flush()
				continue
			}
			_, _ = fmt.Fprintf(rw, "220 0 %s article\r\n", msgID)
			// Emit article with CRLF line endings and dot-stuffing.
			for _, l := range strings.Split(art, "\n") {
				l = strings.TrimRight(l, "\r")
				if strings.HasPrefix(l, ".") {
					l = "." + l
				}
				_, _ = fmt.Fprintf(rw, "%s\r\n", l)
			}
			_, _ = fmt.Fprint(rw, ".\r\n")
			_ = rw.Flush()

		case line == "POST":
			_, _ = fmt.Fprint(rw, "340 send article\r\n")
			_ = rw.Flush()
			var sb strings.Builder
			for {
				l, err := rw.ReadString('\n')
				if err != nil {
					return
				}
				l = strings.TrimRight(l, "\r\n")
				if l == "." {
					break
				}
				if strings.HasPrefix(l, "..") {
					l = l[1:]
				}
				sb.WriteString(l)
				sb.WriteString("\n")
			}
			f.mu.Lock()
			f.posted = append(f.posted, sb.String())
			f.mu.Unlock()
			_, _ = fmt.Fprint(rw, "240 article posted\r\n")
			_ = rw.Flush()

		case line == "QUIT":
			_, _ = fmt.Fprint(rw, "205 bye\r\n")
			_ = rw.Flush()
			return
		}
	}
}

// fakeIRCAddr returns the address of a goroutine that accepts TCP
// connections and discards input. runAgent's signalIRC is fire-and-
// forget, so we just need *something* to accept connections.
func fakeIRCAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close() //nolint:errcheck
				_, _ = io.Copy(io.Discard, c)
			}(conn)
		}
	}()
	t.Cleanup(func() { _ = ln.Close() })
	return ln.Addr().String()
}

// portOf splits "host:port" and returns the port string.
func portOf(t *testing.T, hostPort string) string {
	t.Helper()
	_, port, err := net.SplitHostPort(hostPort)
	require.NoError(t, err)
	return port
}

// installFakeGemini writes a shell script named "gemini" into dir that
// prints stdoutText to stdout, stderrText to stderr, and exits with
// exitCode. Input is drained so the subprocess doesn't deadlock on a
// pipe that honeycomb fills.
func installFakeGemini(t *testing.T, dir, stdoutText, stderrText string, exitCode int) {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("shell-script runner fake is POSIX-only")
	}
	stdoutFile := filepath.Join(dir, "gemini.stdout")
	stderrFile := filepath.Join(dir, "gemini.stderr")
	require.NoError(t, os.WriteFile(stdoutFile, []byte(stdoutText), 0o600))
	require.NoError(t, os.WriteFile(stderrFile, []byte(stderrText), 0o600))

	// The script drains stdin before exiting so honeycomb's writer on the
	// other end of the pipe sees a clean EOF rather than a broken pipe.
	script := fmt.Sprintf(`#!/bin/sh
cat >/dev/null
cat %s
cat %s >&2
exit %d
`, stdoutFile, stderrFile, exitCode)
	scriptPath := filepath.Join(dir, "gemini")
	require.NoError(t, os.WriteFile(scriptPath, []byte(script), 0o755))
}

// findByNewsgroup returns the first posted article whose Newsgroups header
// matches the given value. Distinguishing articles by newsgroup is more
// robust than substring-searching the body because stripHookNoise may not
// strip arbitrary stderr text, so the primary and verbose bodies can
// overlap.
func findByNewsgroup(articles []string, newsgroup string) (string, bool) {
	needle := "Newsgroups: " + newsgroup + "\n"
	for _, a := range articles {
		if strings.Contains(a, needle) {
			return a, true
		}
	}
	return "", false
}

func TestPostVerbose_PostsCorrectArticle(t *testing.T) {
	fake := newFakeNNTP(t)

	verboseID := "<verb-42@honeycomb.local>"
	primaryID := "<primary-7@honeycomb.local>"
	body := "raw stdout line\nraw stderr line\n"

	err := postVerbose(fake.addr, verboseID, "run-1", "TICKET-1", protocol.StageRefine, "testrepo", primaryID, "branch-1", "claude-haiku", body)
	require.NoError(t, err)

	// Allow the server goroutine to finish handling the POST/QUIT exchange
	// before asserting on captured state.
	require.Eventually(t, func() bool {
		return len(fake.postedArticles()) >= 1
	}, time.Second, 10*time.Millisecond)

	articles := fake.postedArticles()
	require.Len(t, articles, 1)
	posted := articles[0]

	// Headers should route the article to the verbose newsgroup and point
	// back at the primary via X-Honeycomb-Parent.
	assert.Contains(t, posted, "Newsgroups: honeycomb.testrepo.pipeline.verbose.refine")
	assert.Contains(t, posted, "Message-ID: "+verboseID)
	assert.Contains(t, posted, "X-Honeycomb-Parent: "+primaryID)
	assert.Contains(t, posted, "X-Honeycomb-Stage: refine")
	assert.Contains(t, posted, "X-Honeycomb-Run: run-1")
	assert.Contains(t, posted, "X-Honeycomb-Ticket: TICKET-1")
	assert.Contains(t, posted, "X-Honeycomb-Repo: testrepo")
	assert.Contains(t, posted, "X-Honeycomb-Status: complete") // verbose artifact itself is "complete"
	assert.Contains(t, posted, "X-Honeycomb-Branch: branch-1")
	assert.Contains(t, posted, "X-Honeycomb-Model: claude-haiku")

	// Body must carry the raw output verbatim so debuggers see exactly
	// what the subprocess emitted.
	assert.Contains(t, posted, "raw stdout line")
	assert.Contains(t, posted, "raw stderr line")
}

// buildAssignmentArticle assembles a full NNTP article suitable for the
// fake server to return when hc agent calls fetchArticle. We round-trip
// through FormatArticle so header format/order mirrors production.
func buildAssignmentArticle(t *testing.T, msgID, resultID, promptPath, runner, repo string, verbose bool) string {
	t.Helper()
	a := protocol.Article{
		From:       "hc-pipeline@honeycomb.local",
		Newsgroups: protocol.Newsgroup(repo, protocol.StageRefine),
		Subject:    "[refine] run-verbose assigned",
		MessageID:  msgID,
		Date:       time.Now().Format(time.RFC1123Z),
		Stage:      protocol.StageRefine,
		RunID:      "run-verbose",
		TicketID:   "TICKET-VERB",
		Status:     protocol.StatusAssigned,
		Repo:       repo,
		Prompt:     promptPath,
		ResultID:   resultID,
		Runner:     runner,
		Branch:     "branch-verbose",
		Verbose:    verbose,
		Body:       "spec input body\n",
	}
	raw, err := protocol.FormatArticle(a)
	require.NoError(t, err)
	return raw
}

func TestRunAgent_VerbosePostsBothArticlesOnFailure(t *testing.T) {
	// Substrate fakes. runAgent opens separate NNTP connections for the
	// assignment fetch, primary post, and verbose post; the fake server
	// handles all three.
	nntpFake := newFakeNNTP(t)
	ircAddr := fakeIRCAddr(t)

	// Fake runner that emits content on BOTH stdout and stderr and exits
	// non-zero — exactly the scenario verbose capture is designed for:
	// preserving chain-of-thought when the subprocess dies.
	binDir := t.TempDir()
	installFakeGemini(t, binDir,
		"partial stdout chain of thought\n",
		"fatal stderr trace\n",
		2,
	)
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	// Point config.Resolve at the fakes. Env vars win over any user/repo
	// config.toml in the cascade.
	t.Setenv("HONEYCOMB_NNTP_PORT", portOf(t, nntpFake.addr))
	t.Setenv("HONEYCOMB_IRC_PORT", portOf(t, ircAddr))

	// Stage an assignment article the fake server can serve.
	promptPath := filepath.Join(t.TempDir(), "prompt.md")
	require.NoError(t, os.WriteFile(promptPath, []byte("You are an agent."), 0o600))

	assignmentID := "<assn-verbose-fail@honeycomb.local>"
	primaryID := "<primary-verbose-fail@honeycomb.local>"
	nntpFake.stage(assignmentID, buildAssignmentArticle(t, assignmentID, primaryID, promptPath, "gemini", "testrepo", true))

	// Exercise the path under review. Should surface the runner failure
	// back to the caller; both NNTP articles should be posted.
	err := runAgent(context.Background(), assignmentID, false)
	require.Error(t, err, "runner exit code 2 must propagate")
	assert.Contains(t, err.Error(), "runner gemini")

	// Wait for the verbose post (second POST) to be captured before
	// asserting. Without this we race the server goroutine.
	require.Eventually(t, func() bool {
		return len(nntpFake.postedArticles()) >= 2
	}, 2*time.Second, 10*time.Millisecond,
		"both primary and verbose articles must be posted when runner fails")

	articles := nntpFake.postedArticles()

	// Primary article: failure status, references the pre-assigned result ID,
	// no raw stdout/stderr inlined (that lives in the verbose article).
	primary, ok := findByNewsgroup(articles, "honeycomb.testrepo.pipeline.refine")
	require.True(t, ok, "primary failure article must be posted to the stage newsgroup")
	assert.Contains(t, primary, "Message-ID: "+primaryID)
	assert.Contains(t, primary, "X-Honeycomb-Status: failed")
	assert.Contains(t, primary, "Stage failed:")
	assert.NotContains(t, primary, "partial stdout chain of thought",
		"primary failure body should not inline raw output when verbose capture is on — that lives in the verbose article")

	// Verbose article: routed to verbose newsgroup, linked to primary,
	// carries BOTH stdout and stderr from CombinedOutput.
	verbose, ok := findByNewsgroup(articles, "honeycomb.testrepo.pipeline.verbose.refine")
	require.True(t, ok, "verbose article must be posted to the verbose newsgroup")
	assert.Contains(t, verbose, "X-Honeycomb-Parent: "+primaryID,
		"verbose article must link back to the primary failure article")
	assert.Contains(t, verbose, "partial stdout chain of thought",
		"verbose body must carry stdout captured via CombinedOutput")
	assert.Contains(t, verbose, "fatal stderr trace",
		"verbose body must carry stderr captured via CombinedOutput — this is the whole point of the feature")
}

func TestRunAgent_VerbosePostsBothArticlesOnSuccess(t *testing.T) {
	nntpFake := newFakeNNTP(t)
	ircAddr := fakeIRCAddr(t)

	// Fake runner that emits raw output to both streams and exits
	// successfully. Primary article gets the stripped output; verbose
	// article gets the raw combined output including the stderr trace.
	binDir := t.TempDir()
	installFakeGemini(t, binDir,
		"## Result\n\nsome content\n",
		"internal trace: thinking about the problem\n",
		0,
	)
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	t.Setenv("HONEYCOMB_NNTP_PORT", portOf(t, nntpFake.addr))
	t.Setenv("HONEYCOMB_IRC_PORT", portOf(t, ircAddr))

	promptPath := filepath.Join(t.TempDir(), "prompt.md")
	require.NoError(t, os.WriteFile(promptPath, []byte("You are an agent."), 0o600))

	assignmentID := "<assn-verbose-ok@honeycomb.local>"
	primaryID := "<primary-verbose-ok@honeycomb.local>"
	nntpFake.stage(assignmentID, buildAssignmentArticle(t, assignmentID, primaryID, promptPath, "gemini", "testrepo", true))

	err := runAgent(context.Background(), assignmentID, false)
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		return len(nntpFake.postedArticles()) >= 2
	}, 2*time.Second, 10*time.Millisecond,
		"both primary and verbose articles must be posted on success")

	articles := nntpFake.postedArticles()

	primary, ok := findByNewsgroup(articles, "honeycomb.testrepo.pipeline.refine")
	require.True(t, ok, "primary success article must be posted to the stage newsgroup")
	assert.Contains(t, primary, "Message-ID: "+primaryID)
	assert.Contains(t, primary, "X-Honeycomb-Status: complete")
	assert.Contains(t, primary, "## Result",
		"primary body must carry the stripped output from stdout")

	verbose, ok := findByNewsgroup(articles, "honeycomb.testrepo.pipeline.verbose.refine")
	require.True(t, ok, "verbose article must be posted to the verbose newsgroup")
	assert.Contains(t, verbose, "X-Honeycomb-Parent: "+primaryID)
	assert.Contains(t, verbose, "internal trace: thinking about the problem",
		"verbose body must carry the stderr trace captured via CombinedOutput")
}

func TestRunAgent_NonVerboseDoesNotPostVerboseArticle(t *testing.T) {
	// Guards the invariant that the verbose article is only emitted when
	// the assignment opts in. Regression cover for a future change that
	// accidentally posts a second article unconditionally.
	nntpFake := newFakeNNTP(t)
	ircAddr := fakeIRCAddr(t)

	binDir := t.TempDir()
	installFakeGemini(t, binDir, "## Result\n\nsome content\n", "ignored stderr\n", 0)
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("HONEYCOMB_NNTP_PORT", portOf(t, nntpFake.addr))
	t.Setenv("HONEYCOMB_IRC_PORT", portOf(t, ircAddr))

	promptPath := filepath.Join(t.TempDir(), "prompt.md")
	require.NoError(t, os.WriteFile(promptPath, []byte("You are an agent."), 0o600))

	assignmentID := "<assn-nonverbose@honeycomb.local>"
	primaryID := "<primary-nonverbose@honeycomb.local>"
	nntpFake.stage(assignmentID, buildAssignmentArticle(t, assignmentID, primaryID, promptPath, "gemini", "testrepo", false))

	err := runAgent(context.Background(), assignmentID, false)
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		return len(nntpFake.postedArticles()) >= 1
	}, 2*time.Second, 10*time.Millisecond)

	// Give the server a brief window to finish any straggling POST —
	// if a buggy implementation posts a verbose article, we want to see it.
	time.Sleep(50 * time.Millisecond)

	articles := nntpFake.postedArticles()
	assert.Len(t, articles, 1, "only primary article should be posted when verbose is off")
	for _, a := range articles {
		assert.NotContains(t, a, "pipeline.verbose.", "no article should route to the verbose newsgroup when verbose is off")
	}
}
