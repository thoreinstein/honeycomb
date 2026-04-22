package main

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/theappiary/honeycomb/internal/nntp"
	"github.com/theappiary/honeycomb/internal/protocol"
)

// fakeKnowledgeServer is a scripted NNTP server backed by net.Pipe pairs.
// FetchRecentKnowledge goes through brokerPoster.dialKnowledge, which we
// override here to return an *nntp.Client wired to an in-process goroutine
// — no TCP socket, no listener, no localhost bind. The review runner's
// sandbox forbids binding 127.0.0.1:0, so the previous real-TCP approach
// failed there; this refactor keeps the tests untagged and hermetic.
//
// The server understands just the commands FetchRecentKnowledge issues:
// GROUP, XHDR, ARTICLE (by number), QUIT. Responses are looked up by
// command token and, for ARTICLE, by numeric argument.
type fakeKnowledgeServer struct {
	groupResponse   string            // e.g. "211 3 1 3 honeycomb.myapp.knowledge"
	xhdrByHeader    map[string]string // header name -> full 221+body payload (incl. trailing ".")
	articleByNumber map[int]string    // article number -> full 220+article payload (incl. trailing ".")

	// stallOn is a set of command tokens (the first whitespace-separated
	// word of the client's request, e.g. "XHDR" or "ARTICLE") where the
	// server should read the request but deliberately never write a
	// response. Used by deadline-propagation tests to simulate a
	// substrate that is healthy up through some point and then wedges
	// mid-conversation. The goroutine parks on s.shutdown until the
	// test's t.Cleanup fires, so no leaks even when the client has
	// already returned from its (failed) read.
	stallOn map[string]bool

	mu       sync.Mutex
	dialed   int // how many times dial() was invoked, for assertions if needed
	wg       sync.WaitGroup
	shutdown chan struct{}
}

func newFakeKnowledgeServer() *fakeKnowledgeServer {
	return &fakeKnowledgeServer{
		xhdrByHeader:    map[string]string{},
		articleByNumber: map[int]string{},
		shutdown:        make(chan struct{}),
	}
}

// dial is a drop-in for brokerPoster.dialKnowledge. Each call spawns a
// fresh net.Pipe pair and a goroutine that serves the scripted responses
// on the server side. The returned *nntp.Client is wired to the client
// side and is the caller's responsibility to close (FetchRecentKnowledge
// does so via defer).
func (s *fakeKnowledgeServer) dial(_ context.Context, _ string) (*nntp.Client, error) {
	s.mu.Lock()
	s.dialed++
	s.mu.Unlock()

	serverConn, clientConn := net.Pipe()
	s.wg.Go(func() {
		s.serve(serverConn)
	})
	c, err := nntp.NewClient(clientConn)
	if err != nil {
		_ = clientConn.Close()
		_ = serverConn.Close()
		return nil, err
	}
	return c, nil
}

// stop tears down any in-flight serve goroutines. Safe to call multiple
// times; wired into t.Cleanup so tests can't leak goroutines between cases.
func (s *fakeKnowledgeServer) stop() {
	select {
	case <-s.shutdown:
		// already closed
	default:
		close(s.shutdown)
	}
	s.wg.Wait()
}

func (s *fakeKnowledgeServer) serve(conn net.Conn) {
	defer conn.Close() //nolint:errcheck
	rw := bufio.NewReadWriter(bufio.NewReader(conn), bufio.NewWriter(conn))
	_, _ = fmt.Fprint(rw, "200 ready\r\n")
	_ = rw.Flush()
	for {
		// Cheap cooperative shutdown: if the test has torn down the
		// server we bail before blocking on the next read.
		select {
		case <-s.shutdown:
			return
		default:
		}
		line, err := rw.ReadString('\n')
		if err != nil {
			return
		}
		cmd := strings.TrimRight(line, "\r\n")
		// stallOn check runs before the command dispatch: the request
		// has already been read off the wire, but we never write a
		// reply. The goroutine parks on shutdown so it doesn't leak —
		// when the test teardown closes s.shutdown the goroutine
		// returns and conn.Close fires via defer. Meanwhile the
		// client, which has SetDeadline on its end of the pipe, will
		// see its next read error out with i/o timeout; that's the
		// exact failure mode the deadline contract is protecting.
		cmdTok, _, _ := strings.Cut(cmd, " ")
		if s.stallOn[cmdTok] {
			<-s.shutdown
			return
		}
		switch {
		case strings.HasPrefix(cmd, "GROUP "):
			_, _ = fmt.Fprintf(rw, "%s\r\n", s.groupResponse)
		case strings.HasPrefix(cmd, "XHDR "):
			// "XHDR <header> <range>".
			rest := strings.TrimPrefix(cmd, "XHDR ")
			header, _, _ := strings.Cut(rest, " ")
			if payload, ok := s.xhdrByHeader[header]; ok {
				_, _ = fmt.Fprint(rw, payload)
			} else {
				_, _ = fmt.Fprint(rw, "221 no hits\r\n.\r\n")
			}
		case strings.HasPrefix(cmd, "ARTICLE "):
			rest := strings.TrimPrefix(cmd, "ARTICLE ")
			num, err := strconv.Atoi(strings.TrimSpace(rest))
			if err != nil {
				_, _ = fmt.Fprint(rw, "501 bad arg\r\n")
				break
			}
			if payload, ok := s.articleByNumber[num]; ok {
				_, _ = fmt.Fprint(rw, payload)
			} else {
				_, _ = fmt.Fprint(rw, "423 no such article in group\r\n")
			}
		case strings.HasPrefix(cmd, "QUIT"):
			_, _ = fmt.Fprint(rw, "205 bye\r\n")
			_ = rw.Flush()
			return
		default:
			_, _ = fmt.Fprint(rw, "500 unknown\r\n")
		}
		_ = rw.Flush()
	}
}

// newFakeKnowledgeServerForTest constructs a fake bound to t.Cleanup so
// goroutines don't leak across test cases.
func newFakeKnowledgeServerForTest(t *testing.T) *fakeKnowledgeServer {
	t.Helper()
	s := newFakeKnowledgeServer()
	t.Cleanup(s.stop)
	return s
}

// buildKnowledgeArticle builds a full "220 <num> <msgid> article"
// response payload including the article body and the dot terminator,
// suitable for stuffing into fakeKnowledgeServer.articleByNumber.
// The Article itself is constructed from the supplied fields so tests
// stay focused on the knowledge-fetch path rather than article shape.
func buildKnowledgeArticle(t *testing.T, num int, msgID, subject, knowledgeType, body string) string {
	t.Helper()
	a := protocol.Article{
		From:          "compound@honeycomb.local",
		Newsgroups:    "honeycomb.myapp.knowledge",
		Subject:       subject,
		MessageID:     msgID,
		Date:          "Wed, 26 Mar 2026 14:30:00 -0500",
		Stage:         protocol.StageCompound,
		RunID:         "run-a1b2",
		TicketID:      "hc-8vk",
		Status:        protocol.StatusComplete,
		Repo:          "myapp",
		KnowledgeType: knowledgeType,
		Body:          body,
	}
	raw, err := protocol.FormatArticle(a)
	require.NoError(t, err)
	return fmt.Sprintf("220 %d %s article\r\n%s\r\n.\r\n", num, msgID, raw)
}

// xhdrPayload formats an XHDR multi-line response. Entries are emitted
// in ascending article-number order — the fetcher doesn't require any
// particular XHDR order, but deterministic test output is easier to
// diff when a test fails.
func xhdrPayload(entries map[int]string) string {
	var b strings.Builder
	b.WriteString("221 headers follow\r\n")
	nums := make([]int, 0, len(entries))
	for n := range entries {
		nums = append(nums, n)
	}
	sort.Ints(nums)
	for _, n := range nums {
		fmt.Fprintf(&b, "%d %s\r\n", n, entries[n])
	}
	b.WriteString(".\r\n")
	return b.String()
}

// newPoster returns a brokerPoster wired to the fake. addr is a sentinel
// — dialKnowledge short-circuits before the address is used.
func newPoster(s *fakeKnowledgeServer) *brokerPoster {
	return &brokerPoster{addr: "fake://knowledge", dialKnowledge: s.dial}
}

// TestFetchRecentKnowledge_ReturnsReverseChronological pins the
// ordering contract: the newest article (highest number in the group)
// must appear first in the returned slice. Stage prompts iterate this
// slice front-to-back expecting "most recent first".
func TestFetchRecentKnowledge_ReturnsReverseChronological(t *testing.T) {
	srv := newFakeKnowledgeServerForTest(t)
	srv.groupResponse = "211 3 1 3 honeycomb.myapp.knowledge"
	srv.xhdrByHeader[protocol.HeaderKnowledgeType] = xhdrPayload(map[int]string{
		1: "Pattern",
		2: "Trap",
		3: "Pattern",
	})
	srv.articleByNumber[1] = buildKnowledgeArticle(t, 1, "<k1@honeycomb.local>", "Pattern: First", "Pattern", "first body")
	srv.articleByNumber[2] = buildKnowledgeArticle(t, 2, "<k2@honeycomb.local>", "Trap: Second", "Trap", "second body")
	srv.articleByNumber[3] = buildKnowledgeArticle(t, 3, "<k3@honeycomb.local>", "Pattern: Third", "Pattern", "third body")

	p := newPoster(srv)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	got, err := p.FetchRecentKnowledge(ctx, "myapp", 10, nil)
	require.NoError(t, err)
	require.Len(t, got, 3)
	assert.Equal(t, "<k3@honeycomb.local>", got[0].MessageID)
	assert.Equal(t, "<k2@honeycomb.local>", got[1].MessageID)
	assert.Equal(t, "<k1@honeycomb.local>", got[2].MessageID)
}

// TestFetchRecentKnowledge_RespectsLimit verifies the fetcher stops
// after accumulating `limit` matches even when more articles are
// available. Callers that want a short context window (e.g. "show
// me the three most recent patterns") rely on this.
func TestFetchRecentKnowledge_RespectsLimit(t *testing.T) {
	srv := newFakeKnowledgeServerForTest(t)
	srv.groupResponse = "211 5 1 5 honeycomb.myapp.knowledge"
	srv.xhdrByHeader[protocol.HeaderKnowledgeType] = xhdrPayload(map[int]string{
		1: "Pattern", 2: "Pattern", 3: "Pattern", 4: "Pattern", 5: "Pattern",
	})
	for i := 1; i <= 5; i++ {
		srv.articleByNumber[i] = buildKnowledgeArticle(t,
			i,
			fmt.Sprintf("<k%d@honeycomb.local>", i),
			fmt.Sprintf("Pattern: Article %d", i),
			"Pattern",
			fmt.Sprintf("body %d", i),
		)
	}

	p := newPoster(srv)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	got, err := p.FetchRecentKnowledge(ctx, "myapp", 2, nil)
	require.NoError(t, err)
	require.Len(t, got, 2)
	assert.Equal(t, "<k5@honeycomb.local>", got[0].MessageID)
	assert.Equal(t, "<k4@honeycomb.local>", got[1].MessageID)
}

// TestFetchRecentKnowledge_FilterByType verifies the typeFilter
// parameter selects only articles with the matching
// X-Honeycomb-Knowledge-Type. Other types are skipped silently.
func TestFetchRecentKnowledge_FilterByType(t *testing.T) {
	srv := newFakeKnowledgeServerForTest(t)
	srv.groupResponse = "211 4 1 4 honeycomb.myapp.knowledge"
	srv.xhdrByHeader[protocol.HeaderKnowledgeType] = xhdrPayload(map[int]string{
		1: "Pattern",
		2: "Trap",
		3: "Pattern",
		4: "ArchitecturalTruth",
	})
	srv.xhdrByHeader["Subject"] = xhdrPayload(map[int]string{
		1: "Pattern: One", 2: "Trap: Two", 3: "Pattern: Three", 4: "ArchitecturalTruth: Four",
	})
	srv.articleByNumber[1] = buildKnowledgeArticle(t, 1, "<k1@honeycomb.local>", "Pattern: One", "Pattern", "b1")
	srv.articleByNumber[2] = buildKnowledgeArticle(t, 2, "<k2@honeycomb.local>", "Trap: Two", "Trap", "b2")
	srv.articleByNumber[3] = buildKnowledgeArticle(t, 3, "<k3@honeycomb.local>", "Pattern: Three", "Pattern", "b3")
	srv.articleByNumber[4] = buildKnowledgeArticle(t, 4, "<k4@honeycomb.local>", "ArchitecturalTruth: Four", "ArchitecturalTruth", "b4")

	p := newPoster(srv)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	got, err := p.FetchRecentKnowledge(ctx, "myapp", 10, []string{"Pattern"})
	require.NoError(t, err)
	require.Len(t, got, 2)
	assert.Equal(t, "<k3@honeycomb.local>", got[0].MessageID)
	assert.Equal(t, "<k1@honeycomb.local>", got[1].MessageID)
}

// TestFetchRecentKnowledge_HeaderIsAuthoritative pins the rule that the
// modern X-Honeycomb-Knowledge-Type header takes precedence over the
// Subject prefix when both are present. An article tagged "Trap" whose
// subject line starts with "Pattern:" (a defensible cross-reference
// naming convention) must NOT match a "Pattern" filter — the header is
// the producer's explicit self-classification and is authoritative.
// Regression guard: the first implementation fell through to subject
// matching when the header didn't match, producing false positives.
func TestFetchRecentKnowledge_HeaderIsAuthoritative(t *testing.T) {
	srv := newFakeKnowledgeServerForTest(t)
	srv.groupResponse = "211 2 1 2 honeycomb.myapp.knowledge"
	// Both articles advertise "Trap" in the header but one has a subject
	// starting with "Pattern:". The Pattern filter must return zero hits.
	srv.xhdrByHeader[protocol.HeaderKnowledgeType] = xhdrPayload(map[int]string{
		1: "Trap",
		2: "Trap",
	})
	srv.xhdrByHeader["Subject"] = xhdrPayload(map[int]string{
		1: "Trap: straightforward",
		2: "Pattern: cross-referenced from a trap", // misleading subject
	})
	srv.articleByNumber[1] = buildKnowledgeArticle(t, 1, "<k1@honeycomb.local>", "Trap: straightforward", "Trap", "b1")
	srv.articleByNumber[2] = buildKnowledgeArticle(t, 2, "<k2@honeycomb.local>", "Pattern: cross-referenced from a trap", "Trap", "b2")

	p := newPoster(srv)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	got, err := p.FetchRecentKnowledge(ctx, "myapp", 10, []string{"Pattern"})
	require.NoError(t, err)
	assert.Empty(t, got, "header-authoritative filter must not match via subject when header disagrees")

	// Sanity: both articles DO match a "Trap" filter because their header says so.
	got, err = p.FetchRecentKnowledge(ctx, "myapp", 10, []string{"Trap"})
	require.NoError(t, err)
	require.Len(t, got, 2)
	assert.Equal(t, "<k2@honeycomb.local>", got[0].MessageID)
	assert.Equal(t, "<k1@honeycomb.local>", got[1].MessageID)
}

// TestFetchRecentKnowledge_LegacySubjectPrefix verifies backward
// compatibility: articles that predate the X-Honeycomb-Knowledge-Type
// header still need to be classified from their Subject line so a
// freshly-written knowledge base can coexist with legacy entries.
func TestFetchRecentKnowledge_LegacySubjectPrefix(t *testing.T) {
	srv := newFakeKnowledgeServerForTest(t)
	srv.groupResponse = "211 3 1 3 honeycomb.myapp.knowledge"
	// No header on articles 1 and 2 — simulate legacy entries.
	srv.xhdrByHeader[protocol.HeaderKnowledgeType] = xhdrPayload(map[int]string{
		3: "Trap",
	})
	srv.xhdrByHeader["Subject"] = xhdrPayload(map[int]string{
		1: "Pattern: Legacy one",
		2: "Trap: Legacy two",
		3: "Trap: Modern",
	})
	srv.articleByNumber[1] = buildKnowledgeArticle(t, 1, "<k1@honeycomb.local>", "Pattern: Legacy one", "", "legacy pattern")
	srv.articleByNumber[2] = buildKnowledgeArticle(t, 2, "<k2@honeycomb.local>", "Trap: Legacy two", "", "legacy trap")
	srv.articleByNumber[3] = buildKnowledgeArticle(t, 3, "<k3@honeycomb.local>", "Trap: Modern", "Trap", "modern trap")

	p := newPoster(srv)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	got, err := p.FetchRecentKnowledge(ctx, "myapp", 10, []string{"Trap"})
	require.NoError(t, err)
	require.Len(t, got, 2)
	assert.Equal(t, "<k3@honeycomb.local>", got[0].MessageID) // modern
	assert.Equal(t, "<k2@honeycomb.local>", got[1].MessageID) // legacy
}

// TestFetchRecentKnowledge_EmptyGroup verifies an empty knowledge
// group returns (nil, nil). The fetcher is advisory, so a repo whose
// compound stage has never produced output must not make the pipeline
// fail — downstream stages simply see "no prior knowledge".
func TestFetchRecentKnowledge_EmptyGroup(t *testing.T) {
	srv := newFakeKnowledgeServerForTest(t)
	srv.groupResponse = "211 0 1 0 honeycomb.myapp.knowledge"

	p := newPoster(srv)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	got, err := p.FetchRecentKnowledge(ctx, "myapp", 10, nil)
	require.NoError(t, err)
	assert.Empty(t, got)
}

// TestFetchRecentKnowledge_MissingGroup verifies a 411 "no such group"
// response degrades to (nil, nil) rather than an error — freshly
// initialised repos that haven't run a compound stage yet should not
// break calling stages.
func TestFetchRecentKnowledge_MissingGroup(t *testing.T) {
	srv := newFakeKnowledgeServerForTest(t)
	srv.groupResponse = "411 no such group"

	p := newPoster(srv)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	got, err := p.FetchRecentKnowledge(ctx, "myapp", 10, nil)
	require.NoError(t, err)
	assert.Empty(t, got)
}

// stallingDial returns a brokerPoster.dialKnowledge-compatible hook
// whose server-side goroutine sends the NNTP greeting, then stops
// responding entirely. Reads on the server side are drained (to unblock
// the client's bufio.Writer flush on slow kernels) but no response is
// ever written back, so the client's first command after the greeting —
// GROUP — will never see a reply. The returned stop function tears
// down the goroutine so tests can't leak it across cases.
//
// This exists to cover the context/deadline-propagation bug described
// in review: without nc.SetDeadline(deadline), the read for GROUP's
// 211 response would hang forever on a wedged substrate even though
// the call's context deadline has passed. With SetDeadline wired up,
// the net.Pipe conn (which honours deadlines since Go 1.10) returns
// an i/o timeout and FetchRecentKnowledge surfaces a real error.
func stallingDial(t *testing.T) func(ctx context.Context, addr string) (*nntp.Client, error) {
	t.Helper()
	var wg sync.WaitGroup
	stop := make(chan struct{})
	t.Cleanup(func() {
		close(stop)
		wg.Wait()
	})
	return func(_ context.Context, _ string) (*nntp.Client, error) {
		serverConn, clientConn := net.Pipe()
		wg.Go(func() {
			defer serverConn.Close() //nolint:errcheck
			rw := bufio.NewReadWriter(bufio.NewReader(serverConn), bufio.NewWriter(serverConn))
			_, _ = fmt.Fprint(rw, "200 ready\r\n")
			_ = rw.Flush()
			// Drain until the test tears us down, but NEVER reply.
			// The drain goroutine unblocks the client's writer on
			// systems where net.Pipe's internal buffer is small;
			// without it, the client's Flush could wedge waiting
			// for the server to read, masking the bug this test
			// is trying to expose (i.e. the fetcher should fail on
			// the _read_ of the response, not the _write_ of the
			// request). The drain runs in its own goroutine so
			// the stop signal can kick us out even if the client
			// never writes another byte.
			drainDone := make(chan struct{})
			go func() {
				defer close(drainDone)
				buf := make([]byte, 512)
				for {
					if _, err := serverConn.Read(buf); err != nil {
						return
					}
				}
			}()
			select {
			case <-stop:
			case <-drainDone:
			}
		})
		c, err := nntp.NewClient(clientConn)
		if err != nil {
			_ = clientConn.Close()
			_ = serverConn.Close()
			return nil, err
		}
		return c, nil
	}
}

// TestFetchRecentKnowledge_StallingServerRespectsDeadline pins the
// context/deadline contract: a server that accepts the dial and sends
// the greeting but then fails to respond to GROUP must not hang the
// fetcher indefinitely. The context carries a short deadline; the
// fetcher must bind that deadline to the underlying connection
// (nc.SetDeadline) so the read returns an i/o timeout instead of
// blocking forever.
//
// Regression guard: the first implementation only applied the deadline
// to the TCP dial via context.WithDeadline; subsequent reads (Group,
// XHDR, ArticleByNumber) were unbounded and a wedged substrate would
// hang the caller despite the function's stated timeout behavior.
func TestFetchRecentKnowledge_StallingServerRespectsDeadline(t *testing.T) {
	p := &brokerPoster{
		addr:          "fake://stall",
		dialKnowledge: stallingDial(t),
	}
	// 200ms is long enough to exclude CI scheduler jitter (each
	// net.Pipe read is instant once the deadline fires) but short
	// enough that a regression — reads unbounded by the context —
	// would wedge the test well past its own timeout.
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()

	start := time.Now()
	got, err := p.FetchRecentKnowledge(ctx, "myapp", 10, nil)
	elapsed := time.Since(start)

	require.Error(t, err, "stalling server must surface an error once the deadline fires")
	assert.Empty(t, got)
	// Give generous headroom (5x the deadline) over the 200ms window
	// to absorb scheduler jitter while still catching a regression
	// where reads are fully unbounded (which would wedge to context
	// parent's 30s dead-man timer or run-timeout).
	assert.Less(t, elapsed, time.Second, "fetcher must return promptly after deadline, not wait for a response")
}

// TestFetchRecentKnowledge_StallOnXHDRRespectsDeadline pins that a
// substrate which answers GROUP but then wedges on XHDR must surface
// a timeout error rather than silently degrading to "no articles". The
// production code at the XHDR call site branches between (a) a server
// that legitimately doesn't know the header — fall through to Subject
// classification and keep serving the caller — and (b) a server that
// stalled mid-conversation — surface the error. This test pins (b) so
// a future regression that collapses both cases into "swallow and
// continue" is caught by CI.
//
// Regression guard: the first deadline fix only bound the GROUP read;
// XHDR errors were dropped unconditionally, so a server that replied
// to GROUP but hung on XHDR would block until SetDeadline fired,
// return an i/o timeout that the fetcher then quietly masked as
// "header absent", and hand the caller (nil, nil) — indistinguishable
// from a healthy empty group.
func TestFetchRecentKnowledge_StallOnXHDRRespectsDeadline(t *testing.T) {
	srv := newFakeKnowledgeServerForTest(t)
	srv.groupResponse = "211 3 1 3 honeycomb.myapp.knowledge"
	srv.stallOn = map[string]bool{"XHDR": true}

	p := newPoster(srv)
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()

	start := time.Now()
	got, err := p.FetchRecentKnowledge(ctx, "myapp", 10, []string{"Pattern"})
	elapsed := time.Since(start)

	require.Error(t, err, "stalling XHDR must surface an error once the deadline fires")
	assert.Empty(t, got, "stalling XHDR must not return a quiet empty result")
	assert.Contains(t, err.Error(), "XHDR", "surfaced error must name the XHDR step so operators can locate the wedge")
	// Same 5x headroom rationale as the GROUP-stall test: catches a
	// regression where XHDR reads are fully unbounded (which would
	// wedge well past this assertion even on a slow CI runner).
	assert.Less(t, elapsed, time.Second, "fetcher must return promptly after deadline, not wait for an XHDR response")
}

// TestFetchRecentKnowledge_StallOnArticleRespectsDeadline pins the same
// contract one layer deeper: GROUP and XHDR complete normally, then the
// server stalls on the ARTICLE read. The walk loop must distinguish a
// timed-out body fetch (substrate wedged — surface it) from a missing
// article (expiry / compaction — keep scanning). An empty result set
// after a stalled ARTICLE must not be silently returned as "no prior
// knowledge"; it must come back as an error so the caller knows the
// substrate itself is the reason they have nothing to work with.
//
// Regression guard: the first deadline fix left `if err != nil { continue }`
// on the ArticleByNumber call site, so an i/o timeout during body read
// was silently treated the same as 423 "no such article in group".
// With no type filter set, the walk would then exhaust its scan window
// and return (nil, nil) — the exact "quiet wedge" the review called
// out.
func TestFetchRecentKnowledge_StallOnArticleRespectsDeadline(t *testing.T) {
	srv := newFakeKnowledgeServerForTest(t)
	// count=1, first=3, last=3: the scan window collapses to a single
	// article number. We choose this shape deliberately — with only one
	// ARTICLE to try, a pre-fix that does `continue` on the timeout
	// exits the walk loop immediately (the next iteration's `num >= lo`
	// check short-circuits) and returns (out=nil, err=nil). That is the
	// exact "partial or empty results with nil error after the deadline
	// fires" pathology the review called out, so the require.Error
	// assertion below pins it. Larger scan windows would let the walk's
	// top-of-loop ctx.Err() check surface *some* error on the next
	// iteration, which would pass require.Error while still letting the
	// regression ship — we want this test to fail hard.
	srv.groupResponse = "211 1 3 3 honeycomb.myapp.knowledge"
	// The type XHDR must succeed: otherwise the walk would skip every
	// article on a filter mismatch and we'd never reach ArticleByNumber.
	// We populate it even with no typeFilter because the fetcher always
	// issues the type XHDR — the filter only gates the Subject XHDR.
	srv.xhdrByHeader[protocol.HeaderKnowledgeType] = xhdrPayload(map[int]string{
		3: "Pattern",
	})
	srv.stallOn = map[string]bool{"ARTICLE": true}

	p := newPoster(srv)
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()

	start := time.Now()
	got, err := p.FetchRecentKnowledge(ctx, "myapp", 10, nil)
	elapsed := time.Since(start)

	require.Error(t, err, "stalling ARTICLE must surface an error once the deadline fires")
	assert.Empty(t, got, "stalling ARTICLE with no collected bodies must not return a quiet empty result")
	assert.Contains(t, err.Error(), "ARTICLE", "surfaced error must name the ARTICLE step so operators can locate the wedge")
	assert.Less(t, elapsed, time.Second, "fetcher must return promptly after deadline, not wait for an ARTICLE response")
}

// TestFetchRecentKnowledge_CancelledContextReturnsError pins the
// cancellation contract: a caller that cancels its context before
// calling FetchRecentKnowledge receives a wrapped error immediately,
// without attempting to dial. The error is wrapped with operation
// context per the project style rule (no bare ctx.Err returns).
func TestFetchRecentKnowledge_CancelledContextReturnsError(t *testing.T) {
	p := &brokerPoster{addr: "fake://unused"} // dialKnowledge nil — never called
	ctx, cancel := context.WithCancel(t.Context())
	cancel() // pre-cancel so Deadline() reports no deadline but Err() reports cancelled

	// Use an already-elapsed deadline to trigger the pre-dial check.
	ctx2, cancel2 := context.WithDeadline(ctx, time.Now().Add(-1*time.Second))
	defer cancel2()

	got, err := p.FetchRecentKnowledge(ctx2, "myapp", 10, nil)
	require.Error(t, err)
	assert.Empty(t, got)
	assert.Contains(t, err.Error(), "fetch knowledge", "error must be wrapped with operation context")
}

// TestFetchRecentKnowledge_RejectsInvalidRepo verifies command-injection
// hardening: a repo name containing CRLF or control characters is
// rejected before it reaches the wire. Otherwise a hostile repo could
// smuggle a second NNTP command onto the connection. No dial is
// attempted, so no fake server is required.
func TestFetchRecentKnowledge_RejectsInvalidRepo(t *testing.T) {
	p := &brokerPoster{addr: "fake://unused"} // dialKnowledge nil — never called
	ctx, cancel := context.WithTimeout(t.Context(), 1*time.Second)
	defer cancel()

	_, err := p.FetchRecentKnowledge(ctx, "bad\r\nGROUP evil", 1, nil)
	require.Error(t, err)
}

// TestFetchRecentKnowledge_RejectsUnknownTypeFilter verifies that a typo
// in the type filter surfaces as an explicit error instead of silently
// matching nothing. Pipeline stages prepend prior art by calling this
// helper with a hard-coded filter string; a copy-paste typo like
// "Patern" would otherwise return (nil, nil) and be hard to diagnose.
// No dial is attempted — the validation runs before any network I/O.
func TestFetchRecentKnowledge_RejectsUnknownTypeFilter(t *testing.T) {
	p := &brokerPoster{addr: "fake://unused"}
	ctx, cancel := context.WithTimeout(t.Context(), 1*time.Second)
	defer cancel()

	_, err := p.FetchRecentKnowledge(ctx, "honeycomb", 1, []string{"Patern"})
	require.Error(t, err)
	require.Contains(t, err.Error(), "unknown type filter",
		"the error message must name the failure mode so a caller can diagnose a typo")
}

// TestFetchRecentKnowledge_UnionFilter verifies that a multi-type
// filter returns the union of matching articles, ordered newest-first
// across all requested types, and caps at the supplied limit. This is
// the shape the broker uses to inject prior art for stages that want
// more than one category (e.g. review prepends Pattern + Trap +
// ArchitecturalTruth).
func TestFetchRecentKnowledge_UnionFilter(t *testing.T) {
	srv := newFakeKnowledgeServerForTest(t)
	srv.groupResponse = "211 5 1 5 honeycomb.myapp.knowledge"
	srv.xhdrByHeader[protocol.HeaderKnowledgeType] = xhdrPayload(map[int]string{
		1: "Pattern",
		2: "Trap",
		3: "ArchitecturalTruth",
		4: "Pattern",
		5: "Trap",
	})
	srv.xhdrByHeader["Subject"] = xhdrPayload(map[int]string{
		1: "Pattern: A", 2: "Trap: B", 3: "ArchitecturalTruth: C",
		4: "Pattern: D", 5: "Trap: E",
	})
	for i := 1; i <= 5; i++ {
		srv.articleByNumber[i] = buildKnowledgeArticle(t,
			i,
			fmt.Sprintf("<k%d@honeycomb.local>", i),
			fmt.Sprintf("%s: Article %d", srv.xhdrByHeader[protocol.HeaderKnowledgeType], i),
			"", // body classification overridden by header map above
			fmt.Sprintf("body %d", i),
		)
	}
	// Rebuild the article bodies so they match the header map — the
	// shared loop above is a convenience; tests compare message-IDs,
	// not body content, so re-using them with the correct per-number
	// types keeps the assertions focused.
	srv.articleByNumber[1] = buildKnowledgeArticle(t, 1, "<k1@honeycomb.local>", "Pattern: A", "Pattern", "b1")
	srv.articleByNumber[2] = buildKnowledgeArticle(t, 2, "<k2@honeycomb.local>", "Trap: B", "Trap", "b2")
	srv.articleByNumber[3] = buildKnowledgeArticle(t, 3, "<k3@honeycomb.local>", "ArchitecturalTruth: C", "ArchitecturalTruth", "b3")
	srv.articleByNumber[4] = buildKnowledgeArticle(t, 4, "<k4@honeycomb.local>", "Pattern: D", "Pattern", "b4")
	srv.articleByNumber[5] = buildKnowledgeArticle(t, 5, "<k5@honeycomb.local>", "Trap: E", "Trap", "b5")

	p := newPoster(srv)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	// Pattern + Trap union — excludes ArchitecturalTruth (article 3).
	got, err := p.FetchRecentKnowledge(ctx, "myapp", 10, []string{"Pattern", "Trap"})
	require.NoError(t, err)
	require.Len(t, got, 4, "union filter must return every matching article (newest-first)")
	assert.Equal(t, "<k5@honeycomb.local>", got[0].MessageID)
	assert.Equal(t, "<k4@honeycomb.local>", got[1].MessageID)
	assert.Equal(t, "<k2@honeycomb.local>", got[2].MessageID)
	assert.Equal(t, "<k1@honeycomb.local>", got[3].MessageID)

	// Limit caps the union — the 2 most recent across BOTH types
	// must win, which in this fixture is k5 (Trap) and k4 (Pattern).
	got, err = p.FetchRecentKnowledge(ctx, "myapp", 2, []string{"Pattern", "Trap"})
	require.NoError(t, err)
	require.Len(t, got, 2, "limit must cap the union, not each type individually")
	assert.Equal(t, "<k5@honeycomb.local>", got[0].MessageID)
	assert.Equal(t, "<k4@honeycomb.local>", got[1].MessageID)
}

// TestFetchRecentKnowledge_UnionFilterDeduplicates pins that a caller
// who passes the same filter twice (whether by copy-paste or by code
// that builds the list programmatically) still gets sensible behaviour:
// no repeated work in the matcher, results are the same union set.
func TestFetchRecentKnowledge_UnionFilterDeduplicates(t *testing.T) {
	srv := newFakeKnowledgeServerForTest(t)
	srv.groupResponse = "211 2 1 2 honeycomb.myapp.knowledge"
	srv.xhdrByHeader[protocol.HeaderKnowledgeType] = xhdrPayload(map[int]string{
		1: "Pattern", 2: "Trap",
	})
	srv.xhdrByHeader["Subject"] = xhdrPayload(map[int]string{
		1: "Pattern: A", 2: "Trap: B",
	})
	srv.articleByNumber[1] = buildKnowledgeArticle(t, 1, "<k1@honeycomb.local>", "Pattern: A", "Pattern", "b1")
	srv.articleByNumber[2] = buildKnowledgeArticle(t, 2, "<k2@honeycomb.local>", "Trap: B", "Trap", "b2")

	p := newPoster(srv)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	got, err := p.FetchRecentKnowledge(ctx, "myapp", 10, []string{"Pattern", "pattern", "PATTERN"})
	require.NoError(t, err)
	require.Len(t, got, 1, "deduplicated filter must match exactly the Pattern article")
	assert.Equal(t, "<k1@honeycomb.local>", got[0].MessageID)
}

// TestFetchRecentKnowledge_RejectsEmptyStringInFilter pins that a
// whitespace-only filter is rejected as a typo rather than silently
// matching all types. Callers that want "match everything" must pass
// nil/empty slice — an entry like " " or "" reaches this validation
// because it almost always indicates a caller bug.
func TestFetchRecentKnowledge_RejectsEmptyStringInFilter(t *testing.T) {
	p := &brokerPoster{addr: "fake://unused"}
	ctx, cancel := context.WithTimeout(t.Context(), 1*time.Second)
	defer cancel()

	_, err := p.FetchRecentKnowledge(ctx, "honeycomb", 1, []string{"Pattern", "  "})
	require.Error(t, err)
	require.Contains(t, err.Error(), "empty")
}

// TestCanonicalKnowledgeType locks the case-insensitive match against
// the protocol constants. Each canonical value round-trips through
// lower-case and mixed-case forms; any unrelated string returns
// ("", false) so the caller can surface an explicit error.
func TestCanonicalKnowledgeType(t *testing.T) {
	cases := []struct {
		name      string
		input     string
		wantValue string
		wantOK    bool
	}{
		{"pattern exact", "Pattern", "Pattern", true},
		{"pattern lower", "pattern", "Pattern", true},
		{"pattern upper", "PATTERN", "Pattern", true},
		{"trap exact", "Trap", "Trap", true},
		{"trap mixed", "tRaP", "Trap", true},
		{"architectural truth exact", "ArchitecturalTruth", "ArchitecturalTruth", true},
		{"architectural truth lower", "architecturaltruth", "ArchitecturalTruth", true},
		{"unknown value", "Patern", "", false},
		{"empty string", "", "", false},
		{"random nonsense", "SomethingElse", "", false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := canonicalKnowledgeType(tc.input)
			require.Equal(t, tc.wantOK, ok, "match predicate for %q", tc.input)
			require.Equal(t, tc.wantValue, got, "canonical form for %q", tc.input)
		})
	}
}

// TestCanonicaliseTypeFilters_RejectsEmbeddedCRLF pins the CR/LF
// validation: a filter value containing \r or \n anywhere must be
// rejected even when surrounded by whitespace that TrimSpace would
// strip. Checking the trimmed value would let "Pattern\r\n" slip
// through because TrimSpace removes trailing \r\n — the guard must
// fire on the raw input before trimming.
func TestCanonicaliseTypeFilters_RejectsEmbeddedCRLF(t *testing.T) {
	cases := []struct {
		name  string
		input string
	}{
		{"trailing CRLF", "Pattern\r\n"},
		{"leading CR", "\rPattern"},
		{"embedded LF", "Pat\ntern"},
		{"embedded CR", "Pat\rtern"},
		{"bare newline after canonical", "Trap\n"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := canonicaliseTypeFilters([]string{tc.input})
			require.Error(t, err, "CR/LF in %q must be rejected", tc.input)
			require.Contains(t, err.Error(), "control characters",
				"error must name the failure mode")
		})
	}
}

// TestKnowledgeTypeMatches pins the classification fallback table:
// header authority, subject prefix (three shapes), case insensitivity,
// and non-match on unrelated types. Two subtle bits worth pinning:
//   - "[Pattern]" bracket form must match (legacy compound prompts
//     sometimes emit that style).
//   - When the header is present but disagrees with the filter, we must
//     NOT fall back to subject. The header is authoritative.
func TestKnowledgeTypeMatches(t *testing.T) {
	cases := []struct {
		name    string
		header  string
		subject string
		filter  string
		want    bool
	}{
		{"empty filter matches any", "Pattern", "whatever", "", true},
		{"header exact match", "Pattern", "", "Pattern", true},
		{"header case-insensitive", "pattern", "", "Pattern", true},
		{"header with whitespace trims", "  Pattern  ", "", "Pattern", true},
		{"subject colon prefix", "", "Pattern: Title", "Pattern", true},
		{"subject space prefix", "", "Pattern on mocking", "Pattern", true},
		{"subject bracket form", "", "[Pattern] Title", "Pattern", true},
		{"subject case-insensitive", "", "PATTERN: shouty", "Pattern", true},
		{"header mismatch, empty subject", "Trap", "", "Pattern", false},
		{"header mismatch, misleading subject", "Trap", "Pattern: misleading", "Pattern", false},
		{"header mismatch, matching subject is ignored", "ArchitecturalTruth", "Pattern: foo", "Pattern", false},
		{"subject mismatch", "", "ArchitecturalTruth: x", "Pattern", false},
		{"no classification at all", "", "", "Pattern", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, knowledgeTypeMatches(tc.header, tc.subject, tc.filter))
		})
	}
}
