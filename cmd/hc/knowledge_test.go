package main

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/theappiary/honeycomb/internal/protocol"
)

// fakeKnowledgeServer is a minimal scripted NNTP server backed by a
// real TCP listener. brokerPoster.FetchRecentKnowledge dials TCP, so we
// can't use net.Pipe — but we only need to replay a canned sequence of
// responses, which lets the test stay self-contained without pulling in
// the full embedded server.
//
// The server understands just the commands FetchRecentKnowledge issues:
// GROUP, XHDR, ARTICLE, QUIT. It responds with the scripted payloads
// for each; the lookup is keyed off the command token (GROUP/XHDR/
// ARTICLE) and, for ARTICLE, off the numeric argument.
type fakeKnowledgeServer struct {
	t               *testing.T
	ln              net.Listener
	groupResponse   string            // e.g. "211 3 1 3 honeycomb.myapp.knowledge"
	xhdrByHeader    map[string]string // header name -> full 221+body payload (incl. trailing ".")
	articleByNumber map[int]string    // article number -> full 220+article payload (incl. trailing ".")
	wg              sync.WaitGroup
}

func (s *fakeKnowledgeServer) addr() string { return s.ln.Addr().String() }

func (s *fakeKnowledgeServer) close() {
	_ = s.ln.Close()
	s.wg.Wait()
}

// start launches the listener goroutine and returns when it's ready to
// accept. Each accepted connection gets its own serve goroutine so
// tests that dial multiple times (e.g. retry-style flows) are safe.
func (s *fakeKnowledgeServer) start() {
	s.wg.Go(func() {
		for {
			conn, err := s.ln.Accept()
			if err != nil {
				return
			}
			s.wg.Go(func() {
				defer conn.Close() //nolint:errcheck
				s.serve(conn)
			})
		}
	})
}

func (s *fakeKnowledgeServer) serve(conn net.Conn) {
	rw := bufio.NewReadWriter(bufio.NewReader(conn), bufio.NewWriter(conn))
	_, _ = fmt.Fprint(rw, "200 ready\r\n")
	_ = rw.Flush()
	for {
		line, err := rw.ReadString('\n')
		if err != nil {
			return
		}
		cmd := strings.TrimRight(line, "\r\n")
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

// newFakeKnowledgeServer starts a fake on localhost:0.
func newFakeKnowledgeServer(t *testing.T) *fakeKnowledgeServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	s := &fakeKnowledgeServer{
		t:               t,
		ln:              ln,
		xhdrByHeader:    map[string]string{},
		articleByNumber: map[int]string{},
	}
	s.start()
	t.Cleanup(s.close)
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

// xhdrPayload formats an XHDR multi-line response.
func xhdrPayload(entries map[int]string) string {
	var b strings.Builder
	b.WriteString("221 headers follow\r\n")
	// Deterministic order keeps the test readable even though the
	// fetcher doesn't care about XHDR ordering.
	nums := make([]int, 0, len(entries))
	for n := range entries {
		nums = append(nums, n)
	}
	// tiny ascending sort (stdlib sort would pull more imports than we need here)
	for i := 1; i < len(nums); i++ {
		for j := i; j > 0 && nums[j-1] > nums[j]; j-- {
			nums[j-1], nums[j] = nums[j], nums[j-1]
		}
	}
	for _, n := range nums {
		fmt.Fprintf(&b, "%d %s\r\n", n, entries[n])
	}
	b.WriteString(".\r\n")
	return b.String()
}

// TestFetchRecentKnowledge_ReturnsReverseChronological pins the
// ordering contract: the newest article (highest number in the group)
// must appear first in the returned slice. Stage prompts will iterate
// this slice front-to-back expecting "most recent first".
func TestFetchRecentKnowledge_ReturnsReverseChronological(t *testing.T) {
	srv := newFakeKnowledgeServer(t)
	srv.groupResponse = "211 3 1 3 honeycomb.myapp.knowledge"
	srv.xhdrByHeader[protocol.HeaderKnowledgeType] = xhdrPayload(map[int]string{
		1: "Pattern",
		2: "Trap",
		3: "Pattern",
	})
	srv.articleByNumber[1] = buildKnowledgeArticle(t, 1, "<k1@honeycomb.local>", "Pattern: First", "Pattern", "first body")
	srv.articleByNumber[2] = buildKnowledgeArticle(t, 2, "<k2@honeycomb.local>", "Trap: Second", "Trap", "second body")
	srv.articleByNumber[3] = buildKnowledgeArticle(t, 3, "<k3@honeycomb.local>", "Pattern: Third", "Pattern", "third body")

	p := &brokerPoster{addr: srv.addr()}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	got, err := p.FetchRecentKnowledge(ctx, "myapp", 10, "")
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
	srv := newFakeKnowledgeServer(t)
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

	p := &brokerPoster{addr: srv.addr()}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	got, err := p.FetchRecentKnowledge(ctx, "myapp", 2, "")
	require.NoError(t, err)
	require.Len(t, got, 2)
	assert.Equal(t, "<k5@honeycomb.local>", got[0].MessageID)
	assert.Equal(t, "<k4@honeycomb.local>", got[1].MessageID)
}

// TestFetchRecentKnowledge_FilterByType verifies the typeFilter
// parameter selects only articles with the matching
// X-Honeycomb-Knowledge-Type. Other types are skipped silently.
func TestFetchRecentKnowledge_FilterByType(t *testing.T) {
	srv := newFakeKnowledgeServer(t)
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

	p := &brokerPoster{addr: srv.addr()}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	got, err := p.FetchRecentKnowledge(ctx, "myapp", 10, "Pattern")
	require.NoError(t, err)
	require.Len(t, got, 2)
	assert.Equal(t, "<k3@honeycomb.local>", got[0].MessageID)
	assert.Equal(t, "<k1@honeycomb.local>", got[1].MessageID)
}

// TestFetchRecentKnowledge_LegacySubjectPrefix verifies backward
// compatibility: articles that predate the X-Honeycomb-Knowledge-Type
// header still need to be classified from their Subject line so a
// freshly-written knowledge base can coexist with legacy entries.
func TestFetchRecentKnowledge_LegacySubjectPrefix(t *testing.T) {
	srv := newFakeKnowledgeServer(t)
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

	p := &brokerPoster{addr: srv.addr()}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	got, err := p.FetchRecentKnowledge(ctx, "myapp", 10, "Trap")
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
	srv := newFakeKnowledgeServer(t)
	srv.groupResponse = "211 0 1 0 honeycomb.myapp.knowledge"

	p := &brokerPoster{addr: srv.addr()}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	got, err := p.FetchRecentKnowledge(ctx, "myapp", 10, "")
	require.NoError(t, err)
	assert.Empty(t, got)
}

// TestFetchRecentKnowledge_MissingGroup verifies a 411 "no such group"
// response degrades to (nil, nil) rather than an error — freshly
// initialised repos that haven't run a compound stage yet should not
// break calling stages.
func TestFetchRecentKnowledge_MissingGroup(t *testing.T) {
	srv := newFakeKnowledgeServer(t)
	srv.groupResponse = "411 no such group"

	p := &brokerPoster{addr: srv.addr()}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	got, err := p.FetchRecentKnowledge(ctx, "myapp", 10, "")
	require.NoError(t, err)
	assert.Empty(t, got)
}

// TestFetchRecentKnowledge_RejectsInvalidRepo verifies command-injection
// hardening: a repo name containing CRLF or control characters is
// rejected before it reaches the wire. Otherwise a hostile repo could
// smuggle a second NNTP command onto the connection.
func TestFetchRecentKnowledge_RejectsInvalidRepo(t *testing.T) {
	p := &brokerPoster{addr: "127.0.0.1:1"} // never dialed
	ctx, cancel := context.WithTimeout(t.Context(), 1*time.Second)
	defer cancel()

	_, err := p.FetchRecentKnowledge(ctx, "bad\r\nGROUP evil", 1, "")
	require.Error(t, err)
}

// TestKnowledgeTypeMatches pins the classification fallback table:
// header match, subject prefix (three shapes), case insensitivity, and
// non-match on unrelated types. One subtle bit worth pinning: the
// "[Pattern]" bracket form must match, since some legacy compound
// prompts emit that style.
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
		{"subject colon prefix", "", "Pattern: Title", "Pattern", true},
		{"subject space prefix", "", "Pattern on mocking", "Pattern", true},
		{"subject bracket form", "", "[Pattern] Title", "Pattern", true},
		{"subject case-insensitive", "", "PATTERN: shouty", "Pattern", true},
		{"header mismatch", "Trap", "", "Pattern", false},
		{"subject mismatch", "", "ArchitecturalTruth: x", "Pattern", false},
		{"no classification at all", "", "", "Pattern", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, knowledgeTypeMatches(tc.header, tc.subject, tc.filter))
		})
	}
}
