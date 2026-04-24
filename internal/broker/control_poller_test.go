package broker

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/theappiary/honeycomb/internal/protocol"
)

// fakeControlConn is an in-memory ControlConn backed by a slice of
// pre-formatted articles. Each ArticleByNumber call returns the
// article at the requested number (1-indexed); Group reports the
// current high-water.
type fakeControlConn struct {
	mu       sync.Mutex
	articles map[int]string // article-num -> raw article string
	groupErr error
	fetchErr map[int]error
	closed   bool
}

func (f *fakeControlConn) Group(_ string) (int, int, int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.groupErr != nil {
		return 0, 0, 0, f.groupErr
	}
	if len(f.articles) == 0 {
		return 0, 0, 0, nil
	}
	first, last := 0, 0
	for num := range f.articles {
		if first == 0 || num < first {
			first = num
		}
		if num > last {
			last = num
		}
	}
	return len(f.articles), first, last, nil
}

func (f *fakeControlConn) ArticleByNumber(num int) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err, ok := f.fetchErr[num]; ok {
		return "", err
	}
	if raw, ok := f.articles[num]; ok {
		return raw, nil
	}
	return "", fmt.Errorf("article %d not found", num)
}

func (f *fakeControlConn) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed = true
	return nil
}

func (*fakeControlConn) SetDeadline(time.Time) error { return nil }

// fakeSubmitter records every Submit call in order. Submit returns an
// opaque taskID built from the call count so tests can assert on the
// exact sequence.
type fakeSubmitter struct {
	mu     sync.Mutex
	calls  []string
	fail   error
	failed int32 // use atomic.Bool via int32 for prior-go compat; swapped to true on first call when fail != nil
}

func (f *fakeSubmitter) Submit(_ context.Context, ticketID string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fail != nil {
		if atomic.CompareAndSwapInt32(&f.failed, 0, 1) {
			return "", f.fail
		}
	}
	f.calls = append(f.calls, ticketID)
	return fmt.Sprintf("run-%d", len(f.calls)), nil
}

func (f *fakeSubmitter) Calls() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]string, len(f.calls))
	copy(out, f.calls)
	return out
}

// controlArticle builds a well-formed RUN_REQUEST article. Caller
// supplies the Message-ID and ticket; defaults fill in everything else.
func controlArticle(t *testing.T, msgID, ticketID string) string {
	t.Helper()
	raw, err := protocol.FormatArticle(protocol.Article{
		From:        "hc@honeycomb.local",
		Newsgroups:  protocol.ControlNewsgroup("myrepo"),
		Subject:     "run_request: " + ticketID,
		MessageID:   msgID,
		Date:        time.Now().Format(time.RFC1123Z),
		Stage:       protocol.StageControl,
		RunID:       "client-" + msgID,
		TicketID:    ticketID,
		Status:      protocol.StatusSubmitted,
		Repo:        "myrepo",
		ControlKind: protocol.ControlKindRunRequest,
		Body:        "requested via hc run\n",
	})
	require.NoError(t, err)
	return raw
}

func newTestControlPoller(t *testing.T, conn *fakeControlConn, submitter *fakeSubmitter) *ControlPoller {
	t.Helper()
	p, err := NewControlPoller(submitter, func(context.Context) (ControlConn, error) {
		return conn, nil
	}, "myrepo", WithControlPollInterval(500*time.Millisecond))
	require.NoError(t, err)
	return p
}

func TestControlPoller_SubmitsNewRunRequest(t *testing.T) {
	conn := &fakeControlConn{articles: map[int]string{}}
	submitter := &fakeSubmitter{}
	p := newTestControlPoller(t, conn, submitter)

	// Seed high-water at 0 (empty group).
	require.NoError(t, p.seedHighWater(t.Context()))

	// Post a new article at num=1.
	conn.mu.Lock()
	conn.articles[1] = controlArticle(t, "<a@test>", "hc-1")
	conn.mu.Unlock()

	require.NoError(t, p.tick(t.Context()))
	assert.Equal(t, []string{"hc-1"}, submitter.Calls())
	assert.Equal(t, 1, p.HighWater())
}

func TestControlPoller_SkipsArticlesBelowHighWater(t *testing.T) {
	// Pre-populate two articles — these existed before the daemon
	// started, so seedHighWater advances past them without submitting.
	conn := &fakeControlConn{articles: map[int]string{
		1: controlArticle(t, "<old1@test>", "hc-old1"),
		2: controlArticle(t, "<old2@test>", "hc-old2"),
	}}
	submitter := &fakeSubmitter{}
	p := newTestControlPoller(t, conn, submitter)

	require.NoError(t, p.seedHighWater(t.Context()))
	assert.Equal(t, 2, p.HighWater(), "seed should skip past existing articles")

	// Tick with no new articles — no submit.
	require.NoError(t, p.tick(t.Context()))
	assert.Empty(t, submitter.Calls())

	// Post a new one — it gets submitted.
	conn.mu.Lock()
	conn.articles[3] = controlArticle(t, "<new@test>", "hc-new")
	conn.mu.Unlock()

	require.NoError(t, p.tick(t.Context()))
	assert.Equal(t, []string{"hc-new"}, submitter.Calls())
	assert.Equal(t, 3, p.HighWater())
}

func TestControlPoller_DedupsRepeatedMessageID(t *testing.T) {
	conn := &fakeControlConn{articles: map[int]string{
		1: controlArticle(t, "<dup@test>", "hc-1"),
	}}
	submitter := &fakeSubmitter{}
	p := newTestControlPoller(t, conn, submitter)
	require.NoError(t, p.seedHighWater(t.Context()))

	// Reset high-water to 0 so the poller scans article 1 despite
	// having seeded past it. This simulates a server restart that
	// exposes the same article again.
	p.mu.Lock()
	p.highWater = 0
	p.mu.Unlock()

	require.NoError(t, p.tick(t.Context()))
	assert.Len(t, submitter.Calls(), 1)

	// Replay: move high-water back to 0 and re-tick. The seen map
	// (keyed on Message-ID) drops the duplicate.
	p.mu.Lock()
	p.highWater = 0
	p.mu.Unlock()
	require.NoError(t, p.tick(t.Context()))
	assert.Len(t, submitter.Calls(), 1, "duplicate message-id must not resubmit")
}

func TestControlPoller_SkipsNonControlArticles(t *testing.T) {
	// Craft a well-formed assignment (not a control) article. The
	// poller must ignore it.
	raw, err := protocol.FormatArticle(protocol.Article{
		From:       "analyze@honeycomb.local",
		Newsgroups: "honeycomb.myrepo.pipeline.analyze",
		Subject:    "analyze assignment",
		MessageID:  "<stray@test>",
		Date:       time.Now().Format(time.RFC1123Z),
		Stage:      protocol.StageAnalyze,
		RunID:      "run-1",
		TicketID:   "hc-5",
		Status:     protocol.StatusAssigned,
		Repo:       "myrepo",
		Body:       "stray traffic in control group\n",
	})
	require.NoError(t, err)

	conn := &fakeControlConn{articles: map[int]string{1: raw}}
	submitter := &fakeSubmitter{}
	p := newTestControlPoller(t, conn, submitter)
	// Don't seed — start from 0 so the article is inspected.
	require.NoError(t, p.tick(t.Context()))
	assert.Empty(t, submitter.Calls(), "stage=analyze article must not submit")
	assert.Equal(t, 1, p.HighWater(), "unprocessed article still advances high-water")
}

func TestControlPoller_UnparseableArticleAdvances(t *testing.T) {
	conn := &fakeControlConn{articles: map[int]string{
		1: "this is not a valid NNTP article",
		2: controlArticle(t, "<ok@test>", "hc-ok"),
	}}
	submitter := &fakeSubmitter{}
	p := newTestControlPoller(t, conn, submitter)

	require.NoError(t, p.tick(t.Context()))
	assert.Equal(t, []string{"hc-ok"}, submitter.Calls(),
		"parser failure on article 1 must not block article 2")
	assert.Equal(t, 2, p.HighWater())
}

func TestControlPoller_RejectsEmptyTicket(t *testing.T) {
	// Build an article with whitespace-only ticket id. The format
	// helper rejects that, so we inject a hand-written article.
	raw, err := protocol.FormatArticle(protocol.Article{
		From:        "hc@honeycomb.local",
		Newsgroups:  protocol.ControlNewsgroup("myrepo"),
		Subject:     "run_request: (empty)",
		MessageID:   "<empty@test>",
		Date:        time.Now().Format(time.RFC1123Z),
		Stage:       protocol.StageControl,
		RunID:       "client-empty",
		TicketID:    "placeholder",
		Status:      protocol.StatusSubmitted,
		Repo:        "myrepo",
		ControlKind: protocol.ControlKindRunRequest,
		Body:        "whitespace ticket id coming via parse\n",
	})
	require.NoError(t, err)
	// Swap the ticket header for whitespace to bypass FormatArticle's guard.
	//
	// We rely on ParseArticle trimming the header value — so a
	// " " value becomes "" at parse time, which the poller rejects.
	const oldHeader = "X-Honeycomb-Ticket: placeholder"
	const newHeader = "X-Honeycomb-Ticket:    "
	raw = replaceOnce(t, raw, oldHeader, newHeader)

	conn := &fakeControlConn{articles: map[int]string{1: raw}}
	submitter := &fakeSubmitter{}
	p := newTestControlPoller(t, conn, submitter)
	// ParseArticle rejects an empty required header. The poller logs
	// the parse failure and advances past the article without
	// submitting.
	require.NoError(t, p.tick(t.Context()))
	assert.Empty(t, submitter.Calls())
	assert.Equal(t, 1, p.HighWater())
}

func replaceOnce(t *testing.T, s, old, new string) string {
	t.Helper()
	i := bytesIndex(s, old)
	require.GreaterOrEqual(t, i, 0, "replacement source %q not found", old)
	return s[:i] + new + s[i+len(old):]
}

func bytesIndex(haystack, needle string) int {
	for i := 0; i+len(needle) <= len(haystack); i++ {
		if haystack[i:i+len(needle)] == needle {
			return i
		}
	}
	return -1
}

func TestControlPoller_SubmitFailureReleasesDedup(t *testing.T) {
	conn := &fakeControlConn{articles: map[int]string{
		1: controlArticle(t, "<retry@test>", "hc-retry"),
	}}
	submitter := &fakeSubmitter{fail: errors.New("dolt down")}
	p := newTestControlPoller(t, conn, submitter)

	// First tick: submit fails, seen map is cleared.
	require.NoError(t, p.tick(t.Context()))
	assert.Empty(t, submitter.Calls(), "failed submit must not record a call")

	// Reset high-water so the poller revisits the same article; second
	// tick's Submit should succeed because the transient fault cleared.
	p.mu.Lock()
	p.highWater = 0
	p.mu.Unlock()

	require.NoError(t, p.tick(t.Context()))
	assert.Equal(t, []string{"hc-retry"}, submitter.Calls(),
		"retry must go through after failure clears")
}

func TestControlPoller_ValidatesRequiredFields(t *testing.T) {
	_, err := NewControlPoller(nil, func(context.Context) (ControlConn, error) { return nil, nil }, "repo")
	require.Error(t, err)
	_, err = NewControlPoller(&fakeSubmitter{}, nil, "repo")
	require.Error(t, err)
	_, err = NewControlPoller(&fakeSubmitter{}, func(context.Context) (ControlConn, error) { return nil, nil }, "   ")
	require.Error(t, err)
}

func TestControlPoller_EffectiveIntervalClamps(t *testing.T) {
	// Below minimum — clamp up.
	p, err := NewControlPoller(&fakeSubmitter{},
		func(context.Context) (ControlConn, error) { return nil, nil },
		"repo", WithControlPollInterval(1*time.Millisecond))
	require.NoError(t, err)
	assert.Equal(t, controlPollMinInterval, p.effectiveInterval())

	// Zero — use default.
	p2, err := NewControlPoller(&fakeSubmitter{},
		func(context.Context) (ControlConn, error) { return nil, nil },
		"repo")
	require.NoError(t, err)
	assert.Equal(t, controlPollDefaultInterval, p2.effectiveInterval())
}
