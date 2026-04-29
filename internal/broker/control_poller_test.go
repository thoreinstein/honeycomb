package broker

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/theappiary/honeycomb/internal/nntp"
	"github.com/theappiary/honeycomb/internal/protocol"
)

// fakeControlConn is an in-memory ControlConn backed by a slice of
// pre-formatted articles. Each ArticleByNumber call returns the
// article at the requested number (1-indexed); Group reports the
// current high-water.
type fakeControlConn struct {
	mu        sync.Mutex
	articles  map[int]string // article-num -> raw article string
	groupErr  error
	fetchErr  map[int]error
	closed    bool
	deadlines []time.Time // every SetDeadline value, in call order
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

func (f *fakeControlConn) SetDeadline(t time.Time) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deadlines = append(f.deadlines, t)
	return nil
}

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
	require.NoError(t, p.SeedHighWater(t.Context()))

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

	require.NoError(t, p.SeedHighWater(t.Context()))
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
	require.NoError(t, p.SeedHighWater(t.Context()))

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

	// Seed against an empty group, then post the stray article — this
	// matches the production wiring where the daemon seeds before
	// clients post. Without the empty-then-post sequence, an unseeded
	// tick correctly establishes baseline at last and skips inspection.
	conn := &fakeControlConn{articles: map[int]string{}}
	submitter := &fakeSubmitter{}
	p := newTestControlPoller(t, conn, submitter)
	require.NoError(t, p.SeedHighWater(t.Context()))

	conn.mu.Lock()
	conn.articles[1] = raw
	conn.mu.Unlock()

	require.NoError(t, p.tick(t.Context()))
	assert.Empty(t, submitter.Calls(), "stage=analyze article must not submit")
	assert.Equal(t, 1, p.HighWater(), "unprocessed article still advances high-water")
}

func TestControlPoller_UnparseableArticleAdvances(t *testing.T) {
	// Seed against an empty group, then post both articles — this
	// matches production where the daemon seeds before clients post.
	conn := &fakeControlConn{articles: map[int]string{}}
	submitter := &fakeSubmitter{}
	p := newTestControlPoller(t, conn, submitter)
	require.NoError(t, p.SeedHighWater(t.Context()))

	conn.mu.Lock()
	conn.articles[1] = "this is not a valid NNTP article"
	conn.articles[2] = controlArticle(t, "<ok@test>", "hc-ok")
	conn.mu.Unlock()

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

	// Seed against an empty group, then post the malformed article —
	// matching production wiring.
	conn := &fakeControlConn{articles: map[int]string{}}
	submitter := &fakeSubmitter{}
	p := newTestControlPoller(t, conn, submitter)
	require.NoError(t, p.SeedHighWater(t.Context()))

	conn.mu.Lock()
	conn.articles[1] = raw
	conn.mu.Unlock()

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

// TestControlPoller_SubmitFailureRetriesOnNextTick is the
// production-fidelity regression for the at-least-once contract: a
// transient broker.Submit error must NOT advance the high-water mark,
// so the very next tick re-fetches the same article and retries. The
// previous version of this test reset highWater by hand — that dodged
// the actual production code path (nothing rewinds highWater in the
// daemon) and let the lost-request bug slip through.
func TestControlPoller_SubmitFailureRetriesOnNextTick(t *testing.T) {
	// Seed against an empty group, then post the article AFTER seed —
	// this matches the production wiring where the daemon seeds before
	// any client can post. Without seed-then-post, an unseeded tick
	// would correctly skip the pre-seed article and the test would
	// never exercise the Submit retry path.
	conn := &fakeControlConn{articles: map[int]string{}}
	// fakeSubmitter.fail fires once via CompareAndSwap; the second call
	// succeeds. This models a transient Dolt outage that recovers by
	// the next tick.
	submitter := &fakeSubmitter{fail: errors.New("dolt down")}
	p := newTestControlPoller(t, conn, submitter)
	require.NoError(t, p.SeedHighWater(t.Context()))

	conn.mu.Lock()
	conn.articles[1] = controlArticle(t, "<retry@test>", "hc-retry")
	conn.mu.Unlock()

	// First tick: submit fails. The high-water mark must stay at 0
	// (i.e. NOT advance past article 1) so the poller will revisit
	// article 1 on the next tick. The seen-map slot for the
	// Message-ID must also be cleared so the dedup guard does not
	// short-circuit the retry.
	require.NoError(t, p.tick(t.Context()))
	assert.Empty(t, submitter.Calls(), "failed submit must not record a call")
	assert.Equal(t, 0, p.HighWater(),
		"high-water must NOT advance past a failed Submit")
	p.mu.Lock()
	_, dedupHeld := p.seen[controlArticleMessageID(t, conn.articles[1])]
	p.mu.Unlock()
	assert.False(t, dedupHeld,
		"seen-map slot must be released after a Submit failure to allow retry")

	// Second tick: production behaviour — no manual state mucking.
	// The poller naturally re-fetches article 1 because highWater
	// stayed at 0. Submit now succeeds and the request goes through.
	require.NoError(t, p.tick(t.Context()))
	assert.Equal(t, []string{"hc-retry"}, submitter.Calls(),
		"retry must go through on the next tick after failure clears")
	assert.Equal(t, 1, p.HighWater(),
		"successful retry must finally advance the high-water mark")
}

// TestControlPoller_SubmitFailureBlocksLaterArticles documents a
// deliberate tradeoff: while a Submit is failing, articles posted
// AFTER the failed one stay queued. The walk stops at the failure so
// requests are not reordered. This is observable behaviour the
// operator should know about — the daemon's WARN log surfaces the
// failing article and operators can intervene.
func TestControlPoller_SubmitFailureBlocksLaterArticles(t *testing.T) {
	// Seed against an empty group, then post both articles AFTER seed
	// — matches production wiring (daemon seeds before clients post).
	conn := &fakeControlConn{articles: map[int]string{}}
	// Submitter fails the first call only; if the test reaches the
	// second article during the same tick, it would succeed. The
	// assertion below proves we did NOT skip ahead.
	submitter := &fakeSubmitter{fail: errors.New("dolt down")}
	p := newTestControlPoller(t, conn, submitter)
	require.NoError(t, p.SeedHighWater(t.Context()))

	conn.mu.Lock()
	conn.articles[1] = controlArticle(t, "<first@test>", "hc-first")
	conn.articles[2] = controlArticle(t, "<second@test>", "hc-second")
	conn.mu.Unlock()

	require.NoError(t, p.tick(t.Context()))
	assert.Empty(t, submitter.Calls(),
		"failed submit must short-circuit the walk; later articles wait")
	assert.Equal(t, 0, p.HighWater(),
		"high-water must NOT advance past the failed article into the next one")

	// Next tick recovers — both articles flow through in order.
	require.NoError(t, p.tick(t.Context()))
	assert.Equal(t, []string{"hc-first", "hc-second"}, submitter.Calls(),
		"recovery tick must process queued articles in the original order")
	assert.Equal(t, 2, p.HighWater())
}

// TestControlPoller_BootWindowRace_NewArticleProcessed pins down the
// boot-window contract: when the daemon seeds the high-water mark and
// then a client posts a new RUN_REQUEST, the poller's first tick must
// pick it up. The seed records `last`; the client's article gets
// `last+1`; the next tick's walk runs from `seed+1` and finds it.
//
// The cmdUp wiring guarantees this ordering by calling SeedHighWater
// BEFORE marking the daemon ready. This test exercises the in-memory
// half of that contract; the cmd/hc tests exercise the
// lock-and-ready half.
func TestControlPoller_BootWindowRace_NewArticleProcessed(t *testing.T) {
	// Group has 2 pre-existing articles that must NOT be replayed —
	// these represent stale RUN_REQUESTs from a prior daemon
	// lifetime. The seed advances past them.
	conn := &fakeControlConn{articles: map[int]string{
		1: controlArticle(t, "<stale1@test>", "hc-stale1"),
		2: controlArticle(t, "<stale2@test>", "hc-stale2"),
	}}
	submitter := &fakeSubmitter{}
	p := newTestControlPoller(t, conn, submitter)

	// Daemon-style boot: seed BEFORE the client could possibly post.
	// In production this happens before the daemon-ready file is
	// written, so a client checking isDaemonReady can only post after
	// this returns.
	require.NoError(t, p.SeedHighWater(t.Context()))
	assert.Equal(t, 2, p.HighWater(), "seed must skip past pre-boot articles")

	// Client posts a RUN_REQUEST AFTER seed completes. This is the
	// case the previous test suite did not cover: the client only
	// posts because the daemon already declared itself ready.
	conn.mu.Lock()
	conn.articles[3] = controlArticle(t, "<live@test>", "hc-live")
	conn.mu.Unlock()

	// First tick must pick it up. Without seed-before-ready ordering,
	// production would lose this article — that's the bug this test
	// guards.
	require.NoError(t, p.tick(t.Context()))
	assert.Equal(t, []string{"hc-live"}, submitter.Calls(),
		"client request posted after seed must be processed by first tick")
	assert.Equal(t, 3, p.HighWater())
}

// TestControlPoller_RunSkipsExternalSeed proves the daemon's
// pre-seed-then-Run wiring does not double-seed. SeedHighWater sets
// the seeded flag; Run sees it set and skips its internal seed call.
// Without this, Run could re-issue Group() against the embedded NNTP
// server during the boot path's lock-then-ready window, racing with
// the client's first post.
func TestControlPoller_RunSkipsExternalSeed(t *testing.T) {
	conn := &fakeControlConn{articles: map[int]string{
		1: controlArticle(t, "<pre@test>", "hc-pre"),
	}}
	submitter := &fakeSubmitter{}
	p := newTestControlPoller(t, conn, submitter)

	// Externally seed (simulating cmdUp).
	require.NoError(t, p.SeedHighWater(t.Context()))
	require.Equal(t, 1, p.HighWater())

	// Add a second article AFTER seed, then break Group() so any
	// re-seed inside Run would surface as an obvious failure (zeroed
	// highWater would replay the pre-existing article).
	conn.mu.Lock()
	conn.articles[2] = controlArticle(t, "<post@test>", "hc-post")
	conn.mu.Unlock()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	runDone := make(chan error, 1)
	go func() { runDone <- p.Run(ctx) }()

	// Wait for the first tick to land. The poller was constructed
	// with WithControlPollInterval(500ms); 1.5s gives a generous
	// window without slowing CI noticeably.
	deadline := time.Now().Add(1500 * time.Millisecond)
	for time.Now().Before(deadline) {
		if len(submitter.Calls()) > 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	<-runDone

	// Pre-existing "stale" article (num 1) must NOT have been
	// resubmitted; only the post-seed article (num 2) is delivered.
	assert.Equal(t, []string{"hc-post"}, submitter.Calls(),
		"Run must not re-seed past the externally-set high-water mark")
}

// controlArticleMessageID extracts the Message-ID header from a
// control-article string formatted by controlArticle. Used by the
// retry test to assert seen-map state by Message-ID — peeking at the
// internal map is intentional; the retry contract is internal
// bookkeeping that the public interface does not expose.
func controlArticleMessageID(t *testing.T, raw string) string {
	t.Helper()
	const header = "Message-ID:"
	for _, line := range splitLines(raw) {
		if len(line) >= len(header) && line[:len(header)] == header {
			return strings.TrimSpace(line[len(header):])
		}
	}
	t.Fatalf("controlArticle output missing Message-ID header")
	return ""
}

// splitLines splits on CRLF (NNTP line ending). Kept local to the
// test to avoid importing strings just for this; controlArticle uses
// CRLF via FormatArticle.
func splitLines(s string) []string {
	out := []string{}
	start := 0
	for i := 0; i < len(s)-1; i++ {
		if s[i] == '\r' && s[i+1] == '\n' {
			out = append(out, s[start:i])
			start = i + 2
			i++
		}
	}
	if start < len(s) {
		out = append(out, s[start:])
	}
	return out
}

// TestControlPoller_SeedDialFailureLeavesUnseeded is the unit-level
// regression for the stale-article replay bug surfaced in code review.
//
// Before the fix, SeedHighWater set seeded=true on a dial failure but
// left highWater at 0. A subsequent tick would then clamp hw=first-1
// and walk every pre-existing article, replaying stale RUN_REQUESTs
// from a prior daemon lifetime. The contract pinned here: a dial
// failure MUST leave seeded=false so callers can either retry or fall
// back to tick-time baseline-on-first-call (see the Run path).
func TestControlPoller_SeedDialFailureLeavesUnseeded(t *testing.T) {
	dialErr := errors.New("dial: connection refused")
	p, err := NewControlPoller(&fakeSubmitter{},
		func(context.Context) (ControlConn, error) { return nil, dialErr },
		"myrepo")
	require.NoError(t, err)

	err = p.SeedHighWater(t.Context())
	require.Error(t, err, "dial failure must surface")
	assert.ErrorIs(t, err, dialErr)

	p.mu.Lock()
	seeded := p.seeded
	hw := p.highWater
	p.mu.Unlock()
	assert.False(t, seeded,
		"seeded flag must be false after a failed seed — otherwise tick() would walk pre-existing articles believing it has a baseline")
	assert.Equal(t, 0, hw, "highWater must remain at zero after a failed seed")
}

// TestControlPoller_SeedGroupFailureLeavesUnseeded is the same
// invariant but for the GROUP-step failure (e.g. the control
// newsgroup hasn't been provisioned yet). The poller must NOT claim
// to be seeded.
func TestControlPoller_SeedGroupFailureLeavesUnseeded(t *testing.T) {
	groupErr := errors.New("411 no such group")
	conn := &fakeControlConn{groupErr: groupErr}
	submitter := &fakeSubmitter{}
	p := newTestControlPoller(t, conn, submitter)

	err := p.SeedHighWater(t.Context())
	require.Error(t, err)
	assert.ErrorIs(t, err, groupErr)

	p.mu.Lock()
	seeded := p.seeded
	hw := p.highWater
	p.mu.Unlock()
	assert.False(t, seeded, "seeded flag must be false after a GROUP failure")
	assert.Equal(t, 0, hw)
}

// TestControlPoller_TickEstablishesBaselineWhenUnseeded pins the
// recovery contract for the Run path: when SeedHighWater either
// failed or was never called, the very first tick MUST treat the
// current `last` as the baseline and skip pre-existing articles —
// matching the documented behaviour that articles posted before the
// daemon started are not replayed.
//
// Without this, a Run path whose initial seed failed would walk every
// existing article on its first successful tick (the bug the cmdUp
// path now refuses by failing boot). This test guards the in-poller
// recovery so the foreground / non-cmdUp call paths remain safe.
func TestControlPoller_TickEstablishesBaselineWhenUnseeded(t *testing.T) {
	// Two pre-existing articles — these must NOT be processed.
	conn := &fakeControlConn{articles: map[int]string{
		1: controlArticle(t, "<stale1@test>", "hc-stale1"),
		2: controlArticle(t, "<stale2@test>", "hc-stale2"),
	}}
	submitter := &fakeSubmitter{}
	p := newTestControlPoller(t, conn, submitter)

	// Seeded is false (no SeedHighWater call). First tick should set
	// the baseline at last (=2) and process nothing.
	require.NoError(t, p.tick(t.Context()))
	assert.Empty(t, submitter.Calls(),
		"first tick after failed/missing seed must NOT replay pre-existing articles")
	assert.Equal(t, 2, p.HighWater(), "first tick must establish baseline at last")

	p.mu.Lock()
	seeded := p.seeded
	p.mu.Unlock()
	assert.True(t, seeded, "tick must promote seeded=true after establishing baseline")

	// Subsequent post must be picked up.
	conn.mu.Lock()
	conn.articles[3] = controlArticle(t, "<live@test>", "hc-live")
	conn.mu.Unlock()

	require.NoError(t, p.tick(t.Context()))
	assert.Equal(t, []string{"hc-live"}, submitter.Calls(),
		"post-baseline article must be processed normally")
	assert.Equal(t, 3, p.HighWater())
}

// TestControlPoller_RunRecoversFromInitialSeedFailure exercises the
// Run path's full recovery loop: initial SeedHighWater fails, Run
// keeps polling, and the first successful tick establishes the
// baseline at the current `last` instead of replaying the group.
// This is the legacy / foreground call path; cmdUp's boot path
// instead refuses to mark ready, but Run on its own must still
// degrade gracefully so non-daemon usages do not silently misbehave.
func TestControlPoller_RunRecoversFromInitialSeedFailure(t *testing.T) {
	// Two pre-existing articles. These must NEVER be processed —
	// they predate the poller's run.
	conn := &fakeControlConn{articles: map[int]string{
		1: controlArticle(t, "<old1@test>", "hc-old1"),
		2: controlArticle(t, "<old2@test>", "hc-old2"),
	}}
	submitter := &fakeSubmitter{}

	// Dialer fails the first call (Run's initial seed) and then
	// returns the working conn. Models a transient NNTP outage that
	// recovers before the first tick.
	var dials int32
	dialer := func(context.Context) (ControlConn, error) {
		if atomic.AddInt32(&dials, 1) == 1 {
			return nil, errors.New("dial: connection refused")
		}
		return conn, nil
	}
	p, err := NewControlPoller(submitter, dialer, "myrepo",
		WithControlPollInterval(50*time.Millisecond))
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	runDone := make(chan error, 1)
	go func() { runDone <- p.Run(ctx) }()

	// Wait for at least one tick to elapse and the baseline to be
	// established at last=2.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if p.HighWater() == 2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Now post a new article AFTER baseline is set.
	conn.mu.Lock()
	conn.articles[3] = controlArticle(t, "<live@test>", "hc-live")
	conn.mu.Unlock()

	// Wait for it to be picked up.
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if len(submitter.Calls()) > 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	<-runDone

	// Stale articles must NOT have been replayed; only the post-
	// baseline article was processed.
	assert.Equal(t, []string{"hc-live"}, submitter.Calls(),
		"Run with failed initial seed must NOT replay pre-existing articles")
}

func TestControlPoller_ValidatesRequiredFields(t *testing.T) {
	_, err := NewControlPoller(nil, func(context.Context) (ControlConn, error) { return nil, nil }, "repo")
	require.Error(t, err)
	_, err = NewControlPoller(&fakeSubmitter{}, nil, "repo")
	require.Error(t, err)
	_, err = NewControlPoller(&fakeSubmitter{}, func(context.Context) (ControlConn, error) { return nil, nil }, "   ")
	require.Error(t, err)
}

// TestControlPoller_AdvancesPastConfirmedGap pins the safe half of
// the ArticleByNumber error contract: when the wire confirms an
// article number is genuinely missing (423-class response wrapped
// through nntp.ErrNoSuchArticle), the poller MUST advance past it.
// Without this, a single legal gap in the spool would block every
// later article forever.
//
// Spool gaps are normal NNTP behaviour — articles can be cancelled,
// expire, or be skipped during reindex. The test models an article
// at slot 1 that the embedded server has forgotten about, and a real
// RUN_REQUEST at slot 2 that must still flow through.
func TestControlPoller_AdvancesPastConfirmedGap(t *testing.T) {
	conn := &fakeControlConn{articles: map[int]string{}}
	submitter := &fakeSubmitter{}
	p := newTestControlPoller(t, conn, submitter)
	require.NoError(t, p.SeedHighWater(t.Context()))

	// Slot 1 is a confirmed gap — the server returned 423. Slot 2 is
	// a real article. Group's last is 2.
	conn.mu.Lock()
	conn.articles[2] = controlArticle(t, "<post-gap@test>", "hc-after-gap")
	conn.fetchErr = map[int]error{
		1: fmt.Errorf("nntp ARTICLE 1: %w: 423 no such article in group", nntp.ErrNoSuchArticle),
	}
	conn.mu.Unlock()

	require.NoError(t, p.tick(t.Context()))
	assert.Equal(t, []string{"hc-after-gap"}, submitter.Calls(),
		"a confirmed gap at slot 1 must not block slot 2")
	assert.Equal(t, 2, p.HighWater(),
		"high-water must advance through the gap to the latest processed slot")
}

// TestControlPoller_HoldsHighWaterOnTransportFailure is the
// regression for the bug review caught: an ArticleByNumber transport
// failure (TCP reset, deadline exceeded mid-read, server 5xx) must
// NOT advance the high-water mark. The previous implementation
// advanced past ANY error, which silently dropped real RUN_REQUESTs
// whenever NNTP had a transient hiccup.
//
// The test plants a real article at slot 1 and a fetch error at the
// same slot that does NOT wrap nntp.ErrNoSuchArticle. The poller
// must surface the error from tick (so Run logs at WARN), leave
// HighWater at 0 so the next tick re-fetches, and not call Submit.
// Then on the second tick the fetch error is removed and the article
// flows through — proving the at-least-once delivery contract holds
// across transient failures.
func TestControlPoller_HoldsHighWaterOnTransportFailure(t *testing.T) {
	conn := &fakeControlConn{articles: map[int]string{}}
	submitter := &fakeSubmitter{}
	p := newTestControlPoller(t, conn, submitter)
	require.NoError(t, p.SeedHighWater(t.Context()))

	// Plant the real article at slot 1, but inject a transport-style
	// failure for slot 1 that does NOT wrap ErrNoSuchArticle. This
	// models the wire shape produced by a 5xx server response or a
	// connection reset mid-read.
	transientErr := errors.New("nntp ARTICLE 1: read tcp: connection reset by peer")
	conn.mu.Lock()
	conn.articles[1] = controlArticle(t, "<live@test>", "hc-live")
	conn.fetchErr = map[int]error{1: transientErr}
	conn.mu.Unlock()

	// First tick: tick MUST return the transient error (not nil) so
	// Run's WARN logger sees it. HighWater stays at 0 so the next
	// tick redrives the same article.
	err := p.tick(t.Context())
	require.Error(t, err, "transport failures must surface as tick errors so operators see them")
	assert.False(t, errors.Is(err, nntp.ErrNoSuchArticle),
		"a transport failure must not be confused with a confirmed gap")
	assert.Empty(t, submitter.Calls(),
		"transport failure must not have submitted anything")
	assert.Equal(t, 0, p.HighWater(),
		"high-water MUST NOT advance past a transient failure — that's the bug guard")

	// Recovery tick: clear the fetch error. The same article (at the
	// same slot) flows through because we left high-water put.
	conn.mu.Lock()
	delete(conn.fetchErr, 1)
	conn.mu.Unlock()

	require.NoError(t, p.tick(t.Context()))
	assert.Equal(t, []string{"hc-live"}, submitter.Calls(),
		"recovery tick must process the article we held back during the failure")
	assert.Equal(t, 1, p.HighWater(),
		"successful recovery must finally advance the high-water mark")
}

// TestControlPoller_TransportFailureBlocksLaterArticles documents the
// in-order delivery tradeoff that follows from the high-water hold:
// while the failing article is stuck, articles posted at LATER slots
// are not processed either. The poller will not skip ahead — that
// would reorder requests and lose the failure signal. Operators see
// the WARN log and can intervene.
func TestControlPoller_TransportFailureBlocksLaterArticles(t *testing.T) {
	conn := &fakeControlConn{articles: map[int]string{}}
	submitter := &fakeSubmitter{}
	p := newTestControlPoller(t, conn, submitter)
	require.NoError(t, p.SeedHighWater(t.Context()))

	// Slot 1 fails transient; slot 2 is a real article. Both exist in
	// the spool — the failure is at the FETCH layer, not the spool.
	transientErr := errors.New("i/o timeout on slot 1")
	conn.mu.Lock()
	conn.articles[1] = controlArticle(t, "<first@test>", "hc-first")
	conn.articles[2] = controlArticle(t, "<second@test>", "hc-second")
	conn.fetchErr = map[int]error{1: transientErr}
	conn.mu.Unlock()

	err := p.tick(t.Context())
	require.Error(t, err, "transport failure must surface")
	assert.Empty(t, submitter.Calls(),
		"walk must stop at the failed article rather than skipping ahead")
	assert.Equal(t, 0, p.HighWater(),
		"high-water must remain pinned behind the failed slot")

	// Clear the failure and re-tick — both flow through in order.
	conn.mu.Lock()
	delete(conn.fetchErr, 1)
	conn.mu.Unlock()

	require.NoError(t, p.tick(t.Context()))
	assert.Equal(t, []string{"hc-first", "hc-second"}, submitter.Calls(),
		"recovery must process both queued articles in original order")
	assert.Equal(t, 2, p.HighWater())
}

// TestControlPoller_TickBudgetExpiresMidWalk pins the per-tick
// budget contract: when an ArticleByNumber call mid-walk surfaces a
// deadline-exceeded error — the wire shape of a tick whose shared
// per-tick budget straddled this fetch — the poller stops the walk,
// leaves the high-water mark anchored at the last successful slot,
// and the next tick (with a fresh budget) resumes from highWater+1
// and runs to completion. Without this contract, a backlog catch-up
// could either lose the next-up article (if the walk silently
// advanced past the failed fetch) or block all later requests
// indefinitely (if the walk never resumed).
//
// The test also asserts the deadline applied before each in-tick
// fetch is the SAME value — exact equality, not approximate. This
// directly proves the implementation uses ONE budget per tick (one
// time.Now().Add(controlTickBudget) call) rather than resetting it
// per article. The previous per-article reset would produce
// monotonically-increasing deadlines that fail this equality check.
func TestControlPoller_TickBudgetExpiresMidWalk(t *testing.T) {
	conn := &fakeControlConn{articles: map[int]string{}}
	submitter := &fakeSubmitter{}
	p := newTestControlPoller(t, conn, submitter)
	require.NoError(t, p.SeedHighWater(t.Context()))

	// Plant three real articles. Slot 2's fetch will surface a
	// deadline-exceeded error — modelling a tick budget that ran
	// out partway through this fetch (article 1 already drained
	// most of it on a slow embedded server).
	conn.mu.Lock()
	conn.articles[1] = controlArticle(t, "<a@test>", "hc-1")
	conn.articles[2] = controlArticle(t, "<b@test>", "hc-2")
	conn.articles[3] = controlArticle(t, "<c@test>", "hc-3")
	conn.fetchErr = map[int]error{
		2: fmt.Errorf("nntp ARTICLE 2: read tcp: %w", os.ErrDeadlineExceeded),
	}
	// Reset deadline tracking after seed so we only count
	// SetDeadline calls made during the tick we are inspecting.
	conn.deadlines = nil
	conn.mu.Unlock()

	// First tick: article 1 succeeds and Submits, article 2 returns
	// deadline-exceeded which the transport-failure branch surfaces
	// to the caller. The walk stops with HighWater pinned at 1.
	err := p.tick(t.Context())
	require.Error(t, err, "deadline-exceeded mid-walk must surface")
	assert.ErrorIs(t, err, os.ErrDeadlineExceeded,
		"the surfaced error must preserve the deadline-exceeded sentinel for operators")
	assert.False(t, errors.Is(err, nntp.ErrNoSuchArticle),
		"a budget overrun must NOT be confused with a confirmed gap")
	assert.Equal(t, []string{"hc-1"}, submitter.Calls(),
		"only the article fetched before the budget expired should have reached Submit")
	assert.Equal(t, 1, p.HighWater(),
		"high-water must stay at the last successful slot when the budget overruns")

	// Validate the per-tick budget contract directly. The
	// fakeControlConn records every SetDeadline call: the first is
	// the dial+GROUP timeout, then one per ArticleByNumber. All the
	// fetch deadlines must be EXACTLY equal because the production
	// code computes tickDeadline once and re-asserts the same value
	// on each iteration.
	conn.mu.Lock()
	deadlines := append([]time.Time(nil), conn.deadlines...)
	conn.mu.Unlock()
	require.GreaterOrEqual(t, len(deadlines), 3,
		"expected dial+GROUP deadline plus at least two ArticleByNumber deadlines, got %d", len(deadlines))
	fetchDeadlines := deadlines[1:] // drop the dial+GROUP entry
	for i := 1; i < len(fetchDeadlines); i++ {
		assert.True(t, fetchDeadlines[i].Equal(fetchDeadlines[0]),
			"all in-tick fetch deadlines must share the same value (per-tick budget); call %d differed: %v vs %v",
			i, fetchDeadlines[i], fetchDeadlines[0])
	}

	// Recovery tick: clear the deadline-exceeded injection and let
	// the next walk run to completion. The poller must re-dial,
	// resume from highWater+1, and process both held articles in
	// the original posting order on the same tick.
	conn.mu.Lock()
	delete(conn.fetchErr, 2)
	conn.mu.Unlock()

	require.NoError(t, p.tick(t.Context()))
	assert.Equal(t, []string{"hc-1", "hc-2", "hc-3"}, submitter.Calls(),
		"recovery tick must resume from the held slot and finish the walk in order")
	assert.Equal(t, 3, p.HighWater(),
		"successful recovery must finally advance the high-water mark to the last article")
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
