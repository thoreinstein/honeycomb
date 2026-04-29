package broker

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	hclog "github.com/theappiary/honeycomb/internal/log"
	"github.com/theappiary/honeycomb/internal/nntp"
	"github.com/theappiary/honeycomb/internal/protocol"
)

// controlPollDefaultInterval is the tick cadence used when
// WithControlPollInterval is not set. 2 seconds balances "hc run feels
// interactive" against wasted NNTP round trips on an idle daemon: most
// requests turn into a single GROUP call that advertises the same
// high-water mark the poller already saw, and the server acks in
// milliseconds.
const controlPollDefaultInterval = 2 * time.Second

// controlPollMinInterval floors the tick cadence so a misconfigured
// operator can't turn the poller into a tight loop. 200ms is the lower
// bound the embedded NNTP server comfortably absorbs with a dozen
// concurrent clients; below it, the GROUP+ARTICLE round trips start
// stacking up.
const controlPollMinInterval = 200 * time.Millisecond

// controlTickBudget caps the cumulative wall-clock the poller
// spends fetching articles in a single tick. It is applied as a
// shared absolute deadline against the ControlConn before every
// ArticleByNumber call: whichever fetch within the walk straddles
// the deadline surfaces a deadline-exceeded error, tick() treats
// that as transient (no high-water advance), and the next tick
// dials fresh and resumes from highWater+1 thanks to the existing
// monotonic high-water bookkeeping.
//
// The budget exists so a large catch-up backlog cannot wedge the
// poller goroutine for an unbounded stretch — newly-arrived
// requests must not wait behind a slow walk through stale ones.
// 5s is a generous budget for the embedded NNTP server (single-
// digit-ms ARTICLE round trips on a healthy spool), so steady-state
// ticks finish well inside it; the budget only bites under
// pathological backlog or wire-level slowness, exactly the cases
// where dropping the walk and re-trying is the right move.
//
// controlDialTimeout covers dial + GROUP separately so a slow
// connect cannot consume the article-fetch budget.
const controlTickBudget = 5 * time.Second

// controlDialTimeout bounds the dial + GROUP probe at the start of
// each tick. Sized the same as controlTickBudget because both
// touch the same embedded NNTP server, but kept as a separate
// constant so the two ceilings can move independently if dial
// latency ever needs different handling than the per-tick fetch
// budget.
const controlDialTimeout = 5 * time.Second

// ControlSubmitter is the narrow slice of Broker the ControlPoller
// uses. Defined consumer-side so the poller is directly unit-testable
// against a recorder instead of a full broker wiring.
type ControlSubmitter interface {
	Submit(ctx context.Context, ticketID string) (string, error)
}

// ControlDialer returns a connected NNTP client (or an error). The
// default production implementation wraps nntp.DialContext against the
// daemon's NNTP address. Tests inject a fake that hands back a
// net.Pipe-backed client so the poller can be exercised without
// binding a TCP socket.
type ControlDialer func(ctx context.Context) (ControlConn, error)

// ControlConn is the minimal NNTP connection surface the ControlPoller
// needs: select a group, walk new articles by number, close. Extracted
// so tests can substitute a fake without depending on *nntp.Client
// internals.
type ControlConn interface {
	Group(name string) (count, first, last int, err error)
	ArticleByNumber(num int) (string, error)
	Close() error
	SetDeadline(t time.Time) error
}

// controlConnFromClient bridges a real *nntp.Client to the
// ControlConn interface. Split out so the NewControlPoller path can
// reference nntp.DialContext without breaking testability.
func controlConnFromClient(c *nntp.Client) ControlConn {
	return c
}

// ControlPoller watches the daemon-control newsgroup for RUN_REQUEST
// articles and hands each one to the broker's Submit. A high-water
// mark persisted across ticks prevents the poller from double-
// submitting the same request when a GROUP response includes articles
// it already processed. Duplicate-submit protection is defence in
// depth — but both layers live in the poller, not the broker. The
// high-water mark is the fast path. The poller-local `seen` map below
// catches the residual cases (e.g. high-water snapped backwards by a
// rebuilt spool, or a transient Submit failure that retried after a
// duplicate was already accepted) within this process lifetime. It
// is wiped on daemon restart, and Broker.Submit itself has no
// Message-ID-keyed idempotency: any caller that bypasses the poller
// would create a fresh task. Today the poller is the only writer to
// the control group's downstream, so process-local de-dup is enough.
//
// The poller is intentionally minimal — it does not persist its own
// state to Dolt. On daemon restart the high-water is reset to the
// current group last, so articles posted while the daemon was offline
// are skipped. That is the correct behaviour: a stale RUN_REQUEST
// whose requester has long since given up is not a request the daemon
// should silently resurrect. The client re-issues on retry.
//
// Submit failure semantics: when Broker.Submit returns an error, the
// poller intentionally does NOT advance the high-water mark past the
// failed article. The walk for the current tick stops at the failure
// and the next tick re-fetches the same article and retries Submit.
// This preserves at-least-once delivery across transient Dolt / NNTP /
// poster errors. A persistently failing article will block all
// requests posted after it; that's tolerable because the operator can
// see the failure in the WARN log and intervene, whereas a silently
// dropped RUN_REQUEST is invisible until somebody notices the work
// never started.
type ControlPoller struct {
	submitter ControlSubmitter
	dialer    ControlDialer
	repo      string
	group     string
	interval  time.Duration

	mu        sync.Mutex
	highWater int             // last article number processed
	seen      map[string]bool // Message-IDs already submitted this process lifetime
	seeded    bool            // true once SeedHighWater has succeeded; a failed seed leaves this false so Run / tick can retry. Guards Run from re-seeding when the daemon seeded externally.
}

// ControlPollerOption configures a ControlPoller.
type ControlPollerOption func(*ControlPoller)

// WithControlPollInterval overrides the poll cadence. Values below
// controlPollMinInterval are clamped up in Run. Zero (the default)
// inherits controlPollDefaultInterval.
func WithControlPollInterval(d time.Duration) ControlPollerOption {
	return func(p *ControlPoller) { p.interval = d }
}

// NewControlPoller constructs a poller. submitter, dialer, and repo
// are required; returns a validation error when any is missing so the
// daemon fails fast at wiring rather than producing a zombie goroutine.
func NewControlPoller(submitter ControlSubmitter, dialer ControlDialer, repo string, opts ...ControlPollerOption) (*ControlPoller, error) {
	switch {
	case submitter == nil:
		return nil, errors.New("controlpoller: submitter is required")
	case dialer == nil:
		return nil, errors.New("controlpoller: dialer is required")
	case strings.TrimSpace(repo) == "":
		return nil, errors.New("controlpoller: repo is required")
	}
	p := &ControlPoller{
		submitter: submitter,
		dialer:    dialer,
		repo:      repo,
		group:     protocol.ControlNewsgroup(repo),
		seen:      make(map[string]bool),
	}
	for _, o := range opts {
		o(p)
	}
	return p, nil
}

// NewNNTPControlDialer returns a ControlDialer backed by the real
// embedded NNTP server. Each call opens a fresh connection — the
// poller uses short-lived connections rather than a long-lived one so
// a stuck GROUP on one tick cannot wedge every subsequent tick.
func NewNNTPControlDialer(addr string) ControlDialer {
	return func(ctx context.Context) (ControlConn, error) {
		c, err := nntp.DialContext(ctx, addr)
		if err != nil {
			return nil, err
		}
		return controlConnFromClient(c), nil
	}
}

// Run starts the poll loop and blocks until ctx is cancelled. It
// returns ctx.Err() on normal shutdown; transient tick failures log at
// WARN and keep polling. Run is single-use per poller instance — the
// high-water bookkeeping assumes one sequential caller.
//
// Run will seed the high-water mark on first call unless SeedHighWater
// has already been invoked externally. The daemon (cmdUp) calls
// SeedHighWater synchronously BEFORE marking the daemon ready so the
// boot window between lock acquisition and "first tick" cannot lose a
// just-posted RUN_REQUEST; in that wiring Run finds p.seeded == true
// and skips the redundant seed.
func (p *ControlPoller) Run(ctx context.Context) error {
	logger := hclog.FromContext(ctx).With("component", "control-poller", "group", p.group)
	logger.InfoContext(ctx, "control poller starting", "interval", p.effectiveInterval())
	defer logger.InfoContext(ctx, "control poller stopped")

	// Seed the high-water on startup so the very first tick doesn't
	// re-process every article already in the group. A dial failure
	// here is non-fatal — the tick loop retries. Skipped when the
	// caller already invoked SeedHighWater (the daemon does this so
	// the lock-and-ready ordering can keep clients from posting before
	// the seed completes).
	p.mu.Lock()
	alreadySeeded := p.seeded
	p.mu.Unlock()
	if !alreadySeeded {
		if err := p.SeedHighWater(ctx); err != nil {
			logger.WarnContext(ctx, "control poller: initial seed failed; will retry on first tick",
				hclog.KeyError, err)
		}
	}

	ticker := time.NewTicker(p.effectiveInterval())
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if err := p.tick(ctx); err != nil {
				// Don't escalate transient NNTP errors — the loop
				// retries on the next tick. Log at WARN so operators
				// can diagnose a wedged substrate.
				logger.WarnContext(ctx, "control poller: tick failed; will retry",
					hclog.KeyError, err)
			}
		}
	}
}

// effectiveInterval clamps the configured interval to the minimum.
func (p *ControlPoller) effectiveInterval() time.Duration {
	d := p.interval
	if d <= 0 {
		d = controlPollDefaultInterval
	}
	if d < controlPollMinInterval {
		d = controlPollMinInterval
	}
	return d
}

// SeedHighWater selects the group once and records its current `last`
// as the starting high-water mark. Articles posted before daemon
// startup are intentionally skipped — see the type doc-comment.
//
// Called either by Run (the default — seed on first tick) or by the
// daemon (cmdUp) before marking the daemon ready. The latter wiring
// closes the boot-window race: a client cannot read "daemon ready"
// and then post an article that the seed walks past, because the
// "ready" signal is gated on this method completing.
//
// Seed is idempotent — calling it twice clamps the high-water mark to
// the latest server-reported value but never moves it backwards (a
// concurrent successful Submit may have already advanced it past
// last).
//
// Failure semantics: the seeded flag is ONLY set on success. A failed
// Seed leaves the poller un-seeded so subsequent callers (Run, or the
// daemon's boot-time recovery path) can either retry the seed or fall
// back to tick-time baseline-on-first-call. Marking seeded on failure
// would advertise "I have a baseline" while highWater is still 0, and
// the next tick would walk every pre-existing article from first to
// last — replaying stale RUN_REQUESTs from before the daemon started.
// The daemon (cmdUp) treats a Seed error as a fatal boot failure to
// preserve the lock-and-ready contract; Run's recovery path lives in
// tick().
func (p *ControlPoller) SeedHighWater(ctx context.Context) error {
	conn, err := p.dialer(ctx)
	if err != nil {
		return fmt.Errorf("dial: %w", err)
	}
	// Read-only NNTP probe — a Close failure here cannot affect the
	// seed result we already returned, and we have no recovery to
	// run on it. Logging would just add noise on shutdown when the
	// listener is already torn down.
	defer conn.Close() //nolint:errcheck

	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	}

	_, _, last, err := conn.Group(p.group)
	if err != nil {
		return fmt.Errorf("group: %w", err)
	}
	p.mu.Lock()
	// Don't move high-water backwards — a concurrent tick may have
	// already advanced it.
	p.highWater = max(p.highWater, last)
	p.seeded = true
	p.mu.Unlock()
	return nil
}

// tick performs a single poll pass: select the group, walk any
// articles with number > highWater, parse each, and submit qualifying
// RUN_REQUESTs. A qualifying article has Stage=StageControl and
// ControlKind=ControlKindRunRequest; anything else is logged and
// skipped so stray traffic in the control group (e.g. a future kind
// the daemon doesn't recognise) cannot wedge the loop.
//
// Submit failures stop the walk WITHOUT advancing the high-water
// mark, so the next tick re-fetches the failed article and retries.
// This preserves at-least-once delivery for transient broker errors
// (Dolt write hiccup, poster outage). Articles posted after the
// failed one stay queued until the failure clears — a tradeoff in
// favour of in-order processing and observability over throughput on
// a degraded broker.
func (p *ControlPoller) tick(ctx context.Context) error {
	logger := hclog.FromContext(ctx).With("component", "control-poller", "group", p.group)

	dialCtx, cancel := context.WithTimeout(ctx, controlDialTimeout)
	conn, err := p.dialer(dialCtx)
	cancel()
	if err != nil {
		return fmt.Errorf("dial: %w", err)
	}
	// Per-tick connection — short-lived and read-only. A Close error
	// at the end of the tick cannot un-process articles already
	// submitted, and the next tick dials fresh; surfacing it would
	// just spam WARN on graceful shutdown when the dialer goes away.
	defer conn.Close() //nolint:errcheck
	// Bound the GROUP probe with the dial budget. The per-ARTICLE
	// deadline is reset inside the walk loop below.
	_ = conn.SetDeadline(time.Now().Add(controlDialTimeout))

	_, first, last, err := conn.Group(p.group)
	if err != nil {
		return fmt.Errorf("group: %w", err)
	}

	p.mu.Lock()
	var hw int
	if !p.seeded {
		// First tick after a failed initial seed (only the Run path
		// reaches this — cmdUp treats a seed error as fatal). Treat the
		// current `last` as the baseline so we honour the documented
		// contract: pre-boot articles are skipped, only newly arriving
		// requests get processed. Without this branch, hw would default
		// to first-1 and the loop would replay every existing article.
		p.highWater = last
		p.seeded = true
		hw = last
	} else {
		// If the group was rebuilt or truncated, high-water could
		// predate the current article range — clamp up to first-1 so
		// we don't rescan articles the server has since forgotten.
		hw = max(p.highWater, first-1)
	}
	p.mu.Unlock()

	if last <= hw {
		return nil
	}

	// Compute one absolute deadline shared by every ArticleByNumber
	// call in this tick. Anchoring the budget here (after dial +
	// GROUP) means a slow connect cannot eat into the article-fetch
	// window — controlDialTimeout already covered that phase. Using
	// a single deadline across the walk caps how long the goroutine
	// can be tied up by a backlog: if the walk straddles
	// tickDeadline, a later ArticleByNumber surfaces a deadline-
	// exceeded error, the transport-failure branch below leaves the
	// high-water mark put, and the next tick re-dials and resumes
	// from highWater+1.
	tickDeadline := time.Now().Add(controlTickBudget)

	for num := hw + 1; num <= last; num++ {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		// Re-assert the shared per-tick deadline before every fetch.
		// SetDeadline takes an absolute time, so the same value
		// applies to every call — the budget cannot reset just
		// because we entered another iteration. The redundant call
		// is cheap and keeps the loop robust against any future
		// ControlConn implementation that resets the deadline as a
		// side effect of ArticleByNumber.
		_ = conn.SetDeadline(tickDeadline)
		raw, err := conn.ArticleByNumber(num)
		if err != nil {
			// The spool genuinely skips numbers in NNTP (an article
			// can be cancelled or expire mid-range), and the embedded
			// server returns 423 when that happens. That kind of
			// "confirmed gap" is the only case where it's safe to
			// advance past the article — the wire told us it's not
			// coming. Anything else (TCP reset, deadline-exceeded
			// read, garbled response, server 5xx) is transient and
			// MUST NOT advance the high-water mark, because the next
			// dial may succeed and the article we're staring at may
			// be a real RUN_REQUEST. Without the split, a brief NNTP
			// hiccup silently drops the work. Stop the walk on
			// non-gap errors so the next tick re-fetches; the error
			// surfaces at WARN via Run's tick-error handler.
			if errors.Is(err, nntp.ErrNoSuchArticle) {
				logger.DebugContext(ctx, "control poller: skip confirmed-missing article",
					"article_num", num, hclog.KeyError, err)
				p.advanceHighWater(num)
				continue
			}
			return fmt.Errorf("article %d: %w", num, err)
		}
		art, err := protocol.ParseArticle(raw)
		if err != nil {
			logger.WarnContext(ctx, "control poller: unparseable article; skipping",
				"article_num", num, hclog.KeyError, err)
			p.advanceHighWater(num)
			continue
		}

		if !p.qualifies(art) {
			logger.DebugContext(ctx, "control poller: skip non-run-request article",
				"article_num", num, "stage", string(art.Stage),
				"control_kind", art.ControlKind)
			p.advanceHighWater(num)
			continue
		}

		if err := p.handleRunRequest(ctx, art, num); err != nil {
			// Submit failed: leave high-water put so the next tick
			// retries this same article. Stop the walk so we don't
			// reorder requests by skipping ahead — re-attempting in
			// order keeps the operator's mental model intact and
			// matches the at-least-once contract documented on the
			// type. The error is already logged inside handleRunRequest.
			return nil
		}
		p.advanceHighWater(num)
	}
	return nil
}

// qualifies reports whether an article is a RUN_REQUEST the poller
// should submit. The stage + kind + status triple is the contract the
// thin client promises; anything else is filtered so the poller stays
// forward-compatible with future control-kinds.
func (p *ControlPoller) qualifies(a protocol.Article) bool {
	if a.Stage != protocol.StageControl {
		return false
	}
	if a.ControlKind != protocol.ControlKindRunRequest {
		return false
	}
	if a.Status != protocol.StatusSubmitted {
		return false
	}
	return true
}

// handleRunRequest dispatches a single qualifying article to the
// broker. Duplicates (same Message-ID submitted twice) are dropped at
// the seen-map; an empty TicketID is rejected with a WARN since the
// thin client is expected to validate before posting.
//
// Returns nil for both success and "skip without retry" outcomes
// (duplicate Message-ID, empty ticket id) — both are terminal for
// this article and the caller should advance the high-water mark.
// Returns the Submit error for transient broker failures so the caller
// can hold the high-water mark in place and retry on the next tick.
func (p *ControlPoller) handleRunRequest(ctx context.Context, art protocol.Article, num int) error {
	logger := hclog.FromContext(ctx).With(
		"component", "control-poller",
		"article_num", num,
		"article_msg_id", art.MessageID,
	)

	ticketID := strings.TrimSpace(art.TicketID)
	if ticketID == "" {
		logger.WarnContext(ctx, "control poller: run_request missing ticket id; dropping")
		return nil
	}

	p.mu.Lock()
	if p.seen[art.MessageID] {
		p.mu.Unlock()
		logger.DebugContext(ctx, "control poller: duplicate run_request message-id; skipping")
		return nil
	}
	p.seen[art.MessageID] = true
	p.mu.Unlock()

	logger.InfoContext(ctx, "control poller: submitting run_request",
		hclog.KeyTicketID, ticketID)

	taskID, err := p.submitter.Submit(ctx, ticketID)
	if err != nil {
		// Submit failures are rare (Dolt write, poster post) but
		// real; we WARN rather than panic so operators can see the
		// cause. The thin client's monitor will eventually surface
		// the missing task to the user.
		logger.WarnContext(ctx, "control poller: broker submit failed; will retry next tick",
			hclog.KeyTicketID, ticketID, hclog.KeyError, err)
		// Re-open the de-dup slot so the retry can pass the seen-map
		// guard. The caller (tick) will see the error and hold the
		// high-water mark steady so the next pass re-fetches this
		// article. Without both halves of this contract, a transient
		// failure would silently drop the request.
		p.mu.Lock()
		delete(p.seen, art.MessageID)
		p.mu.Unlock()
		return err
	}
	logger.InfoContext(ctx, "control poller: run_request accepted",
		hclog.KeyRunID, taskID, hclog.KeyTicketID, ticketID)
	return nil
}

// advanceHighWater moves the high-water mark forward monotonically.
// Ticks that iterate out-of-order (which should not happen but are
// defended against here) cannot move the mark backwards.
func (p *ControlPoller) advanceHighWater(num int) {
	p.mu.Lock()
	p.highWater = max(p.highWater, num)
	p.mu.Unlock()
}

// HighWater reports the poller's current high-water mark. Exposed for
// tests; production callers should not read it.
func (p *ControlPoller) HighWater() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.highWater
}
