package broker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/theappiary/honeycomb/internal/broker/task"
	hclog "github.com/theappiary/honeycomb/internal/log"
	"github.com/theappiary/honeycomb/internal/protocol"
)

// fakeTriager returns canned verdicts keyed by comment ID, falling
// back to a default verdict when the id is unknown. Invocations are
// captured for assertion.
type fakeTriager struct {
	mu         sync.Mutex
	verdicts   map[string]TriageVerdict
	defaultV   TriageVerdict
	err        error
	requests   []TriageRequest
	triageHook func(req TriageRequest) (TriageVerdict, error)
}

func (f *fakeTriager) Triage(_ context.Context, req TriageRequest) (TriageVerdict, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.triageLocked(req)
}

// triageLocked is the real per-request decision function. The lock
// must be held by the caller — TriageBatch grabs the lock once for
// the whole batch so multi-comment requests appear in `requests` in
// order and as a single contiguous run, which keeps tests that
// inspect ordering straightforward.
func (f *fakeTriager) triageLocked(req TriageRequest) (TriageVerdict, error) {
	f.requests = append(f.requests, req)
	if f.triageHook != nil {
		return f.triageHook(req)
	}
	if f.err != nil {
		return TriageVerdict{}, f.err
	}
	if v, ok := f.verdicts[req.CommentID]; ok {
		return v, nil
	}
	return f.defaultV, nil
}

// TriageBatch satisfies the Triager interface by mapping each request
// through the same per-request fixture as Triage. The fake collects
// errors as a per-batch all-or-nothing failure: a non-nil err on any
// entry returns immediately so tests modeling "the LLM 5xx'd" still
// see the agent's fallback path. Tests that want partial failure
// should use triageHook instead.
func (f *fakeTriager) TriageBatch(_ context.Context, reqs []TriageRequest) ([]TriageVerdict, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]TriageVerdict, 0, len(reqs))
	for _, req := range reqs {
		v, err := f.triageLocked(req)
		if err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, nil
}

// fakeReplier records AddReply invocations.
type fakeReplier struct {
	mu    sync.Mutex
	calls []fakeReplyCall
	err   error
}

type fakeReplyCall struct {
	Number             int
	InReplyToCommentID int64
	Body               string
}

func (f *fakeReplier) AddReply(_ context.Context, number int, inReplyToCommentID int64, body string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, fakeReplyCall{Number: number, InReplyToCommentID: inReplyToCommentID, Body: body})
	return f.err
}

// fakeTicketCreator records Create invocations and returns a
// fabricated ID.
type fakeTicketCreator struct {
	mu       sync.Mutex
	calls    []TicketCreateRequest
	err      error
	returnID string
}

func (f *fakeTicketCreator) Create(_ context.Context, req TicketCreateRequest) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, req)
	if f.err != nil {
		return "", f.err
	}
	id := f.returnID
	if id == "" {
		id = "bd-new-1"
	}
	return id, nil
}

// fakeFixer records Fix invocations. When fixHook is set it overrides
// the static result/err pair so tests can model "fail the first call,
// succeed the second" — the per-call hook receives the call index
// (0-based) so the same fixture can drive both halves of a flush
// retry test without two fixer instances.
type fakeFixer struct {
	mu      sync.Mutex
	calls   []CodeFixRequest
	result  CodeFixResult
	err     error
	fixHook func(callIdx int, req CodeFixRequest) (CodeFixResult, error)
}

func (f *fakeFixer) Fix(_ context.Context, req CodeFixRequest) (CodeFixResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	idx := len(f.calls)
	f.calls = append(f.calls, req)
	if f.fixHook != nil {
		return f.fixHook(idx, req)
	}
	return f.result, f.err
}

// commentAgentRunStore extends fakeRunStore with a RunRecord map
// keyed by runID so Get/Upsert round-trip PRState, which the loop
// guard depends on.
//
// appendSeenHook lets a test intercept every AppendSeenCommentIDs /
// AppendSeenReviewIDs call so failure modes (transient store outage,
// quota error, etc.) can be exercised deterministically. The hook is
// passed (slice, runID, ids); if it returns a non-nil error the
// underlying merge is skipped and the error is surfaced verbatim. A
// nil hook keeps the legacy "always succeed" posture so existing tests
// continue to pass without modification.
type commentAgentRunStore struct {
	fakeRunStore
	mu             sync.Mutex
	records        map[string]RunRecord
	appendSeenHook func(slice string, runID string, ids []string) error
}

func newCommentAgentRunStore() *commentAgentRunStore {
	return &commentAgentRunStore{
		fakeRunStore: fakeRunStore{history: make(map[string][]StageRecord)},
		records:      make(map[string]RunRecord),
	}
}

func (s *commentAgentRunStore) Get(_ context.Context, runID string) (RunRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.records[runID]
	if !ok {
		return RunRecord{}, ErrRunNotFound
	}
	return r, nil
}

func (s *commentAgentRunStore) Upsert(_ context.Context, record RunRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.records[record.RunID] = record
	return nil
}

// AppendSeenCommentIDs mirrors the DoltStore narrow-setter contract:
// merge the supplied IDs into the run record's PRState.SeenCommentIDs
// (sorted, deduped). A missing run surfaces ErrRunNotFound so the
// agent's batch flush can probe the failure mode under test. When
// appendSeenHook is set, it runs first and a non-nil return short-
// circuits the merge so tests can simulate transient store outages.
func (s *commentAgentRunStore) AppendSeenCommentIDs(_ context.Context, runID string, ids []string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.appendSeenHook != nil {
		if err := s.appendSeenHook("comment", runID, ids); err != nil {
			return err
		}
	}
	r, ok := s.records[runID]
	if !ok {
		return ErrRunNotFound
	}
	seen := make(map[string]struct{}, len(r.PRState.SeenCommentIDs)+len(ids))
	for _, existing := range r.PRState.SeenCommentIDs {
		seen[existing] = struct{}{}
	}
	for _, n := range ids {
		if n == "" {
			continue
		}
		seen[n] = struct{}{}
	}
	merged := make([]string, 0, len(seen))
	for x := range seen {
		merged = append(merged, x)
	}
	slices.Sort(merged)
	r.PRState.SeenCommentIDs = merged
	r.UpdatedAt = time.Now()
	s.records[runID] = r
	return nil
}

// AppendSeenReviewIDs mirrors AppendSeenCommentIDs against the
// SeenReviewIDs slice so tests can assert that EventPRReviewed batch
// entries land in the review namespace, not the comment one. When
// appendSeenHook is set, it runs first and a non-nil return short-
// circuits the merge so tests can simulate transient store outages.
func (s *commentAgentRunStore) AppendSeenReviewIDs(_ context.Context, runID string, ids []string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.appendSeenHook != nil {
		if err := s.appendSeenHook("review", runID, ids); err != nil {
			return err
		}
	}
	r, ok := s.records[runID]
	if !ok {
		return ErrRunNotFound
	}
	seen := make(map[string]struct{}, len(r.PRState.SeenReviewIDs)+len(ids))
	for _, existing := range r.PRState.SeenReviewIDs {
		seen[existing] = struct{}{}
	}
	for _, n := range ids {
		if n == "" {
			continue
		}
		seen[n] = struct{}{}
	}
	merged := make([]string, 0, len(seen))
	for x := range seen {
		merged = append(merged, x)
	}
	slices.Sort(merged)
	r.PRState.SeenReviewIDs = merged
	r.UpdatedAt = time.Now()
	s.records[runID] = r
	return nil
}

// BumpCommentIteration mirrors the DoltStore narrow-setter contract:
// atomically increment PRState.CommentIterations[threadRoot] for the
// given run while leaving every other RunRecord field untouched.
// Missing runs surface ErrRunNotFound so the agent's loop-guard path
// stays exercisable under test.
func (s *commentAgentRunStore) BumpCommentIteration(_ context.Context, runID, threadRoot string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.records[runID]
	if !ok {
		return ErrRunNotFound
	}
	if r.PRState.CommentIterations == nil {
		r.PRState.CommentIterations = make(map[string]int)
	}
	r.PRState.CommentIterations[threadRoot]++
	r.UpdatedAt = time.Now()
	s.records[runID] = r
	return nil
}

// BumpCheckIteration mirrors BumpCommentIteration against the
// CheckFixIterations namespace so the PRCheckFixAgent's per-check
// retry budget is testable under the same contract as the
// PRCommentsAgent's per-thread loop guard.
func (s *commentAgentRunStore) BumpCheckIteration(_ context.Context, runID, checkName string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.records[runID]
	if !ok {
		return ErrRunNotFound
	}
	if r.PRState.CheckFixIterations == nil {
		r.PRState.CheckFixIterations = make(map[string]int)
	}
	r.PRState.CheckFixIterations[checkName]++
	r.UpdatedAt = time.Now()
	s.records[runID] = r
	return nil
}

// setupCommentAgent wires up the agent + fakes; the returned
// channels/fakes are what tests assert on.
type commentAgentFixture struct {
	agent    *PRCommentsAgent
	observer *Observer
	store    *commentAgentRunStore
	fetcher  *fakeFetcher
	triager  *fakeTriager
	replier  *fakeReplier
	tickets  *fakeTicketCreator
	fixer    *fakeFixer

	mu     sync.Mutex
	events []BrokerEvent
}

func setupCommentAgent(t *testing.T, opts ...PRCommentsAgentOption) *commentAgentFixture {
	t.Helper()
	observer := NewObserver(16)
	store := newCommentAgentRunStore()
	fetcher := &fakeFetcher{articles: make(map[string]protocol.Article)}
	triager := &fakeTriager{verdicts: make(map[string]TriageVerdict)}
	replier := &fakeReplier{}
	tickets := &fakeTicketCreator{}
	fixer := &fakeFixer{}

	f := &commentAgentFixture{
		observer: observer,
		store:    store,
		fetcher:  fetcher,
		triager:  triager,
		replier:  replier,
		tickets:  tickets,
		fixer:    fixer,
	}

	emit := func(e BrokerEvent) {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.events = append(f.events, e)
	}

	// Compact the per-batch safety-net timeout so the triage flush
	// fires inside waitFor's 2 s deadline without sleeping the full
	// production 5 s. Caller-supplied options are appended AFTER so
	// a test that wants the default (or a different override) can
	// still set its own — last write wins.
	allOpts := append([]PRCommentsAgentOption{
		WithPRCommentsTriageBatchTimeout(50 * time.Millisecond),
	}, opts...)
	agent, err := NewPRCommentsAgent(observer, store, fetcher, triager, replier, tickets, fixer, emit, "honeycomb", allOpts...)
	require.NoError(t, err)
	f.agent = agent
	return f
}

func (f *commentAgentFixture) seedRun(runID, ticketID string) {
	f.store.records[runID] = RunRecord{
		RunID:    runID,
		TicketID: ticketID,
		State:    task.StateRunning,
		Stage:    protocol.StageImplement,
	}
}

func cmtEvent(runID string, commentID string) BrokerEvent {
	return BrokerEvent{
		Type:        EventPRCommented,
		TaskID:      runID,
		TicketID:    "hc-1",
		Stage:       protocol.StageImplement,
		State:       task.StateRunning,
		PRNumber:    42,
		PRCommentID: commentID,
		Timestamp:   time.Now(),
	}
}

// newInlineCmtEvent builds an inline-review-comment BrokerEvent.
// commentID/inReplyTo are the GraphQL node-IDs (used for dedup);
// restID/inReplyToRESTID are the legacy numeric REST ids GitHub
// returns alongside the node ids — they are what the comment agent
// hands to AddReply because the documented `/replies` endpoint
// requires the integer id, not the node id (see hc-4ni.17 review
// feedback).
func newInlineCmtEvent(runID string, commentID, inReplyTo string, restID, inReplyToRESTID int64, path string, line int) BrokerEvent {
	e := cmtEvent(runID, commentID)
	e.PRCommentInReplyTo = inReplyTo
	e.PRCommentRESTID = restID
	e.PRCommentInReplyToRESTID = inReplyToRESTID
	e.PRCommentPath = path
	e.PRCommentLine = line
	return e
}

func runCommentAgent(t *testing.T, agent *PRCommentsAgent) context.CancelFunc {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	done := make(chan struct{})
	go func() {
		_ = agent.Run(ctx)
		close(done)
	}()
	return func() {
		cancel()
		<-done
	}
}

// waitFor polls cond() until it returns true or the timeout fires.
// Keeps tests from racing the agent goroutine. The 5s ceiling
// accommodates CI runners with high scheduler jitter (a 2s ceiling
// flaked TestPRCommentsAgent_ApplyBatching_RebuffersOnFixerFailure on
// PR #162 even though it passes 50× locally) while still failing fast
// on a real hang.
func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("condition never met")
}

func TestNewPRCommentsAgent_Validation(t *testing.T) {
	validArgs := func() (*Observer, RunStore, NNTPFetcher, Triager, PRCommentReplier, TicketCreator, CodeFixer, func(BrokerEvent), string) {
		return NewObserver(1),
			newCommentAgentRunStore(),
			&fakeFetcher{},
			&fakeTriager{},
			&fakeReplier{},
			&fakeTicketCreator{},
			&fakeFixer{},
			func(BrokerEvent) {},
			"honeycomb"
	}

	t.Run("nil observer", func(t *testing.T) {
		_, s, f, tr, r, tk, fx, em, repo := validArgs()
		_, err := NewPRCommentsAgent(nil, s, f, tr, r, tk, fx, em, repo)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "observer")
	})
	t.Run("nil store", func(t *testing.T) {
		o, _, f, tr, r, tk, fx, em, repo := validArgs()
		_, err := NewPRCommentsAgent(o, nil, f, tr, r, tk, fx, em, repo)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "store")
	})
	t.Run("nil triager", func(t *testing.T) {
		o, s, f, _, r, tk, fx, em, repo := validArgs()
		_, err := NewPRCommentsAgent(o, s, f, nil, r, tk, fx, em, repo)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "triager")
	})
	t.Run("nil replier", func(t *testing.T) {
		o, s, f, tr, _, tk, fx, em, repo := validArgs()
		_, err := NewPRCommentsAgent(o, s, f, tr, nil, tk, fx, em, repo)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "replier")
	})
	t.Run("nil emit", func(t *testing.T) {
		o, s, f, tr, r, tk, fx, _, repo := validArgs()
		_, err := NewPRCommentsAgent(o, s, f, tr, r, tk, fx, nil, repo)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "emit callback")
	})
	t.Run("empty repo", func(t *testing.T) {
		o, s, f, tr, r, tk, fx, em, _ := validArgs()
		_, err := NewPRCommentsAgent(o, s, f, tr, r, tk, fx, em, "  ")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "repo")
	})
}

func TestPRCommentsAgent_FiltersIrrelevantEvents(t *testing.T) {
	fx := setupCommentAgent(t)
	fx.seedRun("run-filter", "hc-1")
	cancel := runCommentAgent(t, fx.agent)
	defer cancel()

	// Wrong type.
	fx.observer.ch <- BrokerEvent{Type: EventPROpened, TaskID: "run-filter"}
	// Empty TaskID.
	fx.observer.ch <- BrokerEvent{Type: EventPRCommented, TaskID: "", PRCommentID: "IC_kwDO_7"}
	// Empty comment ID.
	fx.observer.ch <- BrokerEvent{Type: EventPRCommented, TaskID: "run-filter", PRCommentID: ""}
	// Dismissed review.
	fx.observer.ch <- BrokerEvent{
		Type: EventPRReviewed, TaskID: "run-filter",
		PRReviewID: "PRR_kwDO_99", PRReviewState: "DISMISSED",
	}

	time.Sleep(150 * time.Millisecond)

	fx.triager.mu.Lock()
	defer fx.triager.mu.Unlock()
	assert.Empty(t, fx.triager.requests, "filtered events must never reach the triager")
}

func TestPRCommentsAgent_ReplyAction(t *testing.T) {
	fx := setupCommentAgent(t)
	fx.seedRun("run-reply", "hc-42")
	fx.triager.defaultV = TriageVerdict{
		Action:    TriageReply,
		Reason:    "explanation needed",
		ReplyBody: "The abstraction lives in X because Y.",
	}

	cancel := runCommentAgent(t, fx.agent)
	defer cancel()

	// Issue-style PR comment (no file anchor). GitHub's review-
	// comments replies endpoint does not accept issue-comment ids;
	// the reply MUST surface as a top-level PR comment, which
	// AddReply signals via inReplyToCommentID == 0.
	fx.observer.ch <- cmtEvent("run-reply", "IC_kwDO_101")

	waitFor(t, func() bool {
		fx.replier.mu.Lock()
		defer fx.replier.mu.Unlock()
		return len(fx.replier.calls) == 1
	})

	fx.replier.mu.Lock()
	defer fx.replier.mu.Unlock()
	require.Len(t, fx.replier.calls, 1)
	assert.Equal(t, 42, fx.replier.calls[0].Number)
	assert.Zero(t, fx.replier.calls[0].InReplyToCommentID,
		"issue-style PR comments must reply as a top-level comment (inReplyToCommentID==0)")
	assert.Contains(t, fx.replier.calls[0].Body, "abstraction lives in X")

	fx.fixer.mu.Lock()
	assert.Empty(t, fx.fixer.calls, "REPLY must not invoke the fixer")
	fx.fixer.mu.Unlock()

	fx.tickets.mu.Lock()
	assert.Empty(t, fx.tickets.calls, "REPLY must not open a ticket")
	fx.tickets.mu.Unlock()
}

// TestPRCommentsAgent_ReplyAction_InlineTopLevel covers the case
// where the event is an inline review comment with no
// PRCommentInReplyTo — the reply must thread under the comment
// itself via its own review-comment ID.
func TestPRCommentsAgent_ReplyAction_InlineTopLevel(t *testing.T) {
	fx := setupCommentAgent(t)
	fx.seedRun("run-inline-top", "hc-inline-top")
	fx.triager.defaultV = TriageVerdict{
		Action:    TriageReply,
		ReplyBody: "Thanks for the review.",
	}

	cancel := runCommentAgent(t, fx.agent)
	defer cancel()

	// Standalone top-level inline comment: has a file anchor,
	// no InReplyTo, REST id 501 with no parent REST id.
	fx.observer.ch <- newInlineCmtEvent("run-inline-top", "PRRC_kwDO_501", "", 501, 0, "foo.go", 1)

	waitFor(t, func() bool {
		fx.replier.mu.Lock()
		defer fx.replier.mu.Unlock()
		return len(fx.replier.calls) == 1
	})

	fx.replier.mu.Lock()
	defer fx.replier.mu.Unlock()
	require.Len(t, fx.replier.calls, 1)
	assert.Equal(t, int64(501), fx.replier.calls[0].InReplyToCommentID,
		"inline review comment without InReplyTo must thread under its own numeric REST id (the documented /replies endpoint requires the integer id, not the node id)")
}

// TestPRCommentsAgent_ReplyAction_InlineThreadReply covers the
// case where the event is a reply inside an existing inline
// review-comment thread; the reply must thread under the parent
// via PRCommentInReplyTo.
func TestPRCommentsAgent_ReplyAction_InlineThreadReply(t *testing.T) {
	fx := setupCommentAgent(t)
	fx.seedRun("run-inline-reply", "hc-inline-reply")
	fx.triager.defaultV = TriageVerdict{
		Action:    TriageReply,
		ReplyBody: "Acknowledged.",
	}

	cancel := runCommentAgent(t, fx.agent)
	defer cancel()

	// Child comment in an inline thread: PRCommentInReplyTo is set.
	// Reply must thread under the parent's REST id (600), NOT the
	// child's own (603).
	fx.observer.ch <- newInlineCmtEvent("run-inline-reply", "PRRC_kwDO_603", "PRRC_kwDO_600", 603, 600, "foo.go", 7)

	waitFor(t, func() bool {
		fx.replier.mu.Lock()
		defer fx.replier.mu.Unlock()
		return len(fx.replier.calls) == 1
	})

	fx.replier.mu.Lock()
	defer fx.replier.mu.Unlock()
	require.Len(t, fx.replier.calls, 1)
	assert.Equal(t, int64(600), fx.replier.calls[0].InReplyToCommentID,
		"inline thread reply must thread under the parent's numeric REST id (PRCommentInReplyToRESTID), not under the child's own id")
}

// TestPRCommentsAgent_ReplyAction_FormalReview covers the
// EventPRReviewed dispatch. A review ID is NOT a review-comment
// ID, so the reply must surface as a top-level PR comment.
func TestPRCommentsAgent_ReplyAction_FormalReview(t *testing.T) {
	fx := setupCommentAgent(t)
	fx.seedRun("run-review", "hc-review")
	fx.triager.defaultV = TriageVerdict{
		Action:    TriageReply,
		ReplyBody: "Thanks for the review.",
	}

	cancel := runCommentAgent(t, fx.agent)
	defer cancel()

	fx.observer.ch <- BrokerEvent{
		Type:          EventPRReviewed,
		TaskID:        "run-review",
		TicketID:      "hc-review",
		PRNumber:      42,
		PRReviewID:    "PRR_kwDO_700",
		PRReviewState: "CHANGES_REQUESTED",
		Timestamp:     time.Now(),
	}

	waitFor(t, func() bool {
		fx.replier.mu.Lock()
		defer fx.replier.mu.Unlock()
		return len(fx.replier.calls) == 1
	})

	fx.replier.mu.Lock()
	defer fx.replier.mu.Unlock()
	require.Len(t, fx.replier.calls, 1)
	assert.Equal(t, 42, fx.replier.calls[0].Number)
	assert.Zero(t, fx.replier.calls[0].InReplyToCommentID,
		"EventPRReviewed must reply as a top-level PR comment (inReplyToCommentID==0); review IDs are not review-comment IDs")
}

// TestPRCommentsAgent_DeferAction_FormalReview covers the
// EventPRReviewed DEFER path. The acknowledging reply must also
// route to the top-level PR-comment endpoint (inReplyToCommentID==0)
// rather than the inline review-comments /replies REST path.
func TestPRCommentsAgent_DeferAction_FormalReview(t *testing.T) {
	fx := setupCommentAgent(t)
	fx.seedRun("run-review-defer", "hc-review-defer")
	fx.triager.defaultV = TriageVerdict{
		Action:     TriageDefer,
		Reason:     "out of scope",
		DeferTitle: "Follow up on reviewer suggestion",
		ReplyBody:  "Tracked for a follow-up PR.",
	}

	cancel := runCommentAgent(t, fx.agent)
	defer cancel()

	fx.observer.ch <- BrokerEvent{
		Type:          EventPRReviewed,
		TaskID:        "run-review-defer",
		TicketID:      "hc-review-defer",
		PRNumber:      42,
		PRReviewID:    "PRR_kwDO_800",
		PRReviewState: "COMMENTED",
		Timestamp:     time.Now(),
	}

	waitFor(t, func() bool {
		fx.tickets.mu.Lock()
		defer fx.tickets.mu.Unlock()
		return len(fx.tickets.calls) == 1
	})
	waitFor(t, func() bool {
		fx.replier.mu.Lock()
		defer fx.replier.mu.Unlock()
		return len(fx.replier.calls) == 1
	})

	fx.replier.mu.Lock()
	defer fx.replier.mu.Unlock()
	require.Len(t, fx.replier.calls, 1)
	assert.Zero(t, fx.replier.calls[0].InReplyToCommentID,
		"EventPRReviewed DEFER reply must post as a top-level PR comment (inReplyToCommentID==0)")
}

func TestPRCommentsAgent_ApplyAction(t *testing.T) {
	fx := setupCommentAgent(t)
	fx.seedRun("run-apply", "hc-apply")
	fx.triager.defaultV = TriageVerdict{
		Action:    TriageApply,
		Reason:    "fix this typo",
		FixPrompt: "Rename ConfigurAtion to Configuration in foo.go",
	}
	fx.fixer.result = CodeFixResult{CommitSHA: "abcdef1234567890"}

	cancel := runCommentAgent(t, fx.agent)
	defer cancel()

	fx.observer.ch <- newInlineCmtEvent("run-apply", "PRRC_kwDO_202", "", 202, 0, "foo.go", 10)

	waitFor(t, func() bool {
		fx.fixer.mu.Lock()
		defer fx.fixer.mu.Unlock()
		return len(fx.fixer.calls) == 1
	})

	fx.fixer.mu.Lock()
	require.Len(t, fx.fixer.calls, 1)
	call := fx.fixer.calls[0]
	fx.fixer.mu.Unlock()
	assert.Equal(t, "run-apply", call.RunID)
	assert.Equal(t, "honeycomb/run-apply", call.Branch)
	require.Len(t, call.Fixes, 1)
	assert.Equal(t, "foo.go", call.Fixes[0].CommentPath)
	assert.Equal(t, 10, call.Fixes[0].CommentLine)
	assert.Contains(t, call.Fixes[0].FixPrompt, "Rename Configur")

	// Confirmation reply fires after the fix.
	waitFor(t, func() bool {
		fx.replier.mu.Lock()
		defer fx.replier.mu.Unlock()
		return len(fx.replier.calls) == 1
	})
	fx.replier.mu.Lock()
	defer fx.replier.mu.Unlock()
	assert.Contains(t, fx.replier.calls[0].Body, "abcdef1",
		"confirmation reply must reference the commit SHA")
	// Event is an inline review comment with no InReplyTo, so
	// the confirmation threads under the comment's own numeric
	// REST id (202). This is the only case where a non-zero
	// inReplyToCommentID is valid on the review-comments /replies
	// REST endpoint.
	assert.Equal(t, int64(202), fx.replier.calls[0].InReplyToCommentID,
		"inline review comment APPLY confirmation must thread under the comment's numeric REST id")
}

// TestPRCommentsAgent_ApplyBatching_FlushesOnTick pins the
// load-bearing contract for the new tick-boundary coalescing path:
// when WithPRCommentsApplyBatching is enabled, multiple APPLY
// verdicts on the same PR must NOT dispatch immediately; they must
// be held until the next EventPRPollerTick fires, at which point
// every buffered comment surfaces as a single CodeFixer.Fix
// invocation.
//
// The test seeds three inline review comments on PR #42, asserts
// the fixer is untouched while the buffer fills, then injects an
// EventPRPollerTick. After the flush the assertion is:
//
//   - Exactly ONE CodeFixRequest reached the fixer (not three).
//   - That request's Fixes slice carries three entries in insertion
//     order so the runner can produce the numbered-list prompt.
//   - Each comment received its own individual reply.
//   - Every comment's eventID landed in PRState.SeenCommentIDs via
//     the new AppendSeenCommentIDs path.
//   - One EventApplyBatchDispatched fired with BatchCount == 3.
func TestPRCommentsAgent_ApplyBatching_FlushesOnTick(t *testing.T) {
	// Long triage timeout pins the test to the tick-driven flush
	// path: the safety-net timer flushes BOTH triage AND apply when
	// it fires (see TimeoutFlushesApplyBatches), but this test must
	// observe the buffer staying populated between triage and the
	// tick. Without the override, setupCommentAgent's compact 50 ms
	// safety-net would drain apply before the test injects the tick.
	fx := setupCommentAgent(t,
		WithPRCommentsApplyBatching(0), // 0 → default cap (10)
		WithPRCommentsTriageBatchTimeout(10*time.Second),
	)
	fx.seedRun("run-batch", "hc-batch")
	// Per-event verdicts so each comment carries a distinct fix
	// prompt — proves the batch preserves per-entry data rather
	// than collapsing to a single instruction.
	fx.triager.verdicts = map[string]TriageVerdict{
		"PRRC_kwDO_a": {Action: TriageApply, FixPrompt: "fix one"},
		"PRRC_kwDO_b": {Action: TriageApply, FixPrompt: "fix two"},
		"PRRC_kwDO_c": {Action: TriageApply, FixPrompt: "fix three"},
	}
	fx.fixer.result = CodeFixResult{CommitSHA: "deadbeef1234567890"}

	cancel := runCommentAgent(t, fx.agent)
	defer cancel()

	// Buffer three APPLY verdicts on PR #42 without firing a tick.
	fx.observer.ch <- newInlineCmtEvent("run-batch", "PRRC_kwDO_a", "", 1001, 0, "a.go", 10)
	fx.observer.ch <- newInlineCmtEvent("run-batch", "PRRC_kwDO_b", "", 1002, 0, "b.go", 20)
	fx.observer.ch <- newInlineCmtEvent("run-batch", "PRRC_kwDO_c", "", 1003, 0, "c.go", 30)

	// Wait for the triage buffer to fully populate before ticking.
	// The long triage timeout (10 s above) keeps the safety-net
	// timer dormant during the assertion window, so the only path
	// from buffer to fixer is the explicit tick injected below —
	// which is the contract this test is pinning. Pre-this-change
	// the test waited on triager.requests == 3 because the compact
	// 50 ms safety-net drove an early triage flush; that no longer
	// holds because the timer also drains the apply buffer (see
	// TimeoutFlushesApplyBatches), which would race the
	// "fixer must not run before tick" assertion below.
	waitFor(t, func() bool {
		fx.agent.triageMu.Lock()
		defer fx.agent.triageMu.Unlock()
		b, ok := fx.agent.triageBatches[triageBatchKey("run-batch", 42)]
		return ok && len(b.entries) == 3
	})

	// Pre-tick assertion: NO fixer call has happened yet. With the
	// long triage timeout the safety-net timer is suppressed, so
	// the only path that could call the fixer is the tick injected
	// below — an unexpected fixer call here would mean handleEvent
	// is dispatching inline (the very regression this test pins).
	fx.fixer.mu.Lock()
	require.Empty(t, fx.fixer.calls, "fixer must not run before the tick boundary fires")
	fx.fixer.mu.Unlock()

	// Inject the tick. EventPRPollerTick has no TaskID — that's
	// the production shape, since the broker emits it as a global
	// signal once per poll cycle.
	fx.observer.ch <- BrokerEvent{Type: EventPRPollerTick, Timestamp: time.Now()}

	// Post-tick: exactly one Fix call carrying every buffered entry.
	waitFor(t, func() bool {
		fx.fixer.mu.Lock()
		defer fx.fixer.mu.Unlock()
		return len(fx.fixer.calls) == 1
	})
	fx.fixer.mu.Lock()
	require.Len(t, fx.fixer.calls, 1, "one tick → one Fix call regardless of buffered count")
	call := fx.fixer.calls[0]
	fx.fixer.mu.Unlock()

	assert.Equal(t, "run-batch", call.RunID)
	assert.Equal(t, "honeycomb/run-batch", call.Branch)
	require.Len(t, call.Fixes, 3, "every buffered APPLY must surface in one Fixes slice")

	// Insertion order is preserved so the runner can produce a
	// stable numbered-list prompt.
	assert.Equal(t, "a.go", call.Fixes[0].CommentPath)
	assert.Equal(t, "b.go", call.Fixes[1].CommentPath)
	assert.Equal(t, "c.go", call.Fixes[2].CommentPath)
	assert.Contains(t, call.Fixes[0].FixPrompt, "fix one")
	assert.Contains(t, call.Fixes[1].FixPrompt, "fix two")
	assert.Contains(t, call.Fixes[2].FixPrompt, "fix three")

	// Each comment receives its own reply — partial coverage is
	// the failure-mode the spec rejects, so all three must land.
	waitFor(t, func() bool {
		fx.replier.mu.Lock()
		defer fx.replier.mu.Unlock()
		return len(fx.replier.calls) == 3
	})
	fx.replier.mu.Lock()
	for _, c := range fx.replier.calls {
		assert.Contains(t, c.Body, "deadbee",
			"every batch reply must reference the shared commit SHA")
	}
	fx.replier.mu.Unlock()

	// Persistent seen-mark: every emitted comment ID ends up in
	// SeenCommentIDs via AppendSeenCommentIDs. The poller's next
	// tick keys off this slice to suppress re-emission.
	waitFor(t, func() bool {
		fx.store.mu.Lock()
		defer fx.store.mu.Unlock()
		return len(fx.store.records["run-batch"].PRState.SeenCommentIDs) == 3
	})
	fx.store.mu.Lock()
	got := append([]string(nil), fx.store.records["run-batch"].PRState.SeenCommentIDs...)
	fx.store.mu.Unlock()
	want := []string{"PRRC_kwDO_a", "PRRC_kwDO_b", "PRRC_kwDO_c"}
	slices.Sort(want)
	assert.Equal(t, want, got, "every batched comment must be persistently marked seen")

	// EventApplyBatchDispatched fires once per successful flush
	// with BatchCount and BatchCommentIDs populated.
	var batchEvents []BrokerEvent
	fx.mu.Lock()
	for _, e := range fx.events {
		if e.Type == EventApplyBatchDispatched {
			batchEvents = append(batchEvents, e)
		}
	}
	fx.mu.Unlock()
	require.Len(t, batchEvents, 1, "exactly one EventApplyBatchDispatched per flush")
	assert.Equal(t, 3, batchEvents[0].BatchCount)
	assert.Len(t, batchEvents[0].BatchCommentIDs, 3,
		"BatchCommentIDs must enumerate every comment in the dispatched batch")
	assert.Equal(t, "deadbeef1234567890", batchEvents[0].ArtifactRef,
		"ArtifactRef must carry the batch commit SHA so the TUI can deep-link")
}

// TestPRCommentsAgent_ApplyBatching_RebuffersOnFixerFailure pins the
// failure-retry contract for the tick-boundary path: when
// CodeFixer.Fix returns an error, the batched APPLY entries must
// remain queued so the NEXT EventPRPollerTick re-dispatches them.
//
// Why this matters: the GitHub poller short-circuits its tick when
// no new PR activity has landed (poller.go's `updatedAt + terminal
// check names unchanged` skip). Without re-buffering, a transient
// subagent failure would drop the entries permanently — the same
// comment IDs would never reappear in a future tick because the
// poller wouldn't even bother polling. The fix returns the entries
// to the buffer, so the next tick (driven by ANY trigger — a
// shared poll, an unrelated event) replays them.
//
// The test seeds two inline review comments on PR #42, configures
// the fixer to fail the first Fix call and succeed the second,
// then injects two ticks. After the first tick (failed) it
// asserts:
//
//   - EventDispatchFailed fired with Recoverable=true.
//   - SeenCommentIDs is still empty (no entry was persisted).
//   - replier.calls is empty (no per-comment confirmations).
//
// After the second tick (success) it asserts:
//
//   - The fixer was called twice with the SAME entries (retry).
//   - SeenCommentIDs now carries both IDs (retry succeeded).
//   - Each comment received exactly one reply (no double-fire).
func TestPRCommentsAgent_ApplyBatching_RebuffersOnFixerFailure(t *testing.T) {
	fx := setupCommentAgent(t,
		WithPRCommentsApplyBatching(0),
	)
	fx.seedRun("run-retry", "hc-retry")
	fx.triager.verdicts = map[string]TriageVerdict{
		"PRRC_kwDO_x": {Action: TriageApply, FixPrompt: "fix x"},
		"PRRC_kwDO_y": {Action: TriageApply, FixPrompt: "fix y"},
	}
	// Fail the first Fix call (transient subagent failure), succeed
	// on the retry. The hook captures the per-call payload so the
	// test can verify the second call carries the same comments.
	fx.fixer.fixHook = func(callIdx int, _ CodeFixRequest) (CodeFixResult, error) {
		if callIdx == 0 {
			return CodeFixResult{}, errors.New("subagent timed out")
		}
		return CodeFixResult{CommitSHA: "feedface00112233"}, nil
	}

	cancel := runCommentAgent(t, fx.agent)
	defer cancel()

	// Buffer two APPLY verdicts on PR #42.
	fx.observer.ch <- newInlineCmtEvent("run-retry", "PRRC_kwDO_x", "", 7001, 0, "x.go", 1)
	fx.observer.ch <- newInlineCmtEvent("run-retry", "PRRC_kwDO_y", "", 7002, 0, "y.go", 2)

	// Wait for the buffer to be fully populated before ticking.
	waitFor(t, func() bool {
		fx.triager.mu.Lock()
		defer fx.triager.mu.Unlock()
		return len(fx.triager.requests) == 2
	})

	// First tick: fixer fails. The entries must re-buffer.
	fx.observer.ch <- BrokerEvent{Type: EventPRPollerTick, Timestamp: time.Now()}

	// Wait until the failed Fix call has completed and the
	// EventDispatchFailed has been emitted.
	waitFor(t, func() bool {
		fx.fixer.mu.Lock()
		defer fx.fixer.mu.Unlock()
		return len(fx.fixer.calls) == 1
	})
	waitFor(t, func() bool {
		fx.mu.Lock()
		defer fx.mu.Unlock()
		for _, e := range fx.events {
			if e.Type == EventDispatchFailed && e.BatchCount == 2 {
				return true
			}
		}
		return false
	})

	// Pre-retry assertions: no commit, no replies, no seen-mark.
	fx.store.mu.Lock()
	require.Empty(t, fx.store.records["run-retry"].PRState.SeenCommentIDs,
		"failed flush must NOT persist any seen IDs — the next tick has to re-fire the same comments")
	fx.store.mu.Unlock()
	fx.replier.mu.Lock()
	require.Empty(t, fx.replier.calls,
		"no per-comment confirmation may be posted when the batch's commit was never created")
	fx.replier.mu.Unlock()

	// Second tick: fixer now succeeds, the buffered entries must be
	// re-dispatched. This is the load-bearing "retry" assertion.
	fx.observer.ch <- BrokerEvent{Type: EventPRPollerTick, Timestamp: time.Now()}

	waitFor(t, func() bool {
		fx.fixer.mu.Lock()
		defer fx.fixer.mu.Unlock()
		return len(fx.fixer.calls) == 2
	})

	fx.fixer.mu.Lock()
	require.Len(t, fx.fixer.calls, 2,
		"second tick must redispatch the failed batch — without the retry the entries would be lost permanently")
	retried := fx.fixer.calls[1]
	fx.fixer.mu.Unlock()
	require.Len(t, retried.Fixes, 2,
		"retry must carry every entry from the failed batch")
	assert.Equal(t, "x.go", retried.Fixes[0].CommentPath,
		"insertion order must be preserved on retry")
	assert.Equal(t, "y.go", retried.Fixes[1].CommentPath)

	// Post-retry assertions: now the work has landed. SeenCommentIDs
	// holds both entries, replier received both confirmations, and
	// no entries leaked across PRs.
	waitFor(t, func() bool {
		fx.store.mu.Lock()
		defer fx.store.mu.Unlock()
		return len(fx.store.records["run-retry"].PRState.SeenCommentIDs) == 2
	})
	fx.store.mu.Lock()
	gotIDs := append([]string(nil), fx.store.records["run-retry"].PRState.SeenCommentIDs...)
	fx.store.mu.Unlock()
	wantIDs := []string{"PRRC_kwDO_x", "PRRC_kwDO_y"}
	slices.Sort(wantIDs)
	assert.Equal(t, wantIDs, gotIDs,
		"successful retry must persistently mark every entry's comment ID")

	waitFor(t, func() bool {
		fx.replier.mu.Lock()
		defer fx.replier.mu.Unlock()
		return len(fx.replier.calls) == 2
	})
	fx.replier.mu.Lock()
	require.Len(t, fx.replier.calls, 2,
		"each entry receives exactly one confirmation — duplicates would mean the failed flush also replied")
	fx.replier.mu.Unlock()
}

// TestPRCommentsAgent_ApplyBatching_PersistsReviewIDsToReviewSlice
// pins the namespace-routing contract: when an APPLY verdict
// originates from EventPRReviewed (a formal review), its activity
// ID MUST land in PRState.SeenReviewIDs, NOT SeenCommentIDs. The
// translator's per-namespace dedup loop probes the matching slice
// for each event type — a review ID stored under SeenCommentIDs
// would never match the next poll's SeenReviewIDs check, so the
// same review would re-fire on every poll / baseline reset.
//
// The test mixes one EventPRCommented and one EventPRReviewed on
// the same PR so a single flush exercises both namespaces, then
// asserts each ID landed in the slice that matches its source
// event type.
func TestPRCommentsAgent_ApplyBatching_PersistsReviewIDsToReviewSlice(t *testing.T) {
	fx := setupCommentAgent(t,
		WithPRCommentsApplyBatching(0),
	)
	fx.seedRun("run-mixed", "hc-mixed")
	fx.triager.verdicts = map[string]TriageVerdict{
		"PRRC_kwDO_inline": {Action: TriageApply, FixPrompt: "fix inline comment"},
		"PRR_kwDO_review":  {Action: TriageApply, FixPrompt: "fix review feedback"},
	}
	fx.fixer.result = CodeFixResult{CommitSHA: "cafebabe11223344"}

	cancel := runCommentAgent(t, fx.agent)
	defer cancel()

	// One inline review comment: dedupes against SeenCommentIDs.
	fx.observer.ch <- newInlineCmtEvent("run-mixed", "PRRC_kwDO_inline", "", 9001, 0, "z.go", 5)
	// One formal review (EventPRReviewed): dedupes against
	// SeenReviewIDs. The triager keys verdicts off CommentID, which
	// eventIDFor maps to PRReviewID for review events — so the
	// verdict map above uses the review ID directly.
	fx.observer.ch <- BrokerEvent{
		Type:          EventPRReviewed,
		TaskID:        "run-mixed",
		TicketID:      "hc-mixed",
		PRNumber:      42,
		PRReviewID:    "PRR_kwDO_review",
		PRReviewState: "CHANGES_REQUESTED",
		PRReviewBody:  "fix review feedback",
		Timestamp:     time.Now(),
	}

	waitFor(t, func() bool {
		fx.triager.mu.Lock()
		defer fx.triager.mu.Unlock()
		return len(fx.triager.requests) == 2
	})

	// Inject the tick to flush the batch.
	fx.observer.ch <- BrokerEvent{Type: EventPRPollerTick, Timestamp: time.Now()}

	// One Fix call carrying both entries, then a successful flush.
	waitFor(t, func() bool {
		fx.fixer.mu.Lock()
		defer fx.fixer.mu.Unlock()
		return len(fx.fixer.calls) == 1
	})
	waitFor(t, func() bool {
		fx.store.mu.Lock()
		defer fx.store.mu.Unlock()
		r := fx.store.records["run-mixed"]
		return len(r.PRState.SeenCommentIDs) == 1 && len(r.PRState.SeenReviewIDs) == 1
	})

	fx.store.mu.Lock()
	gotComments := append([]string(nil), fx.store.records["run-mixed"].PRState.SeenCommentIDs...)
	gotReviews := append([]string(nil), fx.store.records["run-mixed"].PRState.SeenReviewIDs...)
	fx.store.mu.Unlock()

	assert.Equal(t, []string{"PRRC_kwDO_inline"}, gotComments,
		"EventPRCommented APPLY entry must land in SeenCommentIDs")
	assert.Equal(t, []string{"PRR_kwDO_review"}, gotReviews,
		"EventPRReviewed APPLY entry must land in SeenReviewIDs — NOT SeenCommentIDs, "+
			"because the translator's per-namespace dedup loop keys off the matching slice")
	// Crucially: the review ID must NOT also appear in SeenCommentIDs.
	// Mixing the two namespaces would mark the review as seen in the
	// wrong slice, leaving the canonical SeenReviewIDs check unable to
	// suppress re-emission on the next poll.
	assert.NotContains(t, gotComments, "PRR_kwDO_review",
		"review IDs must not leak into the SeenCommentIDs namespace — the translator dedups review events against SeenReviewIDs only")
}

func TestPRCommentsAgent_DeferAction(t *testing.T) {
	fx := setupCommentAgent(t)
	fx.seedRun("run-defer", "hc-defer")
	fx.triager.defaultV = TriageVerdict{
		Action:      TriageDefer,
		Reason:      "out of scope for this PR",
		DeferTitle:  "Consider adopting feature Y in a follow-up",
		DeferLabels: []string{"enhancement", "followup"},
		ReplyBody:   "Good idea, but out of scope.",
	}

	cancel := runCommentAgent(t, fx.agent)
	defer cancel()

	fx.observer.ch <- cmtEvent("run-defer", "IC_kwDO_303")

	waitFor(t, func() bool {
		fx.tickets.mu.Lock()
		defer fx.tickets.mu.Unlock()
		return len(fx.tickets.calls) == 1
	})
	fx.tickets.mu.Lock()
	require.Len(t, fx.tickets.calls, 1)
	tc := fx.tickets.calls[0]
	fx.tickets.mu.Unlock()
	assert.Equal(t, "Consider adopting feature Y in a follow-up", tc.Title)
	assert.Equal(t, "hc-defer", tc.ParentID)
	assert.Contains(t, tc.Labels, "enhancement")
	assert.Contains(t, tc.Body, "Discovered via PR #42")

	waitFor(t, func() bool {
		fx.replier.mu.Lock()
		defer fx.replier.mu.Unlock()
		return len(fx.replier.calls) == 1
	})
	fx.replier.mu.Lock()
	defer fx.replier.mu.Unlock()
	assert.Contains(t, fx.replier.calls[0].Body, "bd-new-1",
		"reply must mention the created ticket id")
	// Originating event is an issue-style comment (no file
	// anchor); DEFER acknowledgement must route to the top-
	// level PR-comment endpoint.
	assert.Zero(t, fx.replier.calls[0].InReplyToCommentID,
		"issue-style DEFER reply must post as a top-level PR comment (inReplyToCommentID==0)")
}

// TestPRCommentsAgent_DispatchShieldSurvivesCallerCancel pins the
// "tickets create: beads create: context canceled" regression on the
// PRCommentsAgent's DEFER path. Pre-fix, handleDefer passed its
// caller ctx straight into tickets.Create, so when the pipeline's
// Cleanup cancelled the agent's Run ctx microseconds after
// handleDefer entered Create, the in-flight bd subprocess saw a
// cancelled ctx and surfaced "context canceled". Post-fix,
// handleDefer wraps the call in context.WithoutCancel(ctx) +
// WithTimeout so the per-call ctx outlives caller-ctx cancellation.
// Mirrors prautoopener_test.go's
// TestPRAutoOpener_CleanupMidCallDoesNotKillExternalOps.
func TestPRCommentsAgent_DispatchShieldSurvivesCallerCancel(t *testing.T) {
	t.Parallel()

	createStarted := make(chan struct{})
	createReleased := make(chan struct{})
	var capturedCallCtxErr error

	tickets := &shieldTicketCreator{
		hook: func(callCtx context.Context, _ TicketCreateRequest) (string, error) {
			close(createStarted)
			<-createReleased
			capturedCallCtxErr = callCtx.Err()
			return "bd-shield", nil
		},
	}
	store := newCommentAgentRunStore()
	store.records["run-shield"] = RunRecord{RunID: "run-shield", TicketID: "hc-shield"}
	agent, err := NewPRCommentsAgent(
		NewObserver(8),
		store,
		&fakeFetcher{articles: make(map[string]protocol.Article)},
		&fakeTriager{verdicts: make(map[string]TriageVerdict)},
		&fakeReplier{},
		tickets,
		&fakeFixer{},
		func(BrokerEvent) {},
		"shield-repo",
	)
	require.NoError(t, err)

	req := TriageRequest{
		RunID:      "run-shield",
		TicketID:   "hc-shield",
		PRNumber:   7,
		CommentID:  "IC_kwDO_shield",
		ThreadRoot: "IC_kwDO_shield",
	}
	v := TriageVerdict{
		Action:     TriageDefer,
		Reason:     "shield",
		DeferTitle: "shield",
		ReplyBody:  "shield ack",
	}

	callerCtx, callerCancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = agent.handleDefer(callerCtx, req, v)
	}()

	select {
	case <-createStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("tickets.Create was never invoked")
	}

	// Simulate the pipeline's Cleanup cancelling the agent's Run ctx
	// while bd-create is mid-flight. Pre-fix this would propagate
	// into Create's ctx and SIGKILL the bd subprocess.
	callerCancel()
	close(createReleased)

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("handleDefer never returned after cancel")
	}

	assert.NoError(t, capturedCallCtxErr,
		"per-call ctx must not have been cancelled when caller ctx was cancelled — the WithoutCancel shield is what makes this work")
}

// TestPRCommentsAgent_DropAction pins the DROP dispatch contract:
// a DROP verdict must perform every "successful no-op" piece of
// bookkeeping (mark the comment seen in PRState.SeenCommentIDs,
// emit EventTriageDropped on the operator-facing channel) without
// invoking ANY of the side-effecting collaborators (replier,
// ticket creator, fixer). The plan calls this out as the load-
// bearing contract for DROP: a wrong DROP that slipped a side-
// effect through would silently strand reviewer feedback.
func TestPRCommentsAgent_DropAction(t *testing.T) {
	fx := setupCommentAgent(t)
	fx.seedRun("run-drop", "hc-drop")
	fx.triager.defaultV = TriageVerdict{
		Action: TriageDrop,
		Reason: "bot overview comment, no action needed",
	}

	cancel := runCommentAgent(t, fx.agent)
	defer cancel()

	fx.observer.ch <- cmtEvent("run-drop", "IC_kwDO_drop_1")

	// The DROP path is purely bookkeeping — nothing observable hits
	// the replier / ticket creator / fixer. Wait on the persisted
	// SeenCommentIDs as the observable signal that the dispatch
	// completed (mirrors TestPRCommentsAgent_SkipsTerminalPR).
	waitFor(t, func() bool {
		fx.store.mu.Lock()
		defer fx.store.mu.Unlock()
		rec := fx.store.records["run-drop"]
		return slices.Contains(rec.PRState.SeenCommentIDs, "IC_kwDO_drop_1")
	})

	// No side effects on any of the action-handling collaborators.
	fx.replier.mu.Lock()
	assert.Empty(t, fx.replier.calls, "DROP must not post a reply")
	fx.replier.mu.Unlock()
	fx.tickets.mu.Lock()
	assert.Empty(t, fx.tickets.calls, "DROP must not open a ticket")
	fx.tickets.mu.Unlock()
	fx.fixer.mu.Lock()
	assert.Empty(t, fx.fixer.calls, "DROP must not invoke the fixer")
	fx.fixer.mu.Unlock()

	// EventTriageDropped must surface on the operator channel so the
	// Events Log can render the no-op alongside real verdicts —
	// without it, an operator scanning the log would see the
	// EventTriageVerdict line and then silence, which reads as the
	// agent silently swallowing the comment.
	waitFor(t, func() bool {
		fx.mu.Lock()
		defer fx.mu.Unlock()
		for _, e := range fx.events {
			if e.Type == EventTriageDropped {
				return true
			}
		}
		return false
	})
	fx.mu.Lock()
	defer fx.mu.Unlock()
	var dropped *BrokerEvent
	for i := range fx.events {
		if fx.events[i].Type == EventTriageDropped {
			dropped = &fx.events[i]
			break
		}
	}
	require.NotNil(t, dropped, "EventTriageDropped must be emitted")
	assert.Equal(t, "run-drop", dropped.RunID,
		"RunID must propagate so observers can correlate with the run")
	assert.Equal(t, 42, dropped.PRNumber)
	assert.Equal(t, "IC_kwDO_drop_1", dropped.ThreadRoot,
		"ThreadRoot must identify the dropped comment for operator audit")
	assert.Contains(t, dropped.Reason, "bot overview",
		"Reason must surface the LLM rationale for operator audit")
}

func TestPRCommentsAgent_LoopGuardSkipsBeyondCeiling(t *testing.T) {
	fx := setupCommentAgent(t, WithPRCommentsMaxIterations(1))
	fx.seedRun("run-loop", "hc-loop")
	// Pre-populate the iteration counter as if we've already replied
	// once to thread root PRRC_kwDO_500.
	fx.store.records["run-loop"] = RunRecord{
		RunID:    "run-loop",
		TicketID: "hc-loop",
		State:    task.StateRunning,
		Stage:    protocol.StageImplement,
		PRState: PRState{
			CommentIterations: map[string]int{
				"PRRC_kwDO_500": 1,
			},
		},
	}
	fx.triager.defaultV = TriageVerdict{Action: TriageReply, ReplyBody: "hello"}

	cancel := runCommentAgent(t, fx.agent)
	defer cancel()

	// Incoming comment on the SAME thread root — should be skipped.
	fx.observer.ch <- newInlineCmtEvent("run-loop", "PRRC_kwDO_501", "PRRC_kwDO_500", 501, 500, "x.go", 1)
	time.Sleep(150 * time.Millisecond)

	fx.triager.mu.Lock()
	assert.Empty(t, fx.triager.requests, "triager must not fire for a thread past the ceiling")
	fx.triager.mu.Unlock()
	fx.replier.mu.Lock()
	assert.Empty(t, fx.replier.calls)
	fx.replier.mu.Unlock()
}

func TestPRCommentsAgent_LoopGuardBumpsCounter(t *testing.T) {
	fx := setupCommentAgent(t, WithPRCommentsMaxIterations(2))
	fx.seedRun("run-bump", "hc-bump")
	fx.triager.defaultV = TriageVerdict{Action: TriageReply, ReplyBody: "ack"}

	cancel := runCommentAgent(t, fx.agent)
	defer cancel()

	fx.observer.ch <- cmtEvent("run-bump", "IC_kwDO_600")
	waitFor(t, func() bool {
		fx.replier.mu.Lock()
		defer fx.replier.mu.Unlock()
		return len(fx.replier.calls) == 1
	})
	// After one handled event, CommentIterations["IC_kwDO_600"]=1.
	waitFor(t, func() bool {
		fx.store.mu.Lock()
		defer fx.store.mu.Unlock()
		rec := fx.store.records["run-bump"]
		return rec.PRState.CommentIterations["IC_kwDO_600"] == 1
	})
}

func TestPRCommentsAgent_DedupSkipsRepeatedEventID(t *testing.T) {
	fx := setupCommentAgent(t)
	fx.seedRun("run-dedup", "hc-dedup")
	fx.triager.defaultV = TriageVerdict{Action: TriageReply, ReplyBody: "ok"}

	cancel := runCommentAgent(t, fx.agent)
	defer cancel()

	fx.observer.ch <- cmtEvent("run-dedup", "IC_kwDO_700")
	waitFor(t, func() bool {
		fx.replier.mu.Lock()
		defer fx.replier.mu.Unlock()
		return len(fx.replier.calls) == 1
	})

	// Same (runID, commentID) again should not re-invoke.
	fx.observer.ch <- cmtEvent("run-dedup", "IC_kwDO_700")
	time.Sleep(150 * time.Millisecond)
	fx.replier.mu.Lock()
	defer fx.replier.mu.Unlock()
	assert.Len(t, fx.replier.calls, 1)
}

// TestPRCommentsAgent_SkipsTerminalPR exercises the intake gate that
// short-circuits processing for PRs whose RunRecord.PRState.LastState
// has reached "merged" or "closed". Once the merge-cleanup agent has
// reaped the worktree, an APPLY action cannot commit; even REPLY/DEFER
// burns LLM budget on a thread that the human can no longer act on.
//
// The gate must:
//   - keep the triager idle (no LLM call),
//   - keep the replier / fixer / ticket creator idle (no side effects),
//   - mark the event processed in-memory so the same event isn't re-
//     evaluated within the lifetime of this agent process,
//   - persist the event ID into PRState.SeenCommentIDs (or
//     SeenReviewIDs) so a translator baseline reset / restart doesn't
//     re-emit the event after the dedup cache is gone.
func TestPRCommentsAgent_SkipsTerminalPR(t *testing.T) {
	cases := []struct {
		name      string
		lastState string
	}{
		{"merged", "merged"},
		{"closed", "closed"},
		// Casing variants: PRState constants are lowercase, but the
		// gate must defend against an upper-case row sneaking in via a
		// hand-edit or future serializer change.
		{"merged uppercase", "MERGED"},
		{"closed mixed-case", "Closed"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fx := setupCommentAgent(t)
			runID := "run-term-" + tc.lastState
			fx.store.records[runID] = RunRecord{
				RunID:    runID,
				TicketID: "hc-term",
				State:    task.StateRunning,
				Stage:    protocol.StageImplement,
				PRState: PRState{
					PRNumber:  42,
					LastState: tc.lastState,
				},
			}
			fx.triager.defaultV = TriageVerdict{Action: TriageReply, ReplyBody: "should never run"}

			cancel := runCommentAgent(t, fx.agent)
			defer cancel()

			fx.observer.ch <- cmtEvent(runID, "IC_kwDO_terminal")

			// The skip path is synchronous — the agent updates the
			// store before pulling the next event off the channel —
			// but the goroutine still needs a tick to run. Wait on
			// the persisted SeenCommentIDs as the observable signal.
			waitFor(t, func() bool {
				fx.store.mu.Lock()
				defer fx.store.mu.Unlock()
				rec := fx.store.records[runID]
				return len(rec.PRState.SeenCommentIDs) == 1
			})

			fx.triager.mu.Lock()
			assert.Empty(t, fx.triager.requests, "terminal-state PR must not invoke the triager")
			fx.triager.mu.Unlock()
			fx.replier.mu.Lock()
			assert.Empty(t, fx.replier.calls, "terminal-state PR must not post a reply")
			fx.replier.mu.Unlock()
			fx.fixer.mu.Lock()
			assert.Empty(t, fx.fixer.calls, "terminal-state PR must not invoke the fixer")
			fx.fixer.mu.Unlock()
			fx.tickets.mu.Lock()
			assert.Empty(t, fx.tickets.calls, "terminal-state PR must not open a ticket")
			fx.tickets.mu.Unlock()

			fx.store.mu.Lock()
			rec := fx.store.records[runID]
			fx.store.mu.Unlock()
			assert.Equal(t, []string{"IC_kwDO_terminal"}, rec.PRState.SeenCommentIDs,
				"event ID must be persisted into PRState.SeenCommentIDs so the translator does not re-emit it after a baseline reset")

			fx.agent.mu.Lock()
			assert.True(t, fx.agent.processed[dedupKey(runID, "IC_kwDO_terminal")],
				"in-memory dedup must record the skipped event so it isn't re-evaluated this lifetime")
			fx.agent.mu.Unlock()
		})
	}
}

// TestPRCommentsAgent_SkipsTerminalPR_Review covers the EventPRReviewed
// branch of the intake gate: the persisted seen-id slice the agent
// updates is SeenReviewIDs (not SeenCommentIDs), and the review-
// dispatch side effects must also stay quiet.
func TestPRCommentsAgent_SkipsTerminalPR_Review(t *testing.T) {
	fx := setupCommentAgent(t)
	fx.store.records["run-term-review"] = RunRecord{
		RunID:    "run-term-review",
		TicketID: "hc-term-review",
		State:    task.StateRunning,
		Stage:    protocol.StageImplement,
		PRState: PRState{
			PRNumber:  42,
			LastState: "merged",
		},
	}
	fx.triager.defaultV = TriageVerdict{Action: TriageReply, ReplyBody: "should never run"}

	cancel := runCommentAgent(t, fx.agent)
	defer cancel()

	fx.observer.ch <- BrokerEvent{
		Type:          EventPRReviewed,
		TaskID:        "run-term-review",
		TicketID:      "hc-term-review",
		PRNumber:      42,
		PRReviewID:    "PRR_kwDO_terminal",
		PRReviewState: "CHANGES_REQUESTED",
		Timestamp:     time.Now(),
	}

	waitFor(t, func() bool {
		fx.store.mu.Lock()
		defer fx.store.mu.Unlock()
		rec := fx.store.records["run-term-review"]
		return len(rec.PRState.SeenReviewIDs) == 1
	})

	fx.triager.mu.Lock()
	assert.Empty(t, fx.triager.requests)
	fx.triager.mu.Unlock()
	fx.replier.mu.Lock()
	assert.Empty(t, fx.replier.calls)
	fx.replier.mu.Unlock()

	fx.store.mu.Lock()
	rec := fx.store.records["run-term-review"]
	fx.store.mu.Unlock()
	assert.Equal(t, []string{"PRR_kwDO_terminal"}, rec.PRState.SeenReviewIDs,
		"review event ID must be persisted into SeenReviewIDs (not SeenCommentIDs)")
	assert.Empty(t, rec.PRState.SeenCommentIDs,
		"a review event must not pollute SeenCommentIDs — the two slices live in different namespaces")
}

// TestPRCommentsAgent_SkipsTerminalPR_AlreadySeen guards against a
// double-append on a transient retry: if the translator's seen-id slice
// already carries the eventID (e.g. the poller emitted, the agent
// processed once, the run later transitioned to merged, and the same
// event somehow re-appeared), the gate must NOT duplicate the entry.
func TestPRCommentsAgent_SkipsTerminalPR_AlreadySeen(t *testing.T) {
	fx := setupCommentAgent(t)
	fx.store.records["run-term-already"] = RunRecord{
		RunID:    "run-term-already",
		TicketID: "hc-term-already",
		State:    task.StateRunning,
		Stage:    protocol.StageImplement,
		PRState: PRState{
			PRNumber:       42,
			LastState:      "merged",
			SeenCommentIDs: []string{"IC_kwDO_already"},
		},
	}

	cancel := runCommentAgent(t, fx.agent)
	defer cancel()

	fx.observer.ch <- cmtEvent("run-term-already", "IC_kwDO_already")

	// Wait for the agent's in-memory dedup to reflect the skip — the
	// store write is a no-op in this branch (slice already contains
	// the id), so the persisted slice is the wrong signal to wait on.
	waitFor(t, func() bool {
		fx.agent.mu.Lock()
		defer fx.agent.mu.Unlock()
		return fx.agent.processed[dedupKey("run-term-already", "IC_kwDO_already")]
	})

	fx.store.mu.Lock()
	defer fx.store.mu.Unlock()
	rec := fx.store.records["run-term-already"]
	assert.Equal(t, []string{"IC_kwDO_already"}, rec.PRState.SeenCommentIDs,
		"already-seen IDs must not be appended a second time")
}

// TestPRCommentsAgent_SkipsSelfAuthoredEvents exercises the self-
// author gate installed by WithPRCommentsSelfLogin. Events whose
// PRCommentAuthor / PRReviewAuthor matches the configured login
// must be dropped before the triager runs and persisted into the
// per-PR seen-id slices so a baseline reset / restart does not re-
// emit them.
//
// The gate is the load-bearing guard against self-loops: without
// it, every reply the agent posts under its own gh token round-
// trips through the poller and re-enters the comment pipeline.
// Once the iteration ceiling per thread is exhausted the loop
// guard kicks in, but until then the agent would burn triage
// budget against its own replies.
func TestPRCommentsAgent_SkipsSelfAuthoredEvents(t *testing.T) {
	cases := []struct {
		name      string
		runID     string
		event     BrokerEvent
		seenSlice func(rec RunRecord) []string
		eventID   string
	}{
		{
			name:  "issue-style comment authored by self",
			runID: "run-self-issue",
			event: func() BrokerEvent {
				e := cmtEvent("run-self-issue", "IC_kwDO_self_1")
				e.PRCommentAuthor = "honeycomb-bot"
				return e
			}(),
			seenSlice: func(rec RunRecord) []string { return rec.PRState.SeenCommentIDs },
			eventID:   "IC_kwDO_self_1",
		},
		{
			name:  "inline review comment authored by self",
			runID: "run-self-inline",
			event: func() BrokerEvent {
				e := newInlineCmtEvent("run-self-inline", "PRRC_kwDO_self_2", "", 502, 0, "foo.go", 1)
				e.PRCommentAuthor = "honeycomb-bot"
				return e
			}(),
			seenSlice: func(rec RunRecord) []string { return rec.PRState.SeenCommentIDs },
			eventID:   "PRRC_kwDO_self_2",
		},
		{
			name:  "formal review authored by self",
			runID: "run-self-review",
			event: BrokerEvent{
				Type:           EventPRReviewed,
				TaskID:         "run-self-review",
				TicketID:       "hc-self-review",
				PRNumber:       42,
				PRReviewID:     "PRR_kwDO_self_3",
				PRReviewState:  "COMMENTED",
				PRReviewAuthor: "honeycomb-bot",
				Timestamp:      time.Now(),
			},
			seenSlice: func(rec RunRecord) []string { return rec.PRState.SeenReviewIDs },
			eventID:   "PRR_kwDO_self_3",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fx := setupCommentAgent(t, WithPRCommentsSelfLogin("honeycomb-bot"))
			fx.seedRun(tc.runID, "hc-self")
			fx.triager.defaultV = TriageVerdict{Action: TriageReply, ReplyBody: "should never run"}

			cancel := runCommentAgent(t, fx.agent)
			defer cancel()

			fx.observer.ch <- tc.event

			// Wait on the persisted seen-id slice — the gate marks
			// the event seen synchronously after dropping, so this
			// is the latest observable signal in the skip path.
			waitFor(t, func() bool {
				fx.store.mu.Lock()
				defer fx.store.mu.Unlock()
				rec := fx.store.records[tc.runID]
				return len(tc.seenSlice(rec)) == 1
			})

			fx.triager.mu.Lock()
			assert.Empty(t, fx.triager.requests, "self-authored event must not invoke the triager")
			fx.triager.mu.Unlock()
			fx.replier.mu.Lock()
			assert.Empty(t, fx.replier.calls, "self-authored event must not post a reply")
			fx.replier.mu.Unlock()
			fx.fixer.mu.Lock()
			assert.Empty(t, fx.fixer.calls, "self-authored event must not invoke the fixer")
			fx.fixer.mu.Unlock()
			fx.tickets.mu.Lock()
			assert.Empty(t, fx.tickets.calls, "self-authored event must not open a ticket")
			fx.tickets.mu.Unlock()

			fx.store.mu.Lock()
			rec := fx.store.records[tc.runID]
			fx.store.mu.Unlock()
			assert.Equal(t, []string{tc.eventID}, tc.seenSlice(rec),
				"self-authored event ID must be persisted into the per-PR seen-id slice so it isn't re-emitted after a baseline reset")

			fx.agent.mu.Lock()
			assert.True(t, fx.agent.processed[dedupKey(tc.runID, tc.eventID)],
				"in-memory dedup must record the self-authored event so it isn't re-evaluated this lifetime")
			fx.agent.mu.Unlock()
		})
	}
}

// TestPRCommentsAgent_NoSelfLoginAllowsSelfEvents is the negative
// pair for TestPRCommentsAgent_SkipsSelfAuthoredEvents: when no
// selfLogin is configured (the failed-identity-lookup path), the
// gate is not installed and an event whose author matches what
// would have been the self-login flows through to the triager
// just like any other comment. This guards against an over-eager
// future change that installs the gate even when the option is
// omitted, which would silently swallow real reviewer comments
// during a temporary gh auth outage.
func TestPRCommentsAgent_NoSelfLoginAllowsSelfEvents(t *testing.T) {
	fx := setupCommentAgent(t)
	fx.seedRun("run-no-self", "hc-no-self")
	fx.triager.defaultV = TriageVerdict{Action: TriageReply, ReplyBody: "ok"}

	cancel := runCommentAgent(t, fx.agent)
	defer cancel()

	e := cmtEvent("run-no-self", "IC_kwDO_no_self")
	e.PRCommentAuthor = "honeycomb-bot"
	fx.observer.ch <- e

	waitFor(t, func() bool {
		fx.replier.mu.Lock()
		defer fx.replier.mu.Unlock()
		return len(fx.replier.calls) == 1
	})

	fx.triager.mu.Lock()
	assert.Len(t, fx.triager.requests, 1,
		"with no self-login configured, the gate must be absent and the event must reach the triager")
	fx.triager.mu.Unlock()
}

// TestPRCommentsAgent_SelfLoginIsTrimmed locks in the contract that
// WithPRCommentsSelfLogin trims whitespace and ignores empty values
// so a misconfigured operator value (e.g. " " from a stray env var)
// cannot silently match every comment whose author is empty.
func TestPRCommentsAgent_SelfLoginIsTrimmed(t *testing.T) {
	cases := []struct {
		name        string
		login       string
		expectGated bool
	}{
		{name: "empty string disables gate", login: "", expectGated: false},
		{name: "whitespace-only disables gate", login: "   ", expectGated: false},
		{name: "trimmed value enables gate", login: "  honeycomb-bot  ", expectGated: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fx := setupCommentAgent(t, WithPRCommentsSelfLogin(tc.login))
			fx.seedRun("run-trim", "hc-trim")
			fx.triager.defaultV = TriageVerdict{Action: TriageReply, ReplyBody: "ok"}

			cancel := runCommentAgent(t, fx.agent)
			defer cancel()

			e := cmtEvent("run-trim", "IC_kwDO_trim")
			e.PRCommentAuthor = "honeycomb-bot"
			fx.observer.ch <- e

			if tc.expectGated {
				// Gated events are persisted into the seen-id
				// slice via markEventSeen.
				waitFor(t, func() bool {
					fx.store.mu.Lock()
					defer fx.store.mu.Unlock()
					rec := fx.store.records["run-trim"]
					return len(rec.PRState.SeenCommentIDs) == 1
				})
				fx.triager.mu.Lock()
				assert.Empty(t, fx.triager.requests, "gate should drop event before triage")
				fx.triager.mu.Unlock()
			} else {
				// Without the gate, the event flows to the
				// replier as a normal reply.
				waitFor(t, func() bool {
					fx.replier.mu.Lock()
					defer fx.replier.mu.Unlock()
					return len(fx.replier.calls) == 1
				})
			}
		})
	}
}

// TestSelfAuthorGate locks in the gate's pure-function contract so
// changes to commentAuthorFor or the gate's matching rules surface
// as test failures rather than runtime regressions.
func TestSelfAuthorGate(t *testing.T) {
	gate := selfAuthorGate("honeycomb-bot")
	cases := []struct {
		name       string
		event      BrokerEvent
		wantDrop   bool
		wantReason string
	}{
		{
			name: "issue comment matches",
			event: BrokerEvent{
				Type:            EventPRCommented,
				PRCommentAuthor: "honeycomb-bot",
			},
			wantDrop:   true,
			wantReason: "self-authored event",
		},
		{
			name: "issue comment from other author",
			event: BrokerEvent{
				Type:            EventPRCommented,
				PRCommentAuthor: "alice",
			},
			wantDrop: false,
		},
		{
			name: "review matches",
			event: BrokerEvent{
				Type:           EventPRReviewed,
				PRReviewAuthor: "honeycomb-bot",
			},
			wantDrop:   true,
			wantReason: "self-authored event",
		},
		{
			name: "review from other author",
			event: BrokerEvent{
				Type:           EventPRReviewed,
				PRReviewAuthor: "alice",
			},
			wantDrop: false,
		},
		{
			name: "case-sensitive: different casing does not match",
			event: BrokerEvent{
				Type:            EventPRCommented,
				PRCommentAuthor: "HONEYCOMB-BOT",
			},
			wantDrop: false,
		},
		{
			name: "empty author does not match non-empty login",
			event: BrokerEvent{
				Type:            EventPRCommented,
				PRCommentAuthor: "",
			},
			wantDrop: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			drop, reason := gate(tc.event)
			assert.Equal(t, tc.wantDrop, drop)
			assert.Equal(t, tc.wantReason, reason)
		})
	}
}

// TestIsTerminalPRState locks in the case-insensitive matching used by
// the intake gate so a future PRState constant rename or serializer
// change can't silently regress the gate.
func TestIsTerminalPRState(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want bool
	}{
		{"open lowercase", "open", false},
		{"empty string", "", false},
		{"unknown", "draft", false},
		{"merged lowercase", "merged", true},
		{"closed lowercase", "closed", true},
		{"merged uppercase", "MERGED", true},
		{"closed mixed-case", "Closed", true},
		{"merged with surrounding whitespace", "  merged  ", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, isTerminalPRState(tc.in))
		})
	}
}

func TestPRCommentsAgent_TriagerErrorSkipsDispatch(t *testing.T) {
	fx := setupCommentAgent(t)
	fx.seedRun("run-terr", "hc-terr")
	fx.triager.err = errors.New("llm down")

	cancel := runCommentAgent(t, fx.agent)
	defer cancel()

	fx.observer.ch <- cmtEvent("run-terr", "IC_kwDO_800")
	time.Sleep(150 * time.Millisecond)

	fx.replier.mu.Lock()
	assert.Empty(t, fx.replier.calls, "triager errors must not produce a reply")
	fx.replier.mu.Unlock()

	// The comment MUST NOT be marked processed so the poller can
	// retry on the next tick.
	fx.agent.mu.Lock()
	defer fx.agent.mu.Unlock()
	assert.Empty(t, fx.agent.processed, "failed events must remain undeduped so retry works")
}

func TestPRCommentsAgent_AssemblesArticles(t *testing.T) {
	fx := setupCommentAgent(t)
	fx.seedRun("run-ctx", "hc-ctx")

	const implMsg = "<impl@honeycomb.local>"
	const analyzeMsg = "<analyze@honeycomb.local>"
	fx.fetcher.articles[implMsg] = protocol.Article{
		MessageID: implMsg, Stage: protocol.StageImplement, Body: "impl body",
	}
	fx.fetcher.articles[analyzeMsg] = protocol.Article{
		MessageID: analyzeMsg, Stage: protocol.StageAnalyze, Body: "analyze body",
	}
	fx.store.history["run-ctx"] = []StageRecord{
		{RunID: "run-ctx", Stage: protocol.StageImplement, ExitCode: 0, ResultMessageID: implMsg},
		{RunID: "run-ctx", Stage: protocol.StageAnalyze, ExitCode: 0, ResultMessageID: analyzeMsg},
	}
	fx.triager.defaultV = TriageVerdict{Action: TriageReply, ReplyBody: "ok"}

	cancel := runCommentAgent(t, fx.agent)
	defer cancel()

	fx.observer.ch <- cmtEvent("run-ctx", "IC_kwDO_900")
	waitFor(t, func() bool {
		fx.triager.mu.Lock()
		defer fx.triager.mu.Unlock()
		return len(fx.triager.requests) == 1
	})

	fx.triager.mu.Lock()
	defer fx.triager.mu.Unlock()
	require.Len(t, fx.triager.requests, 1)
	req := fx.triager.requests[0]
	assert.Equal(t, "run-ctx", req.RunID)
	assert.Equal(t, "honeycomb/run-ctx", req.Branch)
	// Two stages seeded, two articles present.
	assert.Len(t, req.Articles, 2)
	bodies := make([]string, 0, len(req.Articles))
	for _, a := range req.Articles {
		bodies = append(bodies, a.Body)
	}
	assert.ElementsMatch(t, []string{"impl body", "analyze body"}, bodies)
}

func TestThreadRootFor(t *testing.T) {
	cases := []struct {
		name string
		e    BrokerEvent
		want string
	}{
		{"comment without reply", BrokerEvent{Type: EventPRCommented, PRCommentID: "IC_10"}, "IC_10"},
		{"comment with reply", BrokerEvent{Type: EventPRCommented, PRCommentID: "PRRC_11", PRCommentInReplyTo: "PRRC_10"}, "PRRC_10"},
		{"review always its own id", BrokerEvent{Type: EventPRReviewed, PRReviewID: "PRR_99"}, "PRR_99"},
		{"other event type returns empty string", BrokerEvent{Type: EventPROpened}, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, threadRootFor(tc.e))
		})
	}
}

// TestReplyInReplyToFor locks in the narrower ID space that
// PRCommentReplier.AddReply accepts: GitHub's review-comments
// `/replies` REST endpoint takes the integer REST id of an inline
// review comment (not a review id, not an issue-comment id, not a
// node-id), so the agent must return 0 for anything that isn't an
// inline review comment.
func TestReplyInReplyToFor(t *testing.T) {
	cases := []struct {
		name string
		e    BrokerEvent
		want int64
	}{
		{
			name: "issue-style comment routes to top-level PR comment",
			e:    BrokerEvent{Type: EventPRCommented, PRCommentID: "IC_10"},
			want: 0,
		},
		{
			name: "inline comment without InReplyTo threads under itself",
			e: BrokerEvent{
				Type: EventPRCommented, PRCommentID: "PRRC_20", PRCommentRESTID: 20,
				PRCommentPath: "foo.go", PRCommentLine: 3,
			},
			want: 20,
		},
		{
			name: "inline thread reply threads under parent",
			e: BrokerEvent{
				Type: EventPRCommented, PRCommentID: "PRRC_31", PRCommentRESTID: 31,
				PRCommentInReplyTo: "PRRC_30", PRCommentInReplyToRESTID: 30,
				PRCommentPath: "foo.go", PRCommentLine: 3,
			},
			want: 30,
		},
		{
			name: "inline with whitespace-only path treated as issue-style",
			e: BrokerEvent{
				Type: EventPRCommented, PRCommentID: "PRRC_40", PRCommentRESTID: 40,
				PRCommentPath: "   ",
			},
			want: 0,
		},
		{
			name: "formal review never routes to in_reply_to",
			e:    BrokerEvent{Type: EventPRReviewed, PRReviewID: "PRR_99"},
			want: 0,
		},
		{
			name: "unknown event type routes to top-level",
			e:    BrokerEvent{Type: EventPROpened},
			want: 0,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, replyInReplyToFor(tc.e))
		})
	}
}

// sanity check: running context can be cancelled cleanly.
func TestPRCommentsAgent_CancelCleanly(t *testing.T) {
	fx := setupCommentAgent(t)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- fx.agent.Run(ctx) }()
	cancel()
	select {
	case err := <-done:
		assert.True(t, errors.Is(err, context.Canceled), "unexpected error: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return after cancel")
	}
}

// ensure unknown action surfaces as a dispatch error without firing
// any side-effect handler — guards against silent no-ops if the
// Triager returns a typo.
func TestPRCommentsAgent_UnknownActionNoSideEffects(t *testing.T) {
	fx := setupCommentAgent(t)
	fx.seedRun("run-unk", "hc-unk")
	fx.triager.defaultV = TriageVerdict{Action: TriageAction("BOGUS"), ReplyBody: "x"}

	cancel := runCommentAgent(t, fx.agent)
	defer cancel()

	fx.observer.ch <- cmtEvent("run-unk", "IC_kwDO_1000")
	time.Sleep(150 * time.Millisecond)

	fx.replier.mu.Lock()
	assert.Empty(t, fx.replier.calls)
	fx.replier.mu.Unlock()
	fx.tickets.mu.Lock()
	assert.Empty(t, fx.tickets.calls)
	fx.tickets.mu.Unlock()
	fx.fixer.mu.Lock()
	assert.Empty(t, fx.fixer.calls)
	fx.fixer.mu.Unlock()
}

func TestApplyReplyBody(t *testing.T) {
	cases := []struct {
		name   string
		v      TriageVerdict
		result CodeFixResult
		want   string
	}{
		{
			name:   "fixer override wins",
			v:      TriageVerdict{ReplyBody: "verdict body"},
			result: CodeFixResult{ReplyBody: "fixer says hi"},
			want:   "fixer says hi",
		},
		{
			name:   "verdict body wins over default",
			v:      TriageVerdict{ReplyBody: "verdict body"},
			result: CodeFixResult{CommitSHA: "abcdef0"},
			want:   "verdict body",
		},
		{
			name:   "no-change returns dedicated phrasing",
			v:      TriageVerdict{},
			result: CodeFixResult{NoChange: true},
			want:   "Reviewed; no changes needed — the request is already satisfied on this branch.",
		},
		{
			name:   "commit sha shortened",
			v:      TriageVerdict{},
			result: CodeFixResult{CommitSHA: "abcdef1234567890"},
			want:   fmt.Sprintf("Applied in %s.", "abcdef1"),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, applyReplyBody(tc.v, tc.result))
		})
	}
}

// TestAssembleContext_CommentAuthorBodyReachTriager pins the fix
// for the "LLM triages an empty body" regression the reviewer
// caught: before the fix, BrokerEvent carried IDs and anchors only,
// and commentAuthorFor / commentBodyFor returned "" unconditionally.
// The LLM-backed triager would then classify every live comment
// against an empty Request Context body, which produced unreliable
// verdicts outside the DEFER shape. After the fix, the translator
// populates PRCommentAuthor / PRCommentBody on every
// EventPRCommented and the agent plumbs both fields straight onto
// the TriageRequest. This test drives the full event loop and
// asserts the values reach the triager, so a regression in the
// helpers or the BrokerEvent shape breaks here rather than
// silently degrading triage quality.
func TestAssembleContext_CommentAuthorBodyReachTriager(t *testing.T) {
	fx := setupCommentAgent(t)
	fx.seedRun("run-body", "hc-body")
	fx.triager.defaultV = TriageVerdict{Action: TriageReply, ReplyBody: "noted"}

	cancel := runCommentAgent(t, fx.agent)
	defer cancel()

	fx.observer.ch <- BrokerEvent{
		Type:            EventPRCommented,
		TaskID:          "run-body",
		TicketID:        "hc-body",
		PRNumber:        42,
		PRCommentID:     "IC_kwDO_501",
		PRCommentAuthor: "reviewer-daisy",
		PRCommentBody:   "please rename `Configurtion` to `Configuration` in pkg/foo.go",
		Timestamp:       time.Now(),
	}

	waitFor(t, func() bool {
		fx.triager.mu.Lock()
		defer fx.triager.mu.Unlock()
		return len(fx.triager.requests) == 1
	})

	fx.triager.mu.Lock()
	defer fx.triager.mu.Unlock()
	require.Len(t, fx.triager.requests, 1)
	got := fx.triager.requests[0]
	assert.Equal(t, "reviewer-daisy", got.CommentAuthor,
		"BrokerEvent.PRCommentAuthor must reach TriageRequest.CommentAuthor so the triager can reference the reviewer")
	assert.Equal(t, "please rename `Configurtion` to `Configuration` in pkg/foo.go",
		got.CommentBody,
		"BrokerEvent.PRCommentBody must reach TriageRequest.CommentBody so the triager classifies against the reviewer's actual text")
}

// TestAssembleContext_ReviewAuthorBodyReachTriager is the review-
// event analogue of the comment body test. Review summary bodies
// may legitimately be empty (signal lives in inline comments) but
// when present they must reach the triager via the PRReviewBody /
// PRReviewAuthor fields, NOT via PRCommentAuthor / PRCommentBody —
// those are zero-valued on review events and reading them would
// reproduce the old "empty body" regression for reviews.
func TestAssembleContext_ReviewAuthorBodyReachTriager(t *testing.T) {
	fx := setupCommentAgent(t)
	fx.seedRun("run-rev-body", "hc-rev-body")
	fx.triager.defaultV = TriageVerdict{Action: TriageReply, ReplyBody: "noted"}

	cancel := runCommentAgent(t, fx.agent)
	defer cancel()

	fx.observer.ch <- BrokerEvent{
		Type:           EventPRReviewed,
		TaskID:         "run-rev-body",
		TicketID:       "hc-rev-body",
		PRNumber:       42,
		PRReviewID:     "PRR_kwDO_902",
		PRReviewState:  "CHANGES_REQUESTED",
		PRReviewAuthor: "reviewer-ivy",
		PRReviewBody:   "Several concerns before this can merge.",
		Timestamp:      time.Now(),
	}

	waitFor(t, func() bool {
		fx.triager.mu.Lock()
		defer fx.triager.mu.Unlock()
		return len(fx.triager.requests) == 1
	})

	fx.triager.mu.Lock()
	defer fx.triager.mu.Unlock()
	require.Len(t, fx.triager.requests, 1)
	got := fx.triager.requests[0]
	assert.Equal(t, "reviewer-ivy", got.CommentAuthor,
		"PRReviewAuthor must flow onto TriageRequest.CommentAuthor on review events")
	assert.Equal(t, "Several concerns before this can merge.", got.CommentBody,
		"PRReviewBody must flow onto TriageRequest.CommentBody on review events")
}

// TestAssembleContext_ReviewEventCarriesReviewID pins the Copilot nit
// on TriageRequest.CommentID: before the fix, assembleContext always
// set CommentID from e.PRCommentID, which is zero on EventPRReviewed.
// That stripped the stable GitHub activity ID from every review event
// before it reached the Triager, making per-review diagnostics and
// any future verdict-by-review-ID mapping impossible. Fix reads
// CommentID from eventIDFor(e), which picks PRCommentID on comment
// events and PRReviewID on review events.
func TestAssembleContext_ReviewEventCarriesReviewID(t *testing.T) {
	fx := setupCommentAgent(t)
	fx.seedRun("run-rev", "hc-rev")

	// Capture the TriageRequest the agent assembles by letting the
	// triager record it. REPLY is the simplest verdict to drive —
	// no ticket creation, no code fix, just a reply so the agent
	// reaches the full dispatch without extra fixtures.
	fx.triager.defaultV = TriageVerdict{Action: TriageReply, ReplyBody: "noted"}

	cancel := runCommentAgent(t, fx.agent)
	defer cancel()

	fx.observer.ch <- BrokerEvent{
		Type:          EventPRReviewed,
		TaskID:        "run-rev",
		TicketID:      "hc-rev",
		PRNumber:      42,
		PRReviewID:    "PRR_kwDO_900",
		PRReviewState: "COMMENTED",
		Timestamp:     time.Now(),
	}

	waitFor(t, func() bool {
		fx.triager.mu.Lock()
		defer fx.triager.mu.Unlock()
		return len(fx.triager.requests) == 1
	})

	fx.triager.mu.Lock()
	defer fx.triager.mu.Unlock()
	require.Len(t, fx.triager.requests, 1)
	assert.Equal(t, "PRR_kwDO_900", fx.triager.requests[0].CommentID,
		"EventPRReviewed must carry PRReviewID into TriageRequest.CommentID — the pre-fix code used e.PRCommentID which is empty on review events")
}

// TestDeferBodyFromVerdict_PathWithoutLine pins the Copilot nit on
// the anchor format in the follow-up ticket body: a file-level review
// comment carries CommentPath but not a line number, and rendering
// "Anchor: `pkg/foo.go:0`" reads as a bug rather than a line-less
// anchor. The fix drops the `:%d` suffix when the line is zero.
func TestDeferBodyFromVerdict_PathWithoutLine(t *testing.T) {
	body := deferBodyFromVerdict(
		TriageRequest{
			PRNumber:    42,
			TicketID:    "hc-x",
			CommentPath: "pkg/foo.go",
			// CommentLine intentionally zero — file-level review.
		},
		TriageVerdict{Action: TriageDefer, Reason: "out of scope"},
	)
	assert.Contains(t, body, "Anchor: `pkg/foo.go`",
		"file-level comments must still carry the path anchor in the body")
	assert.NotContains(t, body, ":0`",
		"zero line number must not leak into the body as `path:0`")
}

// TestDeferBodyFromVerdict_WhitespaceCommentPath pins the Copilot nit
// on whitespace normalisation: a CommentPath that's just spaces or
// tabs must be treated as no anchor at all. Pre-fix the guard was
// a bare non-empty check, so a whitespace-only path produced a
// dangling Anchor line wrapping invisible whitespace in the
// follow-up ticket body.
func TestDeferBodyFromVerdict_WhitespaceCommentPath(t *testing.T) {
	body := deferBodyFromVerdict(
		TriageRequest{
			PRNumber:    42,
			TicketID:    "hc-x",
			CommentPath: "   ",
			CommentLine: 0,
		},
		TriageVerdict{Action: TriageDefer, Reason: "out of scope"},
	)
	assert.NotContains(t, body, "Anchor:",
		"whitespace-only CommentPath must suppress the Anchor line entirely")
}

func TestPRCommentsAgent_Instrumentation(t *testing.T) {
	t.Run("apply success", func(t *testing.T) {
		fx := setupCommentAgent(t)
		fx.seedRun("run-instrument", "hc-1")
		fx.triager.defaultV = TriageVerdict{
			Action:    TriageApply,
			Reason:    "fix bug",
			FixPrompt: "apply fix",
		}
		fx.fixer.result = CodeFixResult{CommitSHA: "abc123456789"}

		cancel := runCommentAgent(t, fx.agent)
		defer cancel()

		fx.observer.ch <- cmtEvent("run-instrument", "IC_1")

		waitFor(t, func() bool {
			fx.mu.Lock()
			defer fx.mu.Unlock()
			return len(fx.events) >= 2
		})

		fx.mu.Lock()
		defer fx.mu.Unlock()
		require.Len(t, fx.events, 2)
		assert.Equal(t, EventTriageVerdict, fx.events[0].Type)
		assert.Equal(t, "APPLY", fx.events[0].TriageAction)
		assert.Equal(t, "IC_1", fx.events[0].ThreadRoot)
		assert.Equal(t, "fix bug", fx.events[0].Reason)
		assert.Equal(t, "run-instrument", fx.events[0].RunID,
			"RunID must be propagated from the source event so observers can correlate with the run")
		assert.Equal(t, "run-instrument", fx.events[0].TaskID)

		assert.Equal(t, EventDispatchSucceeded, fx.events[1].Type)
		assert.Equal(t, "apply", fx.events[1].Action)
		assert.Equal(t, "abc123456789", fx.events[1].ArtifactRef)
		assert.Equal(t, "run-instrument", fx.events[1].RunID)
	})

	t.Run("defer failure", func(t *testing.T) {
		// Long triage timeout pins the test to a single safety-net
		// flush — without this, the dispatch-failure re-queue (the
		// at-least-once retry contract that prevents stranded
		// reviewer feedback) would re-trigger the triage flush
		// every 50 ms and inflate the event slice past the
		// expected length-2 assertion. The instrumentation
		// contract under test is "one triage verdict + one
		// dispatch-failed event per dispatch attempt", and a
		// single attempt is enough to verify it.
		fx := setupCommentAgent(t,
			WithPRCommentsTriageBatchTimeout(10*time.Second),
		)
		fx.seedRun("run-fail", "hc-2")
		fx.triager.defaultV = TriageVerdict{
			Action:     TriageDefer,
			Reason:     "out of scope",
			DeferTitle: "Follow up",
			ReplyBody:  "Deferred",
		}
		fx.tickets.err = errors.New("beads down")

		cancel := runCommentAgent(t, fx.agent)
		defer cancel()

		fx.observer.ch <- cmtEvent("run-fail", "IC_2")
		// Drive the single triage flush via an explicit tick so the
		// long-timeout safety-net never fires during the assertion
		// window.
		fx.observer.ch <- BrokerEvent{Type: EventPRPollerTick, Timestamp: time.Now()}

		waitFor(t, func() bool {
			fx.mu.Lock()
			defer fx.mu.Unlock()
			return len(fx.events) >= 2
		})

		fx.mu.Lock()
		defer fx.mu.Unlock()
		require.Len(t, fx.events, 2)
		assert.Equal(t, EventTriageVerdict, fx.events[0].Type)
		assert.Equal(t, EventDispatchFailed, fx.events[1].Type)
		assert.Equal(t, "defer", fx.events[1].Action)
		assert.Contains(t, fx.events[1].Error, "beads down")
	})
}

// TestBaselineCutoffGate_TableDriven exercises the gate as a pure
// function. The four cases the spec (hc-4ni.20) lists are:
//
//   - cohort + old:     dropped
//   - cohort + new:     kept
//   - non-cohort + old: kept
//   - non-cohort + new: kept
//
// Plus the window-disabled escape hatch: window=0 returns "kept"
// regardless of cohort/age. The gate is pure (no agent state, no
// I/O), so a table test is the right shape — the agent-level
// integration test below pins the wiring.
func TestBaselineCutoffGate_TableDriven(t *testing.T) {
	processStart := time.Date(2026, 4, 25, 12, 0, 0, 0, time.UTC)
	window := time.Hour

	cases := []struct {
		name      string
		event     BrokerEvent
		window    time.Duration
		wantDrop  bool
		reasonHas string
	}{
		{
			name: "cohort + old (predates start by > window) → drop",
			event: BrokerEvent{
				Type:                EventPRCommented,
				PRCommentID:         "IC_old",
				BaselineResetCohort: true,
				Timestamp:           processStart.Add(-2 * time.Hour),
			},
			window:    window,
			wantDrop:  true,
			reasonHas: "baseline-reset cohort event older than cutoff",
		},
		{
			name: "cohort + new (within window) → keep",
			event: BrokerEvent{
				Type:                EventPRCommented,
				PRCommentID:         "IC_new",
				BaselineResetCohort: true,
				Timestamp:           processStart.Add(-30 * time.Minute),
			},
			window:   window,
			wantDrop: false,
		},
		{
			name: "cohort event after process start → keep (long-offline catch-up)",
			event: BrokerEvent{
				Type:                EventPRCommented,
				PRCommentID:         "IC_future",
				BaselineResetCohort: true,
				Timestamp:           processStart.Add(5 * time.Minute),
			},
			window:   window,
			wantDrop: false,
		},
		{
			name: "non-cohort + old → keep (genuinely-new activity must not be filtered)",
			event: BrokerEvent{
				Type:                EventPRCommented,
				PRCommentID:         "IC_genuine",
				BaselineResetCohort: false,
				Timestamp:           processStart.Add(-2 * time.Hour),
			},
			window:   window,
			wantDrop: false,
		},
		{
			name: "non-cohort + new → keep",
			event: BrokerEvent{
				Type:                EventPRCommented,
				PRCommentID:         "IC_new_genuine",
				BaselineResetCohort: false,
				Timestamp:           processStart.Add(-1 * time.Minute),
			},
			window:   window,
			wantDrop: false,
		},
		{
			name: "window=0 disables the gate (cohort + old still kept)",
			event: BrokerEvent{
				Type:                EventPRCommented,
				PRCommentID:         "IC_disabled",
				BaselineResetCohort: true,
				Timestamp:           processStart.Add(-24 * time.Hour),
			},
			window:   0,
			wantDrop: false,
		},
		{
			name: "window<0 disables the gate (defensive against bad config)",
			event: BrokerEvent{
				Type:                EventPRCommented,
				PRCommentID:         "IC_negative",
				BaselineResetCohort: true,
				Timestamp:           processStart.Add(-24 * time.Hour),
			},
			window:   -time.Hour,
			wantDrop: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gate := baselineCutoffGate(processStart, tc.window)
			dropped, reason := gate(tc.event)
			assert.Equal(t, tc.wantDrop, dropped, "drop result mismatch (reason=%q)", reason)
			if tc.reasonHas != "" {
				assert.Contains(t, reason, tc.reasonHas)
			}
		})
	}
}

// TestPRCommentsAgent_BaselineCutoffGate_DropsOldCohort drives the
// gate through the full agent path: an event flagged
// BaselineResetCohort with a timestamp older than the configured
// window must be dropped before the triager runs and the event ID
// must be persisted into the per-PR seen-id slice so a subsequent
// poll doesn't re-emit it. Mirrors the self-author gate's
// integration test posture so the assertions stay symmetrical.
func TestPRCommentsAgent_BaselineCutoffGate_DropsOldCohort(t *testing.T) {
	// Pin "now" so the gate's processStartTime is deterministic.
	frozen := time.Date(2026, 4, 25, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return frozen }

	fx := setupCommentAgent(t,
		WithPRCommentsClock(clock),
		WithPRCommentsBaselineCutoffWindow(time.Hour),
	)
	fx.seedRun("run-cohort-old", "hc-cohort")
	fx.triager.defaultV = TriageVerdict{Action: TriageReply, ReplyBody: "should never run"}

	cancel := runCommentAgent(t, fx.agent)
	defer cancel()

	old := cmtEvent("run-cohort-old", "IC_kwDO_cohort_old")
	old.BaselineResetCohort = true
	old.Timestamp = frozen.Add(-2 * time.Hour) // outside the 1h window
	fx.observer.ch <- old

	waitFor(t, func() bool {
		fx.store.mu.Lock()
		defer fx.store.mu.Unlock()
		rec := fx.store.records["run-cohort-old"]
		return len(rec.PRState.SeenCommentIDs) == 1
	})

	fx.triager.mu.Lock()
	assert.Empty(t, fx.triager.requests,
		"old cohort event must not invoke the triager")
	fx.triager.mu.Unlock()
	fx.replier.mu.Lock()
	assert.Empty(t, fx.replier.calls, "old cohort event must not post a reply")
	fx.replier.mu.Unlock()

	fx.store.mu.Lock()
	rec := fx.store.records["run-cohort-old"]
	fx.store.mu.Unlock()
	assert.Equal(t, []string{"IC_kwDO_cohort_old"}, rec.PRState.SeenCommentIDs,
		"dropped cohort event must be persisted into the per-PR seen-id slice so the next poll doesn't re-emit it")

	fx.agent.mu.Lock()
	assert.True(t, fx.agent.processed[dedupKey("run-cohort-old", "IC_kwDO_cohort_old")],
		"in-memory dedup must record the dropped cohort event")
	fx.agent.mu.Unlock()
}

// TestPRCommentsAgent_BaselineCutoffGate_PassesNewCohort: a cohort
// event that is younger than the window — i.e. genuine activity
// landed during a baseline-reset poll — flows through the gate and
// reaches the triager. This is the case the spec (hc-4ni.20) calls
// out as "the timestamp gate keeps long-offline restart catch-up
// working" and pins the inverse of the drop case above.
func TestPRCommentsAgent_BaselineCutoffGate_PassesNewCohort(t *testing.T) {
	frozen := time.Date(2026, 4, 25, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return frozen }

	fx := setupCommentAgent(t,
		WithPRCommentsClock(clock),
		WithPRCommentsBaselineCutoffWindow(time.Hour),
	)
	fx.seedRun("run-cohort-new", "hc-cohort")
	fx.triager.defaultV = TriageVerdict{Action: TriageReply, ReplyBody: "ack"}

	cancel := runCommentAgent(t, fx.agent)
	defer cancel()

	fresh := cmtEvent("run-cohort-new", "IC_kwDO_cohort_fresh")
	fresh.BaselineResetCohort = true
	fresh.Timestamp = frozen.Add(-30 * time.Minute) // inside the 1h window
	fx.observer.ch <- fresh

	waitFor(t, func() bool {
		fx.replier.mu.Lock()
		defer fx.replier.mu.Unlock()
		return len(fx.replier.calls) == 1
	})

	fx.triager.mu.Lock()
	assert.Len(t, fx.triager.requests, 1,
		"recent cohort event (within window) must reach the triager")
	fx.triager.mu.Unlock()
}

// TestPRCommentsAgent_BaselineCutoffGate_NonCohortAlwaysPasses
// confirms the gate never drops genuine non-cohort events even when
// the timestamp predates process start by more than the window —
// without this, the gate would silently swallow legitimate reviewer
// activity on long-running daemons whose clock drifted or whose
// poller delivered an out-of-order timestamp.
func TestPRCommentsAgent_BaselineCutoffGate_NonCohortAlwaysPasses(t *testing.T) {
	frozen := time.Date(2026, 4, 25, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return frozen }

	fx := setupCommentAgent(t,
		WithPRCommentsClock(clock),
		WithPRCommentsBaselineCutoffWindow(time.Hour),
	)
	fx.seedRun("run-noncohort", "hc-noncohort")
	fx.triager.defaultV = TriageVerdict{Action: TriageReply, ReplyBody: "ack"}

	cancel := runCommentAgent(t, fx.agent)
	defer cancel()

	old := cmtEvent("run-noncohort", "IC_kwDO_real")
	old.BaselineResetCohort = false // explicit for clarity
	old.Timestamp = frozen.Add(-2 * time.Hour)
	fx.observer.ch <- old

	waitFor(t, func() bool {
		fx.replier.mu.Lock()
		defer fx.replier.mu.Unlock()
		return len(fx.replier.calls) == 1
	})

	fx.triager.mu.Lock()
	assert.Len(t, fx.triager.requests, 1,
		"non-cohort event must reach the triager regardless of age — only cohort events are filtered by the cutoff gate")
	fx.triager.mu.Unlock()
}

// TestPRCommentsAgent_BaselineCutoffGate_ZeroWindowDisablesGate
// pins the operator escape hatch: setting window=0 must let every
// cohort event through, even very old ones, so a long-offline
// daemon can fully catch up after the operator opts in. This is
// the spec's "set BaselineCutoffWindow=0 to fully disable" path.
func TestPRCommentsAgent_BaselineCutoffGate_ZeroWindowDisablesGate(t *testing.T) {
	frozen := time.Date(2026, 4, 25, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return frozen }

	fx := setupCommentAgent(t,
		WithPRCommentsClock(clock),
		WithPRCommentsBaselineCutoffWindow(0),
	)
	fx.seedRun("run-zero", "hc-zero")
	fx.triager.defaultV = TriageVerdict{Action: TriageReply, ReplyBody: "ack"}

	cancel := runCommentAgent(t, fx.agent)
	defer cancel()

	old := cmtEvent("run-zero", "IC_kwDO_zero")
	old.BaselineResetCohort = true
	old.Timestamp = frozen.Add(-72 * time.Hour) // far older than any sensible window
	fx.observer.ch <- old

	waitFor(t, func() bool {
		fx.replier.mu.Lock()
		defer fx.replier.mu.Unlock()
		return len(fx.replier.calls) == 1
	})

	fx.triager.mu.Lock()
	assert.Len(t, fx.triager.requests, 1,
		"window=0 must disable the cutoff gate so a long-offline catch-up can re-process cohort events")
	fx.triager.mu.Unlock()
}

// TestPRCommentsAgent_BaselineCutoffGate_LogAgeMatchesGateDecision
// pins the audit-log invariant the previous review caught: the
// `event_age_seconds` field on the gate-drop log line MUST report the
// same age the gate used to decide the drop. The bug was that the log
// recomputed age from a fresh nowFunc() reading while the gate
// computed it from processStartTime — after the agent had been up for
// any non-zero time, the two values disagreed and the audit signal
// became wrong.
//
// The test advances the clock by 30 minutes BETWEEN agent
// construction (which captures processStartTime) and event handling.
// A cohort event with Timestamp = processStart - 90m must yield
// `event_age_seconds=5400` (90 * 60), NOT `event_age_seconds=7200`
// (which is what nowFunc().Sub would have produced once the clock
// advanced). Asserting the exact value catches the regression
// directly: the previous test pass missed this because every other
// agent-level cohort test pinned the clock to a single frozen instant
// so processStart and "now" were identical.
func TestPRCommentsAgent_BaselineCutoffGate_LogAgeMatchesGateDecision(t *testing.T) {
	// A mutable clock: the underlying int64 is swapped between
	// construction and event delivery so the gate sees one "now" at
	// build time and a later "now" when handleEvent runs. Both
	// values are still bounded — the test never sleeps.
	processStart := time.Date(2026, 4, 25, 12, 0, 0, 0, time.UTC)
	var nowNanos atomic.Int64
	nowNanos.Store(processStart.UnixNano())
	clock := func() time.Time { return time.Unix(0, nowNanos.Load()).UTC() }

	fx := setupCommentAgent(t,
		WithPRCommentsClock(clock),
		WithPRCommentsBaselineCutoffWindow(time.Hour),
	)
	fx.seedRun("run-cohort-aged", "hc-cohort-aged")
	fx.triager.defaultV = TriageVerdict{Action: TriageReply, ReplyBody: "should never run"}

	// Simulate 30 minutes of agent uptime BEFORE the event arrives.
	// processStartTime is already captured (it was set in
	// NewPRCommentsAgent at the original nowNanos), so this swap
	// only changes what nowFunc() would now return.
	advanced := processStart.Add(30 * time.Minute)
	nowNanos.Store(advanced.UnixNano())

	// Capture INFO logs by routing the agent's context through a
	// buffer-backed logger. The Run helper used elsewhere in this
	// file reads from t.Context() and so misses the logger; this
	// test inlines an equivalent goroutine that uses our captured
	// context.
	var buf bytes.Buffer
	logger := hclog.New(&buf, hclog.Options{Level: slog.LevelDebug})
	ctx, cancel := context.WithTimeout(hclog.NewContext(t.Context(), logger), 5*time.Second)
	defer cancel()
	done := make(chan struct{})
	go func() {
		_ = fx.agent.Run(ctx)
		close(done)
	}()
	t.Cleanup(func() { cancel(); <-done })

	// Event timestamp is 90 minutes BEFORE processStartTime.
	// Gate age = processStart - (processStart - 90m) = 90m = 5400s.
	// Buggy "now" age would have been (processStart + 30m) -
	// (processStart - 90m) = 120m = 7200s. The assertion below
	// MUST pin the 5400 value to detect a regression.
	old := cmtEvent("run-cohort-aged", "IC_kwDO_aged")
	old.BaselineResetCohort = true
	old.Timestamp = processStart.Add(-90 * time.Minute)
	fx.observer.ch <- old

	// The drop-then-persist path writes the event ID into the
	// SeenCommentIDs slice; waiting on that is the same signal
	// other cohort tests use to confirm the gate fired.
	waitFor(t, func() bool {
		fx.store.mu.Lock()
		defer fx.store.mu.Unlock()
		rec := fx.store.records["run-cohort-aged"]
		return len(rec.PRState.SeenCommentIDs) == 1
	})

	// The triager must NOT have run — otherwise the gate didn't
	// drop and the test premise (audit log on drop) is invalid.
	fx.triager.mu.Lock()
	assert.Empty(t, fx.triager.requests,
		"old cohort event must be gate-dropped before the triager runs")
	fx.triager.mu.Unlock()

	// Pin the exact emitted age. slog text format renders integer
	// fields as `key=N`; substring-match anchored on whitespace /
	// EOL via strings.Contains is sufficient because the field
	// appears at most once per drop log line and the value is a
	// fixed integer.
	logText := buf.String()
	require.Contains(t, logText, "pr comments: gate dropped event",
		"gate-drop INFO line must be present in captured logs")
	assert.Contains(t, logText, "event_age_seconds=5400",
		"event_age_seconds MUST be computed against processStartTime so it matches the gate's drop decision; got log: %s", logText)
	assert.NotContains(t, logText, "event_age_seconds=7200",
		"event_age_seconds must NOT be computed from a fresh nowFunc() reading — that would reintroduce the bug where the audit field disagrees with the gate's age=... reason after agent uptime; got log: %s", logText)

	// Belt-and-braces: the gate's reason string carries `age=5400s`
	// (see baselineCutoffGate). The audit log MUST agree with that
	// string — if the field and the reason disagree, an operator
	// scanning the logs gets two different ages for the same drop.
	assert.Contains(t, logText, "age=5400s",
		"gate reason string must report the same age as event_age_seconds; got log: %s", logText)
}

// TestPRCommentsAgent_TriageBatching_PollerTickFlushesAsOneCall pins
// the load-bearing contract for triage coalescing: when N comments
// arrive on the same PR before a poller tick fires, the agent must
// invoke triager.TriageBatch ONCE with all N requests rather than
// calling Triage / TriageBatch N separate times.
//
// The test seeds three inline review comments on PR #42 with a long
// triage batch timeout so the safety-net timer doesn't race the
// tick, waits for all three to settle in the buffer, then sends a
// poller tick. After the flush the assertion is:
//
//   - Exactly ONE call landed at fakeTriager.TriageBatch (count
//     captured via a wrapping recorder so the count distinguishes
//     "1 batch of 3" from "3 batches of 1").
//   - Every comment received its own dispatch (REPLY here, so the
//     replier sees three calls).
//   - Insertion order is preserved across the batch.
func TestPRCommentsAgent_TriageBatching_PollerTickFlushesAsOneCall(t *testing.T) {
	fx := setupCommentAgent(t,
		// Long timeout so the safety-net timer never fires during
		// the test — the assertion is "tick triggers the flush",
		// not "timer triggers the flush".
		WithPRCommentsTriageBatchTimeout(10*time.Second),
	)
	fx.seedRun("run-triage-batch", "hc-triage-batch")

	// Wrap the fake triager with a recorder so the test can count
	// the number of TriageBatch INVOCATIONS (not requests). A pure
	// `len(requests)` check would not distinguish 1×3 from 3×1.
	recorder := &triageBatchRecorder{inner: fx.triager}
	fx.agent.triager = recorder

	fx.triager.defaultV = TriageVerdict{
		Action:    TriageReply,
		ReplyBody: "ack",
	}

	cancel := runCommentAgent(t, fx.agent)
	defer cancel()

	fx.observer.ch <- newInlineCmtEvent("run-triage-batch", "PRRC_a", "", 1, 0, "a.go", 10)
	fx.observer.ch <- newInlineCmtEvent("run-triage-batch", "PRRC_b", "", 2, 0, "b.go", 20)
	fx.observer.ch <- newInlineCmtEvent("run-triage-batch", "PRRC_c", "", 3, 0, "c.go", 30)

	// Wait for the buffer to hold all three before sending the tick
	// — without this, a fast tick could race a still-arriving
	// comment and split the batch.
	waitFor(t, func() bool {
		fx.agent.triageMu.Lock()
		defer fx.agent.triageMu.Unlock()
		b, ok := fx.agent.triageBatches[triageBatchKey("run-triage-batch", 42)]
		return ok && len(b.entries) == 3
	})

	// Pre-tick: triager must not have been called yet — buffer is
	// holding all three.
	assert.Equal(t, 0, recorder.calls(),
		"triager.TriageBatch must not run before the flush boundary fires")

	// Inject the tick. EventPRPollerTick has no TaskID — that's
	// the production shape, since the broker emits it as a global
	// signal once per poll cycle.
	fx.observer.ch <- BrokerEvent{Type: EventPRPollerTick, Timestamp: time.Now()}

	// Post-tick: exactly one TriageBatch call carrying all three
	// requests. This is the key assertion the plan describes —
	// O(N) → O(1) LLM calls for N comments on one PR.
	waitFor(t, func() bool {
		return recorder.calls() == 1
	})
	require.Equal(t, 1, recorder.calls(),
		"one tick + N buffered comments → exactly one TriageBatch call")

	gotReqs := recorder.lastRequests()
	require.Len(t, gotReqs, 3, "the single batch must carry all N requests")
	assert.Equal(t, "PRRC_a", gotReqs[0].CommentID)
	assert.Equal(t, "PRRC_b", gotReqs[1].CommentID)
	assert.Equal(t, "PRRC_c", gotReqs[2].CommentID)

	// Per-comment dispatch: every verdict produces its own reply.
	waitFor(t, func() bool {
		fx.replier.mu.Lock()
		defer fx.replier.mu.Unlock()
		return len(fx.replier.calls) == 3
	})
}

// TestPRCommentsAgent_TriageBatching_DegenerateSingleComment pins
// the contract that one comment in flight does NOT regress to a
// per-comment Triage call — the same TriageBatch path runs with a
// one-element slice. The plan calls this the "degenerate path" and
// lists it as an explicit verification step.
func TestPRCommentsAgent_TriageBatching_DegenerateSingleComment(t *testing.T) {
	fx := setupCommentAgent(t,
		WithPRCommentsTriageBatchTimeout(10*time.Second),
	)
	fx.seedRun("run-single", "hc-single")

	recorder := &triageBatchRecorder{inner: fx.triager}
	fx.agent.triager = recorder

	fx.triager.defaultV = TriageVerdict{
		Action:    TriageReply,
		ReplyBody: "ack",
	}

	cancel := runCommentAgent(t, fx.agent)
	defer cancel()

	fx.observer.ch <- newInlineCmtEvent("run-single", "PRRC_solo", "", 1, 0, "a.go", 10)

	// Wait for the comment to land in the buffer before ticking.
	waitFor(t, func() bool {
		fx.agent.triageMu.Lock()
		defer fx.agent.triageMu.Unlock()
		b, ok := fx.agent.triageBatches[triageBatchKey("run-single", 42)]
		return ok && len(b.entries) == 1
	})

	fx.observer.ch <- BrokerEvent{Type: EventPRPollerTick, Timestamp: time.Now()}

	waitFor(t, func() bool {
		return recorder.calls() == 1
	})
	require.Equal(t, 1, recorder.calls(),
		"single buffered comment must still flush via TriageBatch (one-element slice)")
	assert.Len(t, recorder.lastRequests(), 1,
		"the single TriageBatch call must carry exactly one request")
}

// TestPRCommentsAgent_TriageBatching_TimeoutFlushesWithoutTick pins
// the safety-net contract: when no EventPRPollerTick fires within
// triageBatchTimeout, the agent must still flush the buffer so a
// reviewer doesn't wait the full poll cadence (or, in a stalled-
// poller scenario, indefinitely) for a triage decision.
func TestPRCommentsAgent_TriageBatching_TimeoutFlushesWithoutTick(t *testing.T) {
	// Short timeout so the timer fires inside waitFor's deadline.
	// Production wires 5 s; this test pins the timer-fires path.
	fx := setupCommentAgent(t,
		WithPRCommentsTriageBatchTimeout(75*time.Millisecond),
	)
	fx.seedRun("run-timeout", "hc-timeout")

	recorder := &triageBatchRecorder{inner: fx.triager}
	fx.agent.triager = recorder

	fx.triager.defaultV = TriageVerdict{
		Action:    TriageReply,
		ReplyBody: "ack",
	}

	cancel := runCommentAgent(t, fx.agent)
	defer cancel()

	fx.observer.ch <- newInlineCmtEvent("run-timeout", "PRRC_t", "", 1, 0, "a.go", 10)

	// No EventPRPollerTick is sent. The flush must come from the
	// safety-net timer; without it, the buffer would sit forever.
	waitFor(t, func() bool {
		return recorder.calls() == 1
	})
	require.Equal(t, 1, recorder.calls(),
		"timer must flush the buffer when no poller tick arrives")

	waitFor(t, func() bool {
		fx.replier.mu.Lock()
		defer fx.replier.mu.Unlock()
		return len(fx.replier.calls) == 1
	})
}

// TestPRCommentsAgent_TriageBatching_TwoPRsBatchSeparately pins the
// (run, PR) coalescing key: comments on different PRs of the same
// run must NOT be merged into one TriageBatch call — that would
// give the LLM cross-PR context that doesn't apply.
func TestPRCommentsAgent_TriageBatching_TwoPRsBatchSeparately(t *testing.T) {
	fx := setupCommentAgent(t,
		WithPRCommentsTriageBatchTimeout(10*time.Second),
	)
	fx.seedRun("run-two-prs", "hc-two-prs")

	recorder := &triageBatchRecorder{inner: fx.triager}
	fx.agent.triager = recorder

	fx.triager.defaultV = TriageVerdict{
		Action:    TriageReply,
		ReplyBody: "ack",
	}

	cancel := runCommentAgent(t, fx.agent)
	defer cancel()

	// Two comments on PR #42 …
	fx.observer.ch <- newInlineCmtEvent("run-two-prs", "PRRC_42a", "", 1, 0, "a.go", 10)
	fx.observer.ch <- newInlineCmtEvent("run-two-prs", "PRRC_42b", "", 2, 0, "b.go", 20)
	// … and one on PR #99 (mutate cmtEvent's PR number).
	pr99 := newInlineCmtEvent("run-two-prs", "PRRC_99a", "", 3, 0, "c.go", 30)
	pr99.PRNumber = 99
	fx.observer.ch <- pr99

	waitFor(t, func() bool {
		fx.agent.triageMu.Lock()
		defer fx.agent.triageMu.Unlock()
		b42, ok42 := fx.agent.triageBatches[triageBatchKey("run-two-prs", 42)]
		b99, ok99 := fx.agent.triageBatches[triageBatchKey("run-two-prs", 99)]
		return ok42 && ok99 && len(b42.entries) == 2 && len(b99.entries) == 1
	})

	fx.observer.ch <- BrokerEvent{Type: EventPRPollerTick, Timestamp: time.Now()}

	// Two TriageBatch calls — one per (run, PR) pair — not one big
	// merged call.
	waitFor(t, func() bool {
		return recorder.calls() == 2
	})
	require.Equal(t, 2, recorder.calls(),
		"per-(run, PR) coalescing key must keep two PRs in separate batches")

	allBatches := recorder.batchSizes()
	slices.Sort(allBatches)
	assert.Equal(t, []int{1, 2}, allBatches,
		"batch sizes must reflect the per-PR comment counts: PR #99 has 1, PR #42 has 2")
}

// TestPRCommentsAgent_TriageBatching_OverflowRollsOver pins the
// per-flush ceiling on batch size: when more comments queue than
// triageMaxBatch allows, the first batch carries the cap and the
// rest roll over to the next flush. Without rollover an over-large
// burst would either drop comments (if we capped silently) or
// exceed the LLM's context window (if we flushed everything).
func TestPRCommentsAgent_TriageBatching_OverflowRollsOver(t *testing.T) {
	fx := setupCommentAgent(t,
		WithPRCommentsTriageBatchTimeout(10*time.Second),
		WithPRCommentsTriageBatchSize(2),
	)
	fx.seedRun("run-overflow", "hc-overflow")

	recorder := &triageBatchRecorder{inner: fx.triager}
	fx.agent.triager = recorder

	fx.triager.defaultV = TriageVerdict{
		Action:    TriageReply,
		ReplyBody: "ack",
	}

	cancel := runCommentAgent(t, fx.agent)
	defer cancel()

	// Three comments + cap of 2 → first flush has 2, leftover 1
	// carries to the next tick.
	fx.observer.ch <- newInlineCmtEvent("run-overflow", "PRRC_1", "", 1, 0, "a.go", 10)
	fx.observer.ch <- newInlineCmtEvent("run-overflow", "PRRC_2", "", 2, 0, "b.go", 20)
	fx.observer.ch <- newInlineCmtEvent("run-overflow", "PRRC_3", "", 3, 0, "c.go", 30)

	waitFor(t, func() bool {
		fx.agent.triageMu.Lock()
		defer fx.agent.triageMu.Unlock()
		b, ok := fx.agent.triageBatches[triageBatchKey("run-overflow", 42)]
		return ok && len(b.entries) == 3
	})

	fx.observer.ch <- BrokerEvent{Type: EventPRPollerTick, Timestamp: time.Now()}

	// First flush: 2 entries triaged. Leftover (1) waits.
	waitFor(t, func() bool {
		return recorder.calls() == 1
	})
	require.Equal(t, []int{2}, recorder.batchSizes(),
		"first flush carries the cap; the third entry rolls over")

	// Verify the leftover stayed buffered with the rolled-over entry.
	fx.agent.triageMu.Lock()
	leftover, ok := fx.agent.triageBatches[triageBatchKey("run-overflow", 42)]
	require.True(t, ok, "leftover entry must remain buffered for the next tick")
	require.Len(t, leftover.entries, 1)
	assert.Equal(t, "PRRC_3", leftover.entries[0].eventID)
	fx.agent.triageMu.Unlock()

	// Second tick flushes the leftover.
	fx.observer.ch <- BrokerEvent{Type: EventPRPollerTick, Timestamp: time.Now()}
	waitFor(t, func() bool {
		return recorder.calls() == 2
	})
	require.Equal(t, []int{2, 1}, recorder.batchSizes(),
		"second flush carries the leftover entry")
}

// TestPRCommentsAgent_TriageBatching_TriageErrorRetriesOnNextTick
// pins the at-least-once failure contract: when triager.TriageBatch
// returns a non-nil error, the agent must (a) NOT mark any entry
// processed, (b) re-buffer the failed entries so the next poller
// tick retries them, and (c) succeed on the retry once the upstream
// recovers, dispatching the originally-buffered comment exactly
// once. The translator dedups comments by snapshot ID and the
// poller short-circuits unchanged PR snapshots, so we cannot rely
// on handleEvent re-emitting the same comment naturally — the
// in-agent re-queue is the only thing that prevents review
// feedback from being silently dropped on a transient LLM error.
func TestPRCommentsAgent_TriageBatching_TriageErrorRetriesOnNextTick(t *testing.T) {
	fx := setupCommentAgent(t,
		WithPRCommentsTriageBatchTimeout(10*time.Second),
	)
	fx.seedRun("run-retry", "hc-retry")

	// First batched call errors; subsequent calls succeed. The
	// hook fires once per request inside TriageBatch, so a single
	// pre-buffered comment produces one hook invocation per flush.
	var callCount atomic.Int32
	fx.triager.triageHook = func(_ TriageRequest) (TriageVerdict, error) {
		if callCount.Add(1) <= 1 {
			return TriageVerdict{}, errors.New("upstream 503")
		}
		return TriageVerdict{
			Action:    TriageReply,
			ReplyBody: "ack",
		}, nil
	}

	cancel := runCommentAgent(t, fx.agent)
	defer cancel()

	fx.observer.ch <- newInlineCmtEvent("run-retry", "PRRC_retry", "", 1, 0, "a.go", 10)

	waitFor(t, func() bool {
		fx.agent.triageMu.Lock()
		defer fx.agent.triageMu.Unlock()
		b, ok := fx.agent.triageBatches[triageBatchKey("run-retry", 42)]
		return ok && len(b.entries) == 1
	})

	// First tick: TriageBatch errors. No reply must post (the
	// dispatch never ran), and the entry MUST remain buffered for
	// retry. Asserting on buffer presence after the failed flush
	// is the load-bearing check — without the in-agent re-queue
	// the upstream dedup chain would strand this comment.
	fx.observer.ch <- BrokerEvent{Type: EventPRPollerTick, Timestamp: time.Now()}

	waitFor(t, func() bool {
		return callCount.Load() >= 1
	})

	waitFor(t, func() bool {
		fx.agent.triageMu.Lock()
		defer fx.agent.triageMu.Unlock()
		b, ok := fx.agent.triageBatches[triageBatchKey("run-retry", 42)]
		return ok && len(b.entries) == 1 && b.entries[0].eventID == "PRRC_retry"
	})

	fx.replier.mu.Lock()
	assert.Empty(t, fx.replier.calls,
		"triage failure must NOT post any reply — the dispatch never ran")
	fx.replier.mu.Unlock()

	// Second tick: the upstream has recovered. The re-buffered
	// entry triages successfully, dispatch posts the reply, and
	// the buffer drains. This is the at-least-once guarantee:
	// transient LLM errors do not cost reviewer feedback.
	fx.observer.ch <- BrokerEvent{Type: EventPRPollerTick, Timestamp: time.Now()}

	waitFor(t, func() bool {
		fx.replier.mu.Lock()
		defer fx.replier.mu.Unlock()
		return len(fx.replier.calls) == 1
	})

	fx.replier.mu.Lock()
	require.Len(t, fx.replier.calls, 1,
		"successful retry must post exactly one reply — no double-fire on the recovered tick")
	assert.Contains(t, fx.replier.calls[0].Body, "ack")
	fx.replier.mu.Unlock()

	fx.agent.triageMu.Lock()
	_, stillBuffered := fx.agent.triageBatches[triageBatchKey("run-retry", 42)]
	fx.agent.triageMu.Unlock()
	assert.False(t, stillBuffered,
		"buffer must drain after the successful retry so subsequent ticks are no-ops")
}

// TestPRCommentsAgent_TriageBatching_CountMismatchRequeuesEntries
// pins the same re-queue contract for the count-mismatch failure
// mode. A custom Triager that returns the wrong number of verdicts
// (e.g. an LLM produced N-1 entries because it fenced the last
// verdict inside a thinking block) is treated identically to a
// non-nil error: the entries stay buffered for the next tick.
func TestPRCommentsAgent_TriageBatching_CountMismatchRequeuesEntries(t *testing.T) {
	fx := setupCommentAgent(t,
		WithPRCommentsTriageBatchTimeout(10*time.Second),
	)
	fx.seedRun("run-mismatch", "hc-mismatch")

	// Wrap the triager so we can return a deliberately short
	// verdict slice without modifying fakeTriager. The wrapper
	// is swapped out after the first call so the retry sees a
	// well-formed response.
	var callCount atomic.Int32
	mismatch := &mismatchTriager{
		inner: fx.triager,
		hook: func(reqs []TriageRequest) ([]TriageVerdict, error, bool) {
			n := callCount.Add(1)
			if n == 1 {
				// Return one fewer verdict than requested.
				return []TriageVerdict{}, nil, true
			}
			return nil, nil, false
		},
	}
	fx.triager.defaultV = TriageVerdict{Action: TriageReply, ReplyBody: "ack"}
	fx.agent.triager = mismatch

	cancel := runCommentAgent(t, fx.agent)
	defer cancel()

	fx.observer.ch <- newInlineCmtEvent("run-mismatch", "PRRC_mm", "", 1, 0, "a.go", 10)

	waitFor(t, func() bool {
		fx.agent.triageMu.Lock()
		defer fx.agent.triageMu.Unlock()
		b, ok := fx.agent.triageBatches[triageBatchKey("run-mismatch", 42)]
		return ok && len(b.entries) == 1
	})

	// First tick: count mismatch. Buffer must stay populated.
	fx.observer.ch <- BrokerEvent{Type: EventPRPollerTick, Timestamp: time.Now()}

	waitFor(t, func() bool {
		return callCount.Load() >= 1
	})
	waitFor(t, func() bool {
		fx.agent.triageMu.Lock()
		defer fx.agent.triageMu.Unlock()
		b, ok := fx.agent.triageBatches[triageBatchKey("run-mismatch", 42)]
		return ok && len(b.entries) == 1
	})

	fx.replier.mu.Lock()
	assert.Empty(t, fx.replier.calls, "count-mismatch failure must not dispatch")
	fx.replier.mu.Unlock()

	// Second tick: well-formed response, dispatch fires.
	fx.observer.ch <- BrokerEvent{Type: EventPRPollerTick, Timestamp: time.Now()}

	waitFor(t, func() bool {
		fx.replier.mu.Lock()
		defer fx.replier.mu.Unlock()
		return len(fx.replier.calls) == 1
	})
}

// mismatchTriager wraps an inner Triager so a test can selectively
// return a wrong-length verdict slice (count mismatch) on chosen
// invocations. When hook returns (verdicts, err, true) the wrapper
// returns those values; (..., false) delegates to the inner triager.
type mismatchTriager struct {
	inner Triager
	hook  func(reqs []TriageRequest) ([]TriageVerdict, error, bool)
}

func (m *mismatchTriager) TriageBatch(ctx context.Context, reqs []TriageRequest) ([]TriageVerdict, error) {
	if m.hook != nil {
		v, err, override := m.hook(reqs)
		if override {
			return v, err
		}
	}
	return m.inner.TriageBatch(ctx, reqs)
}

// TestPRCommentsAgent_TriageBatching_BufferedCommentsBypassTriagerInline
// pins that handleEvent never invokes triager.TriageBatch directly:
// the buffer is the ONLY pathway. Without this contract a future
// refactor could accidentally re-introduce inline triage and
// silently double-fire on every comment.
func TestPRCommentsAgent_TriageBatching_BufferedCommentsBypassTriagerInline(t *testing.T) {
	fx := setupCommentAgent(t,
		WithPRCommentsTriageBatchTimeout(10*time.Second),
	)
	fx.seedRun("run-no-inline", "hc-no-inline")

	recorder := &triageBatchRecorder{inner: fx.triager}
	fx.agent.triager = recorder

	fx.triager.defaultV = TriageVerdict{
		Action:    TriageReply,
		ReplyBody: "ack",
	}

	cancel := runCommentAgent(t, fx.agent)
	defer cancel()

	fx.observer.ch <- newInlineCmtEvent("run-no-inline", "PRRC_x", "", 1, 0, "a.go", 10)

	// Wait long enough for handleEvent to have processed the
	// event (gates, dedup, etc.) and buffered it. This is the
	// window in which a buggy code path might inline-triage.
	waitFor(t, func() bool {
		fx.agent.triageMu.Lock()
		defer fx.agent.triageMu.Unlock()
		b, ok := fx.agent.triageBatches[triageBatchKey("run-no-inline", 42)]
		return ok && len(b.entries) == 1
	})

	// At this point the comment is in the buffer but neither the
	// timer nor a tick has fired. The triager MUST have zero
	// invocations.
	assert.Equal(t, 0, recorder.calls(),
		"handleEvent must NOT call the triager inline — the buffer is the only path to TriageBatch")
}

// TestPRCommentsAgent_TriageBatching_PersistsSeenIDsForReplyAndDefer
// pins that a successful triage flush persists each entry's eventID
// into the matching seen-id slice on PRState (SeenCommentIDs for
// EventPRCommented, SeenReviewIDs for EventPRReviewed) for REPLY and
// DEFER verdicts — not just the in-memory dedup map. Without this
// persist step a process restart or baseline reset would re-fire the
// already-handled comment because the in-memory `processed` map is
// process-local. The APPLY-batch path in flushOneBatch already had
// this contract; the regression test pins the triage-flush path to
// the same behavior so a future refactor can't silently drop it.
func TestPRCommentsAgent_TriageBatching_PersistsSeenIDsForReplyAndDefer(t *testing.T) {
	fx := setupCommentAgent(t,
		WithPRCommentsTriageBatchTimeout(10*time.Second),
	)
	fx.seedRun("run-persist", "hc-persist")

	// Per-comment verdicts so REPLY and DEFER both run through the
	// seen-mark path. The fake triager keys verdicts off CommentID,
	// so the override map covers each event's intended verdict.
	fx.triager.verdicts = map[string]TriageVerdict{
		"PRRC_reply": {Action: TriageReply, ReplyBody: "ack-reply"},
		"PRRC_defer": {
			Action:     TriageDefer,
			DeferTitle: "follow-up",
			ReplyBody:  "deferred — see ticket",
			Reason:     "follow up",
		},
		"PRR_review_def": {
			Action:     TriageDefer,
			DeferTitle: "review follow-up",
			ReplyBody:  "deferred — see ticket",
			Reason:     "review defer",
		},
	}

	cancel := runCommentAgent(t, fx.agent)
	defer cancel()

	// One inline comment that triages to REPLY (EventPRCommented).
	fx.observer.ch <- newInlineCmtEvent("run-persist", "PRRC_reply", "", 1, 0, "a.go", 10)
	// One inline comment that triages to DEFER (EventPRCommented).
	fx.observer.ch <- newInlineCmtEvent("run-persist", "PRRC_defer", "", 2, 0, "b.go", 20)
	// One review comment that triages to DEFER (EventPRReviewed) so
	// SeenReviewIDs is exercised on the same flush.
	review := BrokerEvent{
		Type:          EventPRReviewed,
		TaskID:        "run-persist",
		TicketID:      "hc-1",
		Stage:         protocol.StageImplement,
		State:         task.StateRunning,
		PRNumber:      42,
		PRReviewID:    "PRR_review_def",
		PRReviewState: "COMMENTED",
		PRReviewBody:  "needs follow-up",
		Timestamp:     time.Now(),
	}
	fx.observer.ch <- review

	// Wait for all three to land in the buffer before ticking — the
	// per-(run, PR) coalescing puts them all under the same key.
	waitFor(t, func() bool {
		fx.agent.triageMu.Lock()
		defer fx.agent.triageMu.Unlock()
		b, ok := fx.agent.triageBatches[triageBatchKey("run-persist", 42)]
		return ok && len(b.entries) == 3
	})

	fx.observer.ch <- BrokerEvent{Type: EventPRPollerTick, Timestamp: time.Now()}

	// Wait for the seen-id slices to settle. The two EventPRCommented
	// IDs go to SeenCommentIDs; the EventPRReviewed ID goes to
	// SeenReviewIDs. Without the persist call this assertion would
	// time out.
	waitFor(t, func() bool {
		fx.store.mu.Lock()
		defer fx.store.mu.Unlock()
		rec := fx.store.records["run-persist"]
		return len(rec.PRState.SeenCommentIDs) == 2 && len(rec.PRState.SeenReviewIDs) == 1
	})

	fx.store.mu.Lock()
	rec := fx.store.records["run-persist"]
	gotComments := append([]string(nil), rec.PRState.SeenCommentIDs...)
	gotReviews := append([]string(nil), rec.PRState.SeenReviewIDs...)
	fx.store.mu.Unlock()

	slices.Sort(gotComments)
	slices.Sort(gotReviews)
	assert.Equal(t, []string{"PRRC_defer", "PRRC_reply"}, gotComments,
		"REPLY and DEFER on EventPRCommented entries must persist into SeenCommentIDs so a restart cannot re-fire them")
	assert.Equal(t, []string{"PRR_review_def"}, gotReviews,
		"DEFER on EventPRReviewed must persist into SeenReviewIDs (not SeenCommentIDs); the translator's per-namespace dedup keys on the matching slice")
	// Crucially: the review ID must NOT also appear in
	// SeenCommentIDs. Mixing namespaces would mark the review against
	// the wrong slice and break the next poll's review dedup.
	assert.NotContains(t, gotComments, "PRR_review_def",
		"review IDs must not leak into the SeenCommentIDs namespace")
}

// TestPRCommentsAgent_TriageBatching_TimeoutFlushUsesInjectedClock
// pins the timer-and-clock contract: when WithPRCommentsClock pins
// nowFunc to a deterministic value, the timeout-driven flush must
// compute its delay against the SAME clock the buffer used to stamp
// createdAt. Without this consistency the Run loop's mixed-clock bug
// (`time.Until` against wall clock vs. createdAt set with
// `a.nowFunc()`) made the timer either fire immediately (when the
// injected clock pointed into the past) or oversleep (when into the
// future). The test pins the deterministic-clock contract by
// injecting a frozen clock and asserting the timer-driven flush
// still completes within a bounded real-wall window — proof that
// `delay = dl.Sub(a.nowFunc())` keeps both endpoints in the injected
// domain.
func TestPRCommentsAgent_TriageBatching_TimeoutFlushUsesInjectedClock(t *testing.T) {
	// Frozen clock 24 h in the past relative to wall time. Under the
	// pre-fix scheduler this would cause `time.Until(createdAt + 75ms)`
	// to evaluate to a large NEGATIVE duration (≈ -24h + 75ms), the
	// `delay < 0 → 0` clamp would then fire the timer immediately on
	// the very first iteration BEFORE the agent even buffered the
	// comment, so this test would also pass against the bug. To
	// actually pin the bug, the frozen clock instead sits in the
	// FUTURE so pre-fix `time.Until` would oversleep by ~24h and the
	// recorder would never see a call inside waitFor's 2 s deadline.
	frozen := time.Now().Add(24 * time.Hour)
	clock := func() time.Time { return frozen }

	fx := setupCommentAgent(t,
		WithPRCommentsClock(clock),
		WithPRCommentsTriageBatchTimeout(75*time.Millisecond),
	)
	fx.seedRun("run-clock-timeout", "hc-clock-timeout")

	recorder := &triageBatchRecorder{inner: fx.triager}
	fx.agent.triager = recorder

	fx.triager.defaultV = TriageVerdict{
		Action:    TriageReply,
		ReplyBody: "ack",
	}

	cancel := runCommentAgent(t, fx.agent)
	defer cancel()

	// Override Timestamp so the baseline-cutoff gate path doesn't
	// trip on the frozen clock pointing into the future.
	ev := newInlineCmtEvent("run-clock-timeout", "PRRC_clk", "", 1, 0, "a.go", 10)
	ev.Timestamp = frozen
	fx.observer.ch <- ev

	// No EventPRPollerTick is sent. With `delay = dl.Sub(a.nowFunc())`
	// the timer fires ~75 ms of real wall time after the comment is
	// buffered (because both endpoints live in the same frozen
	// domain), so the flush completes inside waitFor's 2 s deadline.
	// Pre-fix: delay = time.Until(frozen + 75ms) ≈ +24h, the timer
	// would oversleep and recorder.calls() stays at 0 — assertion
	// fails.
	waitFor(t, func() bool {
		return recorder.calls() == 1
	})
	require.Equal(t, 1, recorder.calls(),
		"timer-driven flush must complete under WithPRCommentsClock — delay must be computed against a.nowFunc() so frozen+timeout-relative arithmetic stays in the injected domain")
}

// triageBatchRecorder wraps a Triager so tests can count
// TriageBatch INVOCATIONS in addition to the per-request data the
// inner fakeTriager already captures. A pure `len(triager.requests)`
// check cannot distinguish "1 batch of 3" from "3 batches of 1",
// which is the load-bearing assertion of the batching tests.
type triageBatchRecorder struct {
	inner   Triager
	mu      sync.Mutex
	batches [][]TriageRequest
}

func (r *triageBatchRecorder) TriageBatch(ctx context.Context, reqs []TriageRequest) ([]TriageVerdict, error) {
	// Snapshot the request slice immutably — the agent reuses the
	// underlying capacity across flushes so a later mutation could
	// corrupt the recorded history.
	snapshot := append([]TriageRequest(nil), reqs...)
	r.mu.Lock()
	r.batches = append(r.batches, snapshot)
	r.mu.Unlock()
	return r.inner.TriageBatch(ctx, reqs)
}

func (r *triageBatchRecorder) calls() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.batches)
}

func (r *triageBatchRecorder) lastRequests() []TriageRequest {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.batches) == 0 {
		return nil
	}
	return r.batches[len(r.batches)-1]
}

func (r *triageBatchRecorder) batchSizes() []int {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]int, 0, len(r.batches))
	for _, b := range r.batches {
		out = append(out, len(b))
	}
	return out
}

// TestPRCommentsAgent_TriageBatching_TimeoutFlushesApplyBatches pins
// the safety-net contract for APPLY verdicts: when no
// EventPRPollerTick fires within triageBatchTimeout AND the agent is
// configured with WithPRCommentsApplyBatching, the timer-driven flush
// must drain BOTH the triage buffer AND the apply buffer. Without the
// follow-on flushBatches call an APPLY comment surfaced by the timer-
// driven triage flush would sit in the apply buffer until the poller
// catches up, which on a stalled poller means indefinitely — that
// breaks the safety-net contract the timeout is supposed to provide.
func TestPRCommentsAgent_TriageBatching_TimeoutFlushesApplyBatches(t *testing.T) {
	// Short triage timeout so the timer fires inside waitFor's
	// deadline. WithPRCommentsApplyBatching is required because the
	// inline APPLY path (applyBatching=false) dispatches CodeFixer.Fix
	// directly during triage flush — only the batched path routes the
	// verdict through the apply buffer that the safety-net timer must
	// drain.
	fx := setupCommentAgent(t,
		WithPRCommentsTriageBatchTimeout(75*time.Millisecond),
		WithPRCommentsApplyBatching(0),
	)
	fx.seedRun("run-timeout-apply", "hc-timeout-apply")

	// APPLY verdict so the triage flush populates the apply buffer.
	// Without the timer-driven flushBatches call, this verdict would
	// sit in a.applyBatches until the next EventPRPollerTick.
	fx.triager.defaultV = TriageVerdict{
		Action:    TriageApply,
		FixPrompt: "fix this",
	}
	fx.fixer.result = CodeFixResult{CommitSHA: "deadbeef1234567890"}

	cancel := runCommentAgent(t, fx.agent)
	defer cancel()

	fx.observer.ch <- newInlineCmtEvent("run-timeout-apply", "PRRC_to_apply", "", 1, 0, "a.go", 10)

	// No EventPRPollerTick is sent. With the fixed safety-net the
	// timer flushes triage AND apply; the fixer must see exactly one
	// invocation carrying the buffered APPLY verdict. Pre-fix this
	// assertion would time out because flushBatches stayed gated on
	// EventPRPollerTick and the buffered APPLY entry would sit
	// indefinitely while the comment ID was already marked seen by
	// the translator.
	waitFor(t, func() bool {
		fx.fixer.mu.Lock()
		defer fx.fixer.mu.Unlock()
		return len(fx.fixer.calls) == 1
	})
	fx.fixer.mu.Lock()
	require.Len(t, fx.fixer.calls, 1,
		"safety-net timer must flush apply batches when applyBatching is enabled")
	call := fx.fixer.calls[0]
	fx.fixer.mu.Unlock()
	require.Len(t, call.Fixes, 1)
	assert.Equal(t, "a.go", call.Fixes[0].CommentPath)
	assert.Contains(t, call.Fixes[0].FixPrompt, "fix this")

	// The reply that follows the fix must also land — the apply-batch
	// flush owns the "post commit-SHA reply" step, and it only runs
	// when flushBatches actually executes on the timer wakeup.
	waitFor(t, func() bool {
		fx.replier.mu.Lock()
		defer fx.replier.mu.Unlock()
		return len(fx.replier.calls) == 1
	})
}

// TestPRCommentsAgent_TriageBatching_DispatchFailureRequeuesEntry
// pins the per-entry at-least-once contract: when the dispatch helper
// (handleApply / handleReply / handleDefer) returns an error after a
// successful triage, the agent must re-buffer the failed entry so the
// next poller tick / safety-net timer retries it. The translator
// dedups by snapshot ID (translator.go) and the poller persists the
// `next` seen-set on the same Notify pass that emitted the comment
// (prpoller.go), so handleEvent will NOT re-fire the same comment
// naturally — without the in-agent re-queue, a transient gh-API
// timeout while posting the reply would silently strand the entry
// forever even though the LLM already produced a valid verdict.
func TestPRCommentsAgent_TriageBatching_DispatchFailureRequeuesEntry(t *testing.T) {
	fx := setupCommentAgent(t,
		WithPRCommentsTriageBatchTimeout(10*time.Second),
	)
	fx.seedRun("run-dispatch-fail", "hc-dispatch-fail")

	fx.triager.defaultV = TriageVerdict{
		Action:    TriageReply,
		ReplyBody: "ack",
	}

	// First reply post errors so the agent observes an in-flight
	// dispatch failure on a verdict that triaged successfully. Pre-fix
	// this would land in EventDispatchFailed and `continue` without
	// re-queueing — the translator would mark the comment seen on the
	// poller's same pass and the next snapshot diff would skip it,
	// silently dropping reviewer feedback.
	fx.replier.err = errors.New("gh: 502 bad gateway")

	cancel := runCommentAgent(t, fx.agent)
	defer cancel()

	fx.observer.ch <- newInlineCmtEvent("run-dispatch-fail", "PRRC_df", "", 1, 0, "a.go", 10)

	// Wait for the entry to land in the buffer before ticking so the
	// flush sees a non-empty batch.
	waitFor(t, func() bool {
		fx.agent.triageMu.Lock()
		defer fx.agent.triageMu.Unlock()
		b, ok := fx.agent.triageBatches[triageBatchKey("run-dispatch-fail", 42)]
		return ok && len(b.entries) == 1
	})

	// First tick: triage runs, dispatch returns the gh error. The
	// failed entry MUST stay buffered for retry — that's the load-
	// bearing assertion.
	fx.observer.ch <- BrokerEvent{Type: EventPRPollerTick, Timestamp: time.Now()}

	// Wait for the failed reply attempt to be observed so we know
	// the dispatch path ran before checking the re-queue.
	waitFor(t, func() bool {
		fx.replier.mu.Lock()
		defer fx.replier.mu.Unlock()
		return len(fx.replier.calls) == 1
	})

	// Re-queue assertion: the failed entry must remain in the triage
	// buffer so the next tick / timer re-triages and re-dispatches it.
	waitFor(t, func() bool {
		fx.agent.triageMu.Lock()
		defer fx.agent.triageMu.Unlock()
		b, ok := fx.agent.triageBatches[triageBatchKey("run-dispatch-fail", 42)]
		return ok && len(b.entries) == 1 && b.entries[0].eventID == "PRRC_df"
	})

	// Persist contract: a dispatch failure MUST NOT mark the comment
	// ID seen on PRState, otherwise a process restart would still
	// strand the failed entry. The successful-dispatch path persists
	// via persistSeenForDispatch; the failed path skips it.
	fx.store.mu.Lock()
	rec := fx.store.records["run-dispatch-fail"]
	gotSeen := append([]string(nil), rec.PRState.SeenCommentIDs...)
	fx.store.mu.Unlock()
	assert.NotContains(t, gotSeen, "PRRC_df",
		"dispatch failure must not persist the seen-id; otherwise the next pass would strand the failed entry")

	// Second tick: clear the gh error so the retry succeeds. The
	// re-buffered entry triages a second time (re-triage on retry is
	// acceptable: the verdict is idempotent for our routing) and the
	// reply finally lands.
	fx.replier.mu.Lock()
	fx.replier.err = nil
	fx.replier.mu.Unlock()

	fx.observer.ch <- BrokerEvent{Type: EventPRPollerTick, Timestamp: time.Now()}

	waitFor(t, func() bool {
		fx.replier.mu.Lock()
		defer fx.replier.mu.Unlock()
		return len(fx.replier.calls) == 2
	})

	fx.replier.mu.Lock()
	require.Len(t, fx.replier.calls, 2,
		"successful retry must invoke AddReply a second time (the first attempt errored)")
	assert.Contains(t, fx.replier.calls[1].Body, "ack")
	fx.replier.mu.Unlock()

	// Buffer must drain after the successful retry so subsequent
	// ticks are no-ops.
	fx.agent.triageMu.Lock()
	_, stillBuffered := fx.agent.triageBatches[triageBatchKey("run-dispatch-fail", 42)]
	fx.agent.triageMu.Unlock()
	assert.False(t, stillBuffered,
		"buffer must drain after the successful retry; a lingering entry would re-fire on every subsequent tick")

	// Successful retry must persist the seen-id so a restart can't
	// re-fire the now-handled comment.
	fx.store.mu.Lock()
	rec = fx.store.records["run-dispatch-fail"]
	gotSeen = append([]string(nil), rec.PRState.SeenCommentIDs...)
	fx.store.mu.Unlock()
	assert.Contains(t, gotSeen, "PRRC_df",
		"successful retry must persist the seen-id; otherwise a restart would re-fire the recovered comment")
}

// TestPRCommentsAgent_TriageBatching_ApplyReplyFailureDoesNotDuplicateFix
// pins the partial-success contract added in response to review
// feedback: when CodeFixer.Fix lands a commit but the follow-on
// confirmation reply (AddReply) fails, the agent MUST NOT requeue
// the entry. Re-queueing would re-run CodeFixer.Fix on the next
// poller tick / safety-net flush and produce a SECOND commit for
// the same review comment — CodeFixer is not idempotent at the
// commit level (each invocation is a fresh subagent run that pushes
// whatever it produces).
//
// The previous attempt routed every dispatch failure through
// requeueTriageBatch, so a transient gh API failure on AddReply
// after a successful Fix would silently duplicate the apply commit.
// The fix wraps reply failures in *applyReplyError so flushOneTriage
// can errors.As-detect the partial-success shape and route it to the
// success-side accounting (mark seen, persist, bump iteration) plus
// emit a non-recoverable EventDispatchFailed so operators can post
// the missing reply manually.
//
// The test exercises the inline (non-batched) APPLY path because
// that is where the duplicate-apply regression lived; the batched
// path's flushOneBatch already logs-and-continues on per-comment
// reply failures (see TestPRCommentsAgent_ApplyBatching_FlushesOnTick
// for the batched contract).
func TestPRCommentsAgent_TriageBatching_ApplyReplyFailureDoesNotDuplicateFix(t *testing.T) {
	// Long triage timeout pins the test to explicit poller ticks so
	// the safety-net timer cannot drive a stray flush between the
	// first failure and the second tick — the assertion that Fix is
	// called exactly ONCE depends on no other flush firing.
	fx := setupCommentAgent(t,
		WithPRCommentsTriageBatchTimeout(10*time.Second),
	)
	fx.seedRun("run-apply-partial", "hc-apply-partial")
	fx.triager.defaultV = TriageVerdict{
		Action:    TriageApply,
		FixPrompt: "rename Foo to Bar in foo.go",
		Reason:    "obvious typo",
	}
	fx.fixer.result = CodeFixResult{CommitSHA: "deadbeefcafe1234"}
	// Replier errors on every call — the partial-success contract
	// must mark the entry seen so a SECOND tick does NOT replay
	// CodeFixer.Fix even while the reply path stays broken.
	fx.replier.err = errors.New("gh: 502 bad gateway")

	cancel := runCommentAgent(t, fx.agent)
	defer cancel()

	fx.observer.ch <- newInlineCmtEvent("run-apply-partial", "PRRC_partial", "", 4242, 0, "foo.go", 7)

	// Wait for the entry to land in the triage buffer before
	// ticking so the flush sees it.
	waitFor(t, func() bool {
		fx.agent.triageMu.Lock()
		defer fx.agent.triageMu.Unlock()
		b, ok := fx.agent.triageBatches[triageBatchKey("run-apply-partial", 42)]
		return ok && len(b.entries) == 1
	})

	// First tick: triage → APPLY → CodeFixer.Fix lands → AddReply
	// fails. Without the partial-success path the entry would be
	// requeued and the second tick would re-run Fix.
	fx.observer.ch <- BrokerEvent{Type: EventPRPollerTick, Timestamp: time.Now()}

	// Wait for both Fix and the (failed) AddReply to be observed
	// so the dispatch path is fully unwound before assertions.
	waitFor(t, func() bool {
		fx.fixer.mu.Lock()
		defer fx.fixer.mu.Unlock()
		return len(fx.fixer.calls) == 1
	})
	waitFor(t, func() bool {
		fx.replier.mu.Lock()
		defer fx.replier.mu.Unlock()
		return len(fx.replier.calls) == 1
	})

	// Wait for the persist + buffer-drain side effects to settle so
	// the buffer-emptied assertion below isn't racing the dispatch
	// goroutine.
	waitFor(t, func() bool {
		fx.store.mu.Lock()
		defer fx.store.mu.Unlock()
		rec := fx.store.records["run-apply-partial"]
		return slices.Contains(rec.PRState.SeenCommentIDs, "PRRC_partial")
	})

	// Buffer-drain assertion: the partial-success path MUST NOT
	// requeue the entry. A stray triage batch here means the next
	// tick will re-run Fix and produce a duplicate commit.
	fx.agent.triageMu.Lock()
	_, stillBuffered := fx.agent.triageBatches[triageBatchKey("run-apply-partial", 42)]
	fx.agent.triageMu.Unlock()
	assert.False(t, stillBuffered,
		"partial-success APPLY must drain the triage buffer; a lingering entry would re-run CodeFixer.Fix on the next tick and duplicate the commit")

	// Persist contract: even though the reply failed, the seen-id
	// MUST be persisted so a process restart cannot replay the
	// already-landed fix. This is the load-bearing assertion that
	// distinguishes partial-success-APPLY from generic dispatch
	// failure (which deliberately skips the persist; see
	// TestPRCommentsAgent_TriageBatching_DispatchFailureRequeuesEntry).
	fx.store.mu.Lock()
	rec := fx.store.records["run-apply-partial"]
	gotSeen := append([]string(nil), rec.PRState.SeenCommentIDs...)
	fx.store.mu.Unlock()
	assert.Contains(t, gotSeen, "PRRC_partial",
		"partial-success APPLY must persist the seen-id so a restart cannot replay CodeFixer.Fix and produce a duplicate commit")

	// Event-shape assertion: a non-recoverable EventDispatchFailed
	// MUST fire with the commit SHA in ArtifactRef so operators can
	// see the partial state in the TUI and post the reply manually.
	// Pre-fix this would have been Recoverable=true with no
	// ArtifactRef, hiding the partial state.
	var partialEvents []BrokerEvent
	fx.mu.Lock()
	for _, e := range fx.events {
		if e.Type == EventDispatchFailed && e.Action == "apply" {
			partialEvents = append(partialEvents, e)
		}
	}
	fx.mu.Unlock()
	require.Len(t, partialEvents, 1,
		"exactly one EventDispatchFailed must fire for the partial-success APPLY")
	assert.False(t, partialEvents[0].Recoverable,
		"partial-success APPLY must emit Recoverable=false so the retry loop does not re-run CodeFixer.Fix and duplicate the commit")
	assert.Equal(t, "deadbeefcafe1234", partialEvents[0].ArtifactRef,
		"partial-success APPLY must surface the landed commit SHA in ArtifactRef so operators can deep-link to the fix even though the reply failed")
	assert.Contains(t, partialEvents[0].Error, "502 bad gateway",
		"partial-success APPLY must surface the underlying reply error so operators can diagnose")

	// Drive a SECOND tick. Pre-fix this would have triggered a
	// duplicate Fix call. With the fix, the seen-id is already
	// persisted and the buffer is empty, so Fix MUST stay at one
	// invocation.
	fx.observer.ch <- BrokerEvent{Type: EventPRPollerTick, Timestamp: time.Now()}

	// Give the agent a moment to process the second tick. waitFor
	// would only confirm an event we expect to see; here the
	// load-bearing claim is that NO Fix invocation happens, which
	// requires a small bounded wait followed by an assertion. 100 ms
	// is enough margin given the agent's flush helpers run inline.
	time.Sleep(100 * time.Millisecond)

	fx.fixer.mu.Lock()
	require.Len(t, fx.fixer.calls, 1,
		"second poller tick MUST NOT trigger a duplicate CodeFixer.Fix call; the partial-success path must keep the apply at exactly one commit")
	fx.fixer.mu.Unlock()
}

// TestPRCommentsAgent_TriageBatching_RequeueResetsCreatedAtForBackoff
// pins the backoff contract added in response to review feedback:
// when a triage batch fails to dispatch, requeueTriageBatch MUST
// re-stamp the buffered batch's createdAt with a.nowFunc() so the
// safety-net timer waits another full triageBatchTimeout window
// before re-firing. Without the re-stamp, a batch that aged past
// triageBatchTimeout before failing would re-arm the safety-net
// timer with delay clamped to 0 (see Run loop), causing the same
// persistent failure to spin through repeated LLM calls every
// loop iteration.
//
// The test injects a fixed clock so the assertion can compare the
// pre- and post-failure createdAt timestamps deterministically:
// before the requeue the batch carries the original arrival time;
// after the requeue (driven by a triager that always errors) the
// batch's createdAt MUST equal the advanced clock value.
func TestPRCommentsAgent_TriageBatching_RequeueResetsCreatedAtForBackoff(t *testing.T) {
	// Mutable clock so the test can advance "now" between the
	// initial buffer fill and the failed-flush requeue, then
	// observe that the requeue re-stamps to the advanced value.
	start := time.Date(2026, 4, 25, 12, 0, 0, 0, time.UTC)
	var nowNanos atomic.Int64
	nowNanos.Store(start.UnixNano())
	clock := func() time.Time { return time.Unix(0, nowNanos.Load()).UTC() }

	// Long timeout keeps the safety-net timer dormant during the
	// test so the only flush is the one driven by the explicit
	// poller tick — otherwise a stray timer flush could race the
	// timestamp comparison.
	fx := setupCommentAgent(t,
		WithPRCommentsClock(clock),
		WithPRCommentsTriageBatchTimeout(10*time.Second),
	)
	fx.seedRun("run-backoff", "hc-backoff")

	// Triager always errors so the flush re-queues every entry.
	fx.triager.err = errors.New("llm 500: persistent")

	cancel := runCommentAgent(t, fx.agent)
	defer cancel()

	fx.observer.ch <- newInlineCmtEvent("run-backoff", "PRRC_bo", "", 1, 0, "a.go", 1)

	// Wait for the entry to land. createdAt was stamped with
	// a.nowFunc() when the agent received the event, so it equals
	// `start` at this point.
	waitFor(t, func() bool {
		fx.agent.triageMu.Lock()
		defer fx.agent.triageMu.Unlock()
		b, ok := fx.agent.triageBatches[triageBatchKey("run-backoff", 42)]
		return ok && len(b.entries) == 1
	})

	fx.agent.triageMu.Lock()
	initialCreatedAt := fx.agent.triageBatches[triageBatchKey("run-backoff", 42)].createdAt
	fx.agent.triageMu.Unlock()
	require.True(t, initialCreatedAt.Equal(start),
		"buffer createdAt before failure must match the injected clock; got %v want %v",
		initialCreatedAt, start)

	// Advance the clock past the would-be safety-net deadline so
	// the pre-fix bug surfaces: a non-re-stamped requeue would
	// leave createdAt+timeout already in the past, causing the
	// next loop iteration to clamp delay to 0 and hot-loop.
	advanced := start.Add(20 * time.Second)
	nowNanos.Store(advanced.UnixNano())

	// Drive the failing flush. The triager errors, requeueTriageBatch
	// is invoked, and (with the fix) the buffer's createdAt is
	// re-stamped to the advanced clock value.
	fx.observer.ch <- BrokerEvent{Type: EventPRPollerTick, Timestamp: time.Now()}

	// Wait for the requeue to land (createdAt advances forward).
	waitFor(t, func() bool {
		fx.agent.triageMu.Lock()
		defer fx.agent.triageMu.Unlock()
		b, ok := fx.agent.triageBatches[triageBatchKey("run-backoff", 42)]
		return ok && b.createdAt.After(initialCreatedAt)
	})

	fx.agent.triageMu.Lock()
	requeuedCreatedAt := fx.agent.triageBatches[triageBatchKey("run-backoff", 42)].createdAt
	fx.agent.triageMu.Unlock()

	// Load-bearing assertion: createdAt MUST be re-stamped to the
	// advanced clock value (== a.nowFunc() inside requeueTriageBatch).
	// Pre-fix the requeue preserved the original timestamp, leaving
	// the safety-net deadline already expired and producing a
	// hot-loop on persistent failure.
	assert.True(t, requeuedCreatedAt.Equal(advanced),
		"requeue MUST re-stamp createdAt to a.nowFunc() so the safety-net timer applies a full backoff window; got %v want %v",
		requeuedCreatedAt, advanced)
}

// TestPRCommentsAgent_ApplyBatching_EmptyFixPromptFallsBackToDefer
// pins the load-bearing contract that the batched-APPLY path must
// NEVER silently drop a verdict when the LLM returns Action=APPLY
// with an empty FixPrompt. The pre-fix code logged the verdict and
// `continue`d, leaving the comment stranded — the upstream snapshot
// dedup advances when the translator emits the event, so this code
// is the only chance to act on it. A silently-dropped APPLY means
// the reviewer's feedback never produced a ticket, never produced a
// reply, and never produced any visible signal.
//
// The fix routes empty-FixPrompt APPLY through a synthesized DEFER
// verdict so handleDefer opens a follow-up ticket and posts an
// in-thread acknowledgement. The test seeds an APPLY verdict with
// no FixPrompt under WithPRCommentsApplyBatching and asserts:
//
//   - The fixer was NEVER called (empty FixPrompt cannot drive Fix).
//   - A ticket was created with a "Manual review needed" title and
//     the original CommentPath:Line anchor in the title.
//   - A reply was posted in-thread referencing the ticket ID so the
//     reviewer sees the bot acknowledged but couldn't auto-apply.
//   - The seen-id was persisted via AppendSeenCommentIDs so a
//     restart cannot re-fire the same fallback (the comment is now
//     deduped via the persisted SeenCommentIDs slice).
func TestPRCommentsAgent_ApplyBatching_EmptyFixPromptFallsBackToDefer(t *testing.T) {
	// Long triage timeout pins the test to the explicit poller tick
	// so the safety-net timer can't drive a stray flush before the
	// assertion windows below.
	fx := setupCommentAgent(t,
		WithPRCommentsApplyBatching(0),
		WithPRCommentsTriageBatchTimeout(10*time.Second),
	)
	fx.seedRun("run-empty-prompt", "hc-empty-prompt")
	// APPLY with empty FixPrompt — the malformed-verdict shape this
	// test pins the fallback for. Reason is non-empty so the test
	// can also assert the synthesized DEFER preserves the LLM's
	// rationale in the ticket body.
	fx.triager.defaultV = TriageVerdict{
		Action:    TriageApply,
		FixPrompt: "",
		Reason:    "could not infer concrete instruction",
	}
	fx.tickets.returnID = "hc-fallback-1"

	cancel := runCommentAgent(t, fx.agent)
	defer cancel()

	fx.observer.ch <- newInlineCmtEvent("run-empty-prompt", "PRRC_empty", "", 7777, 0, "foo.go", 13)

	// Wait for the entry to land in the triage buffer before ticking
	// so the flush sees it.
	waitFor(t, func() bool {
		fx.agent.triageMu.Lock()
		defer fx.agent.triageMu.Unlock()
		b, ok := fx.agent.triageBatches[triageBatchKey("run-empty-prompt", 42)]
		return ok && len(b.entries) == 1
	})

	// Drive the flush. The triage returns APPLY/empty-FixPrompt;
	// pre-fix this would log + continue and the rest of the test
	// would see no ticket, no reply, no seen-id.
	fx.observer.ch <- BrokerEvent{Type: EventPRPollerTick, Timestamp: time.Now()}

	// Wait for the DEFER fallback's side effects: one ticket created
	// AND one reply posted. Both must land for the comment to be
	// considered acknowledged — partial coverage (ticket but no
	// reply, or reply but no ticket) defeats the spec.
	waitFor(t, func() bool {
		fx.tickets.mu.Lock()
		defer fx.tickets.mu.Unlock()
		return len(fx.tickets.calls) == 1
	})
	waitFor(t, func() bool {
		fx.replier.mu.Lock()
		defer fx.replier.mu.Unlock()
		return len(fx.replier.calls) == 1
	})

	// Load-bearing assertion: CodeFixer.Fix MUST NOT have been
	// called. Empty FixPrompt cannot drive a meaningful Fix — the
	// fallback path's whole point is to route AROUND the fixer.
	fx.fixer.mu.Lock()
	require.Empty(t, fx.fixer.calls,
		"empty-FixPrompt APPLY MUST NOT invoke CodeFixer.Fix; the fallback opens a ticket instead of attempting a malformed Fix")
	fx.fixer.mu.Unlock()

	// Ticket assertion: the synthesized DEFER carries the file/line
	// anchor in the title so the manual reviewer can locate the
	// comment without spelunking the PR thread.
	fx.tickets.mu.Lock()
	require.Len(t, fx.tickets.calls, 1)
	ticketReq := fx.tickets.calls[0]
	fx.tickets.mu.Unlock()
	assert.Contains(t, ticketReq.Title, "foo.go:13",
		"fallback ticket title MUST anchor on the comment's file:line so an operator can find the comment")
	assert.Contains(t, ticketReq.Title, "Manual review needed",
		"fallback ticket title MUST signal the manual-review intent")
	assert.Contains(t, ticketReq.Body, "could not infer concrete instruction",
		"fallback ticket body MUST preserve the LLM's original Reason so the operator sees what the classifier was trying to do")
	assert.Equal(t, "hc-empty-prompt", ticketReq.ParentID,
		"fallback ticket MUST link back to the originating run's ticket so cross-references stay intact")
	assert.Contains(t, ticketReq.Labels, "pr-comment-fallback",
		"fallback ticket MUST be labeled so operators can filter the manual-triage backlog")

	// Reply assertion: the in-thread reply references the new ticket
	// so the reviewer sees the bot acknowledged + tracked the comment.
	fx.replier.mu.Lock()
	require.Len(t, fx.replier.calls, 1)
	replyBody := fx.replier.calls[0].Body
	fx.replier.mu.Unlock()
	assert.Contains(t, replyBody, "couldn't auto-apply",
		"fallback reply MUST acknowledge the auto-apply failure to the reviewer")
	assert.Contains(t, replyBody, "hc-fallback-1",
		"fallback reply MUST reference the new ticket ID so the reviewer can follow up")

	// Seen-id assertion: the comment MUST be persisted as seen so a
	// process restart cannot re-fire the same fallback (which would
	// open a duplicate ticket and post a duplicate reply).
	waitFor(t, func() bool {
		fx.store.mu.Lock()
		defer fx.store.mu.Unlock()
		return slices.Contains(fx.store.records["run-empty-prompt"].PRState.SeenCommentIDs, "PRRC_empty")
	})

	// Buffer-drain assertion: the fallback path MUST NOT requeue the
	// entry. A stray triage batch here would re-fire the fallback on
	// the next tick and produce duplicate tickets/replies.
	fx.agent.triageMu.Lock()
	_, stillBuffered := fx.agent.triageBatches[triageBatchKey("run-empty-prompt", 42)]
	fx.agent.triageMu.Unlock()
	assert.False(t, stillBuffered,
		"empty-FixPrompt fallback MUST drain the triage buffer; a lingering entry would re-fire the fallback on the next tick and duplicate the ticket")
}

// TestPRCommentsAgent_TriageBatching_PartialApplyPersistFailureRetriedOnNextTick
// pins the durable-persistence contract: when AppendSeenCommentIDs
// fails after a partial-success APPLY (Fix landed, AddReply failed),
// the seen-id MUST land in a pending-persist queue that the next
// tick drains. Without the queue, the in-memory `processed` map is
// the only barrier between a transient store outage and a duplicate
// commit on restart — exactly the failure mode the previous review
// flagged.
//
// Test scenario:
//
//  1. Tick 1 fires triage → APPLY → CodeFixer.Fix lands → AddReply
//     fails → partial-success contract activates → persist seen-id
//     attempts AppendSeenCommentIDs → store rejects (injected
//     transient error).
//  2. Tick 2 arrives. drainPendingPersist runs FIRST and the store
//     accepts the retry (hook lifted) → SeenCommentIDs gets the
//     entry. The triage flush that follows finds no pending entries
//     so CodeFixer.Fix stays at one invocation.
//
// Load-bearing assertions:
//   - Fix called exactly ONCE across both ticks (no duplicate
//     commit after persist recovery).
//   - SeenCommentIDs eventually contains the entry (durable).
//   - pendingPersist queue is empty after the second tick (the drain
//     actually removes successful entries).
//   - A non-recoverable EventDispatchFailed (action="persist_drift")
//     fires on tick 1 so operators see the cross-restart risk before
//     the agent recovers from it.
func TestPRCommentsAgent_TriageBatching_PartialApplyPersistFailureRetriedOnNextTick(t *testing.T) {
	fx := setupCommentAgent(t,
		WithPRCommentsTriageBatchTimeout(10*time.Second),
	)
	fx.seedRun("run-persist-retry", "hc-persist-retry")
	fx.triager.defaultV = TriageVerdict{
		Action:    TriageApply,
		FixPrompt: "rename Foo to Bar in foo.go",
		Reason:    "obvious typo",
	}
	fx.fixer.result = CodeFixResult{CommitSHA: "abadcafe1234"}
	fx.replier.err = errors.New("gh: 502 bad gateway") // forces *applyReplyError

	// Inject a persist failure that lifts after the first attempt so
	// the next tick's drain succeeds. Using atomic.Int64 keeps the
	// hook free of locks (we cannot acquire the store's own lock from
	// inside its setter — the store holds it for the duration of the
	// hook call).
	var persistAttempts atomic.Int64
	fx.store.appendSeenHook = func(slice string, runID string, ids []string) error {
		// Only intercept the partial-success APPLY's persist; once
		// the queue drains successfully on tick 2 the hook returns
		// nil and the underlying merge proceeds.
		if persistAttempts.Add(1) == 1 {
			return errors.New("dolt: connection reset")
		}
		return nil
	}

	cancel := runCommentAgent(t, fx.agent)
	defer cancel()

	fx.observer.ch <- newInlineCmtEvent("run-persist-retry", "PRRC_retry", "", 9090, 0, "foo.go", 7)

	// Wait for the entry to buffer.
	waitFor(t, func() bool {
		fx.agent.triageMu.Lock()
		defer fx.agent.triageMu.Unlock()
		b, ok := fx.agent.triageBatches[triageBatchKey("run-persist-retry", 42)]
		return ok && len(b.entries) == 1
	})

	// Tick 1: triage → APPLY → Fix lands → AddReply fails → persist
	// fails → entry queued in pendingPersist.
	fx.observer.ch <- BrokerEvent{Type: EventPRPollerTick, Timestamp: time.Now()}

	// Wait for Fix + AddReply to be observed so the dispatch path is
	// fully unwound before assertions about the queue state.
	waitFor(t, func() bool {
		fx.fixer.mu.Lock()
		defer fx.fixer.mu.Unlock()
		return len(fx.fixer.calls) == 1
	})
	waitFor(t, func() bool {
		fx.replier.mu.Lock()
		defer fx.replier.mu.Unlock()
		return len(fx.replier.calls) == 1
	})

	// The pending-persist queue MUST contain the failed write so the
	// next tick can retry it. Pre-fix this assertion would fail (the
	// queue did not exist).
	waitFor(t, func() bool {
		fx.agent.pendingPersistMu.Lock()
		defer fx.agent.pendingPersistMu.Unlock()
		for _, p := range fx.agent.pendingPersist {
			if p.runID == "run-persist-retry" && p.eventID == "PRRC_retry" {
				return true
			}
		}
		return false
	})

	// SeenCommentIDs MUST NOT contain the entry yet — the tick-1
	// persist failed.
	fx.store.mu.Lock()
	preDrainSeen := append([]string(nil), fx.store.records["run-persist-retry"].PRState.SeenCommentIDs...)
	fx.store.mu.Unlock()
	assert.NotContains(t, preDrainSeen, "PRRC_retry",
		"first-tick persist failure MUST leave SeenCommentIDs untouched (the queued retry is what eventually lands the write)")

	// Cross-restart-risk visibility: a non-recoverable
	// EventDispatchFailed with action="persist_drift" MUST have
	// fired so the operator-facing TUI surfaces the residual risk
	// before the next tick drains the queue.
	fx.mu.Lock()
	var persistDriftEvents []BrokerEvent
	for _, e := range fx.events {
		if e.Type == EventDispatchFailed && e.Action == "persist_drift" {
			persistDriftEvents = append(persistDriftEvents, e)
		}
	}
	fx.mu.Unlock()
	require.GreaterOrEqual(t, len(persistDriftEvents), 1,
		"persist failure on partial-success APPLY MUST emit a non-recoverable EventDispatchFailed(action=persist_drift) so operators see the cross-restart risk before any restart can replay the apply")
	assert.False(t, persistDriftEvents[0].Recoverable,
		"persist_drift MUST be Recoverable=false; the apply commit has already landed and the dispatch path is not retriable")
	assert.Contains(t, persistDriftEvents[0].Error, "connection reset",
		"persist_drift MUST surface the underlying store error so operators can diagnose")

	// Tick 2: drainPendingPersist runs FIRST. The hook now returns
	// nil so the merge proceeds and SeenCommentIDs gets the entry.
	fx.observer.ch <- BrokerEvent{Type: EventPRPollerTick, Timestamp: time.Now()}

	// Wait for the drain to land. Asserting on SeenCommentIDs (rather
	// than the queue's emptiness alone) is what proves the durable
	// path actually wrote.
	waitFor(t, func() bool {
		fx.store.mu.Lock()
		defer fx.store.mu.Unlock()
		return slices.Contains(fx.store.records["run-persist-retry"].PRState.SeenCommentIDs, "PRRC_retry")
	})

	// pendingPersist MUST now be empty — drainPendingPersist removes
	// successfully-persisted entries from the queue.
	waitFor(t, func() bool {
		fx.agent.pendingPersistMu.Lock()
		defer fx.agent.pendingPersistMu.Unlock()
		return len(fx.agent.pendingPersist) == 0
	})

	// Load-bearing assertion: Fix MUST stay at exactly one
	// invocation across both ticks. Pre-fix, a process restart
	// before tick 2 would have cleared `processed` and the next
	// poll would have re-fired Fix → duplicate commit. The drain
	// closes that window for any same-process recovery.
	fx.fixer.mu.Lock()
	require.Len(t, fx.fixer.calls, 1,
		"second tick MUST NOT trigger a duplicate CodeFixer.Fix call after the persist drain succeeds; the partial-success path must keep the apply at exactly one commit")
	fx.fixer.mu.Unlock()

	// AddReply also MUST stay at one invocation — the partial-
	// success contract does not retry replies (the commit has
	// landed; operators post the missing reply manually).
	fx.replier.mu.Lock()
	require.Len(t, fx.replier.calls, 1,
		"second tick MUST NOT retry the failed AddReply; the partial-success contract treats the reply as a manual operator follow-up")
	fx.replier.mu.Unlock()
}

// TestPRCommentsAgent_ApplyBatching_BatchPersistFailureQueuedForRetry
// extends the persist-retry contract to the apply-batching path. A
// successful CodeFixer.Fix on a buffered batch followed by a failing
// AppendSeenCommentIDs MUST queue the seen-ids onto pendingPersist so
// the next tick's drain retries the write — same restart-window
// closure as the partial-success path, but for the batched flow
// where N comments share the single landed commit.
//
// Without this contract, a transient store outage at the post-Fix
// persist step would leave every batched comment as "in-memory only"
// deduped, so a restart would re-fire all N entries → duplicate
// commit covering every reviewer comment in the batch.
func TestPRCommentsAgent_ApplyBatching_BatchPersistFailureQueuedForRetry(t *testing.T) {
	fx := setupCommentAgent(t,
		WithPRCommentsApplyBatching(0),
		WithPRCommentsTriageBatchTimeout(10*time.Second),
	)
	fx.seedRun("run-batch-persist", "hc-batch-persist")
	fx.triager.verdicts = map[string]TriageVerdict{
		"PRRC_b1": {Action: TriageApply, FixPrompt: "fix one"},
		"PRRC_b2": {Action: TriageApply, FixPrompt: "fix two"},
	}
	fx.fixer.result = CodeFixResult{CommitSHA: "feedface00112233"}

	// Persist hook: fail every "comment" call until lifted. The test
	// flips the gate before tick 2 so the drain succeeds. atomic.Bool
	// keeps the hook lock-free relative to the store mutex.
	var persistFailing atomic.Bool
	persistFailing.Store(true)
	fx.store.appendSeenHook = func(slice string, runID string, ids []string) error {
		if slice == "comment" && persistFailing.Load() {
			return errors.New("dolt: deadlock")
		}
		return nil
	}

	cancel := runCommentAgent(t, fx.agent)
	defer cancel()

	fx.observer.ch <- newInlineCmtEvent("run-batch-persist", "PRRC_b1", "", 5001, 0, "a.go", 1)
	fx.observer.ch <- newInlineCmtEvent("run-batch-persist", "PRRC_b2", "", 5002, 0, "b.go", 2)

	// Wait for both entries to buffer.
	waitFor(t, func() bool {
		fx.agent.triageMu.Lock()
		defer fx.agent.triageMu.Unlock()
		b, ok := fx.agent.triageBatches[triageBatchKey("run-batch-persist", 42)]
		return ok && len(b.entries) == 2
	})

	// Tick 1: triage flushes → APPLY → buffered into apply batch →
	// flushBatches runs → CodeFixer.Fix lands → AppendSeenCommentIDs
	// fails → both seen-ids queue in pendingPersist.
	fx.observer.ch <- BrokerEvent{Type: EventPRPollerTick, Timestamp: time.Now()}

	waitFor(t, func() bool {
		fx.fixer.mu.Lock()
		defer fx.fixer.mu.Unlock()
		return len(fx.fixer.calls) == 1
	})

	// Both seen-ids MUST land in the queue. Pre-fix the batch flush
	// only logged the persist failure; the entries vanished.
	waitFor(t, func() bool {
		fx.agent.pendingPersistMu.Lock()
		defer fx.agent.pendingPersistMu.Unlock()
		var foundB1, foundB2 bool
		for _, p := range fx.agent.pendingPersist {
			if p.eventID == "PRRC_b1" {
				foundB1 = true
			}
			if p.eventID == "PRRC_b2" {
				foundB2 = true
			}
		}
		return foundB1 && foundB2
	})

	// Lift the persist failure so the next drain succeeds.
	persistFailing.Store(false)

	// Tick 2: drainPendingPersist runs FIRST → both writes land →
	// SeenCommentIDs has both entries.
	fx.observer.ch <- BrokerEvent{Type: EventPRPollerTick, Timestamp: time.Now()}

	waitFor(t, func() bool {
		fx.store.mu.Lock()
		defer fx.store.mu.Unlock()
		seen := fx.store.records["run-batch-persist"].PRState.SeenCommentIDs
		return slices.Contains(seen, "PRRC_b1") && slices.Contains(seen, "PRRC_b2")
	})

	// pendingPersist MUST drain to empty.
	waitFor(t, func() bool {
		fx.agent.pendingPersistMu.Lock()
		defer fx.agent.pendingPersistMu.Unlock()
		return len(fx.agent.pendingPersist) == 0
	})

	// Fix MUST stay at one invocation across both ticks — this is
	// the load-bearing duplicate-commit-prevention claim for the
	// batched path.
	fx.fixer.mu.Lock()
	require.Len(t, fx.fixer.calls, 1,
		"second tick MUST NOT trigger a duplicate CodeFixer.Fix call after the batch-persist drain succeeds; the apply must stay at exactly one commit covering all batched comments")
	fx.fixer.mu.Unlock()
}
