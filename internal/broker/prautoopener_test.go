package broker

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/theappiary/honeycomb/internal/broker/task"
	"github.com/theappiary/honeycomb/internal/protocol"
	"github.com/theappiary/honeycomb/internal/ticket/github"
)

// fakeGitClient records Push invocations for assertions.
type fakeGitClient struct {
	mu sync.Mutex
	// calls captures every invocation in order.
	calls []fakeGitPushCall
	// pushErr is returned when pushHook is nil. pushHook, when set,
	// takes the per-call context and returns whatever error it wants —
	// used by the timeout test to block until the deadline fires.
	pushErr  error
	pushHook func(ctx context.Context) error
}

type fakeGitPushCall struct {
	Branch      string
	Remote      string
	SetUpstream bool
}

func (f *fakeGitClient) Push(ctx context.Context, branch, remote string, setUpstream bool) error {
	f.mu.Lock()
	f.calls = append(f.calls, fakeGitPushCall{Branch: branch, Remote: remote, SetUpstream: setUpstream})
	hook := f.pushHook
	err := f.pushErr
	f.mu.Unlock()
	if hook != nil {
		return hook(ctx)
	}
	return err
}

// Calls returns a snapshot of every Push invocation recorded so far.
// Tests MUST use this getter rather than reading f.calls directly:
// the auto-opener invokes Push from its event-loop goroutine, so a
// direct slice read races with the append() inside Push() under the
// -race detector. The mutex acquisition here also synchronizes with
// any in-flight handler that emitted an EventPRPushed before its
// CreatePR write landed — assertions placed after waitForEvent on the
// pushed event still observe a coherent snapshot.
func (f *fakeGitClient) Calls() []fakeGitPushCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]fakeGitPushCall, len(f.calls))
	copy(out, f.calls)
	return out
}

// fakeGithubClient records ListPRs / CreatePR invocations and returns
// caller-supplied fixtures. The zero value returns no existing PRs and
// a fabricated CreatePRResult so tests don't have to configure every
// field of every call.
type fakeGithubClient struct {
	mu              sync.Mutex
	listCalls       []string
	createCalls     []github.CreatePRRequest
	listPRs         []github.PRSnapshot
	listErr         error
	createResult    github.CreatePRResult
	createErr       error
	createDefaultOn bool
}

func (f *fakeGithubClient) ListPRs(ctx context.Context, branch string) ([]github.PRSnapshot, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.listCalls = append(f.listCalls, branch)
	return f.listPRs, f.listErr
}

func (f *fakeGithubClient) CreatePR(ctx context.Context, req github.CreatePRRequest) (github.CreatePRResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.createCalls = append(f.createCalls, req)
	if f.createErr != nil {
		return github.CreatePRResult{}, f.createErr
	}
	if f.createDefaultOn && f.createResult.URL == "" {
		return github.CreatePRResult{
			URL:    "https://github.com/owner/repo/pull/42",
			Number: 42,
		}, nil
	}
	return f.createResult, nil
}

// ListCalls returns a snapshot of the branches passed to ListPRs.
// Like Calls() on fakeGitClient, this is the race-safe accessor:
// reading f.listCalls directly from a test goroutine races with the
// append() inside ListPRs() because the auto-opener invokes ListPRs
// from its event-loop goroutine.
func (f *fakeGithubClient) ListCalls() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]string, len(f.listCalls))
	copy(out, f.listCalls)
	return out
}

// CreateCalls returns a snapshot of every CreatePR request recorded
// so far. Race-safe complement to direct f.createCalls access. The
// returned slice is independent of the fake's internal storage so
// the caller can hold it across further opener activity without
// observing torn writes.
func (f *fakeGithubClient) CreateCalls() []github.CreatePRRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]github.CreatePRRequest, len(f.createCalls))
	copy(out, f.createCalls)
	return out
}

// fakeFetcher satisfies NNTPFetcher by returning pre-seeded articles
// keyed by Message-ID. Unknown IDs return an error so callers can
// exercise the "article missing" degradation path.
type fakeFetcher struct {
	mu       sync.Mutex
	articles map[string]protocol.Article
	err      error
}

func (f *fakeFetcher) Fetch(ctx context.Context, messageID string) (protocol.Article, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return protocol.Article{}, f.err
	}
	art, ok := f.articles[messageID]
	if !ok {
		return protocol.Article{}, fmt.Errorf("article not found: %s", messageID)
	}
	return art, nil
}

func (f *fakeFetcher) FetchRecentKnowledge(ctx context.Context, _ string, _ int, _ []string) ([]protocol.Article, error) {
	return nil, nil
}

// SeedArticle installs an article under messageID in a thread-safe
// way. Tests in this file seed articles before starting the opener,
// so direct map writes happen-before the goroutine starts via the
// goroutine-launch synchronization. SeedArticle removes the implicit
// dependency on that ordering: callers can seed at any time without
// reasoning about goroutine timing.
func (f *fakeFetcher) SeedArticle(messageID string, article protocol.Article) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.articles == nil {
		f.articles = make(map[string]protocol.Article)
	}
	f.articles[messageID] = article
}

type fakeTicketFetcher struct {
	mu      sync.Mutex
	tickets map[string]TicketContent
	err     error
}

func (f *fakeTicketFetcher) Fetch(ctx context.Context, ticketID string) (TicketContent, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return TicketContent{}, f.err
	}
	t, ok := f.tickets[ticketID]
	if !ok {
		return TicketContent{}, fmt.Errorf("ticket not found: %s", ticketID)
	}
	return t, nil
}

// SeedTicket installs a ticket under ticketID in a thread-safe way.
// Mirrors fakeFetcher.SeedArticle; same rationale.
func (f *fakeTicketFetcher) SeedTicket(ticketID string, content TicketContent) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.tickets == nil {
		f.tickets = make(map[string]TicketContent)
	}
	f.tickets[ticketID] = content
}

// fakeRunStore provides a minimal in-memory RunStore scoped to
// PRAutoOpener's needs. StageHistory feeds the PR body derivation;
// SetPRState backs the persistPRState path that writes a freshly-
// minted PR number onto the run's RunRecord so PRPollerSink can see
// it on the next tick. Other methods fall through to NoopRunStore
// because the opener does not exercise them.
type fakeRunStore struct {
	NoopRunStore
	mu      sync.Mutex
	history map[string][]StageRecord
	records map[string]RunRecord
	err     error
	// setPRStateErr lets tests force a SetPRState failure so the
	// persistPRState WARN path can be exercised without blocking
	// EventPROpened emission.
	setPRStateErr error
	// prStateWrites captures every SetPRState invocation in order so
	// tests can assert on the persisted PR number + state. Also handy
	// as a call counter.
	prStateWrites []prStateWrite
}

// prStateWrite records the arguments of a single SetPRState call so
// tests can assert on the narrow-setter's payload rather than on a
// full-record Upsert snapshot.
type prStateWrite struct {
	RunID  string
	Number int
	State  string
}

func (f *fakeRunStore) StageHistory(ctx context.Context, runID string) ([]StageRecord, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return nil, f.err
	}
	return f.history[runID], nil
}

func (f *fakeRunStore) Get(_ context.Context, runID string) (RunRecord, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.records == nil {
		return RunRecord{}, ErrRunNotFound
	}
	r, ok := f.records[runID]
	if !ok {
		return RunRecord{}, ErrRunNotFound
	}
	return r, nil
}

// SetPRState mirrors the DoltStore narrow-setter contract for tests:
// it merges number/state into the record's PRState in place while
// leaving every other RunRecord field — crucially MergeCleanupState —
// untouched. Missing runs surface ErrRunNotFound so the persistPRState
// WARN path stays exercisable.
func (f *fakeRunStore) SetPRState(_ context.Context, runID string, number int, state string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.setPRStateErr != nil {
		f.prStateWrites = append(f.prStateWrites, prStateWrite{RunID: runID, Number: number, State: state})
		return f.setPRStateErr
	}
	if f.records == nil {
		return ErrRunNotFound
	}
	r, ok := f.records[runID]
	if !ok {
		return ErrRunNotFound
	}
	r.PRState.PRNumber = number
	if state != "" {
		r.PRState.LastState = state
	}
	r.UpdatedAt = time.Now()
	f.records[runID] = r
	f.prStateWrites = append(f.prStateWrites, prStateWrite{RunID: runID, Number: number, State: state})
	return nil
}

// PRStateWrites returns a snapshot of every SetPRState invocation
// recorded so far. Tests MUST use this getter rather than reading
// f.prStateWrites under a manual store.mu.Lock(): callers that also
// need to inspect f.records belong on the lock-and-read pattern
// (see RecordSnapshot below), but most assertions only care about
// the write log and benefit from a clean copy.
func (f *fakeRunStore) PRStateWrites() []prStateWrite {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]prStateWrite, len(f.prStateWrites))
	copy(out, f.prStateWrites)
	return out
}

// RecordSnapshot returns a copy of the RunRecord stored under runID,
// or the zero value and false if no record is present. Read-side
// counterpart to SeedRecord — both acquire f.mu so tests never have
// to lock the fake's internals manually.
func (f *fakeRunStore) RecordSnapshot(runID string) (RunRecord, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	r, ok := f.records[runID]
	return r, ok
}

// SeedRecord installs (or overwrites) a RunRecord under f.records in
// a thread-safe way. The opener does not write to f.records itself —
// SetPRState mutates an existing record in place — but tests that
// seed records BEFORE starting the opener avoid relying on goroutine-
// launch happens-before by going through this method.
func (f *fakeRunStore) SeedRecord(runID string, record RunRecord) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.records == nil {
		f.records = make(map[string]RunRecord)
	}
	f.records[runID] = record
}

// SeedHistory installs the StageHistory result for runID. Symmetric
// with SeedRecord; same rationale.
func (f *fakeRunStore) SeedHistory(runID string, records []StageRecord) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.history == nil {
		f.history = make(map[string][]StageRecord)
	}
	f.history[runID] = records
}

// setup returns a wired-up opener plus the knobs tests pull to assert
// on downstream behaviour. The test-emit callback pushes events into
// the returned channel so assertions can receive them with a timeout.
func setup(t *testing.T, opts ...PRAutoOpenerOption) (*PRAutoOpener, *Observer, *fakeRunStore, *fakeFetcher, *fakeTicketFetcher, *fakeGitClient, *fakeGithubClient, chan BrokerEvent) {
	t.Helper()
	observer := NewObserver(16)
	store := &fakeRunStore{
		history: make(map[string][]StageRecord),
		records: make(map[string]RunRecord),
	}
	fetcher := &fakeFetcher{articles: make(map[string]protocol.Article)}
	ticketFetcher := &fakeTicketFetcher{tickets: make(map[string]TicketContent)}
	git := &fakeGitClient{}
	gh := &fakeGithubClient{createDefaultOn: true}
	events := make(chan BrokerEvent, 16)
	emit := func(e BrokerEvent) { events <- e }

	opts = append(opts, WithPRAutoOpenerTicketFetcher(ticketFetcher))
	opener, err := NewPRAutoOpener(observer, store, fetcher, git, gh, emit, "honeycomb", opts...)
	require.NoError(t, err)
	return opener, observer, store, fetcher, ticketFetcher, git, gh, events
}

// runOpener starts opener.Run in a goroutine and returns a cancel func
// that both cancels the context and waits for Run to return.
func runOpener(t *testing.T, opener *PRAutoOpener) (context.Context, context.CancelFunc) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	done := make(chan struct{})
	go func() {
		_ = opener.Run(ctx)
		close(done)
	}()
	return ctx, func() {
		cancel()
		<-done
	}
}

// waitForEvent receives one event from ch with a short timeout.
func waitForEvent(t *testing.T, ch <-chan BrokerEvent) BrokerEvent {
	t.Helper()
	select {
	case e := <-ch:
		return e
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for event")
		return BrokerEvent{}
	}
}

// waitForTerminalEvent drains intermediate EventPRPushed signals (the
// "branch is up on the remote, gh pr create is next" hint emitted on
// every push success) and returns the next event — the one whose Type
// most tests in this file actually care about (EventPROpened or
// EventPRCreationFailed).
//
// Tests that explicitly verify the EventPRPushed → EventPROpened
// ordering use waitForEvent twice instead.
func waitForTerminalEvent(t *testing.T, ch <-chan BrokerEvent) BrokerEvent {
	t.Helper()
	for {
		e := waitForEvent(t, ch)
		if e.Type == EventPRPushed {
			continue
		}
		return e
	}
}

func compoundEvent(taskID, ticketID string) BrokerEvent {
	return BrokerEvent{
		Type:      EventStageCompleted,
		TaskID:    taskID,
		TicketID:  ticketID,
		State:     task.StateCompleted,
		Stage:     protocol.StageCompound,
		ExitCode:  0,
		Timestamp: time.Now(),
	}
}

func TestNewPRAutoOpener_Validation(t *testing.T) {
	// Each sub-test constructs a fresh valid arg bundle and nulls one
	// field. Using a slot index rather than a reflective mutate avoids
	// the panic-on-typed-nil trap (casting interface(nil) back to a
	// concrete interface type via type assertion panics).
	validArgs := func() (*Observer, RunStore, NNTPFetcher, PRAutoOpenerGitClient, PRAutoOpenerGithubClient, func(BrokerEvent), string) {
		return NewObserver(1),
			&fakeRunStore{},
			&fakeFetcher{},
			&fakeGitClient{},
			&fakeGithubClient{},
			func(BrokerEvent) {},
			"honeycomb"
	}

	t.Run("nil observer", func(t *testing.T) {
		_, s, f, g, gh, em, r := validArgs()
		_, err := NewPRAutoOpener(nil, s, f, g, gh, em, r)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "observer")
	})
	t.Run("nil store", func(t *testing.T) {
		o, _, f, g, gh, em, r := validArgs()
		_, err := NewPRAutoOpener(o, nil, f, g, gh, em, r)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "store")
	})
	t.Run("nil fetcher", func(t *testing.T) {
		o, s, _, g, gh, em, r := validArgs()
		_, err := NewPRAutoOpener(o, s, nil, g, gh, em, r)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "fetcher")
	})
	t.Run("nil git", func(t *testing.T) {
		o, s, f, _, gh, em, r := validArgs()
		_, err := NewPRAutoOpener(o, s, f, nil, gh, em, r)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "git")
	})
	t.Run("nil gh", func(t *testing.T) {
		o, s, f, g, _, em, r := validArgs()
		_, err := NewPRAutoOpener(o, s, f, g, nil, em, r)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "github")
	})
	t.Run("nil emit", func(t *testing.T) {
		o, s, f, g, gh, _, r := validArgs()
		_, err := NewPRAutoOpener(o, s, f, g, gh, nil, r)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "emit")
	})
	t.Run("empty repo", func(t *testing.T) {
		o, s, f, g, gh, em, _ := validArgs()
		_, err := NewPRAutoOpener(o, s, f, g, gh, em, "   ")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "repo")
	})
}

func TestPRAutoOpener_OpensPROnCompoundSuccess(t *testing.T) {
	opener, observer, store, fetcher, ticketFetcher, git, gh, events := setup(t,
		WithPRAutoOpenerBase("main"),
		WithPRAutoOpenerTicketURLPrefix("https://github.com/owner/repo/issues/"),
	)

	// Seed implement + review articles so the opener has real content
	// to build a title and body from.
	const runID = "run-abc123"
	const implMsgID = "<impl@honeycomb.local>"
	const reviewMsgID = "<review@honeycomb.local>"
	fetcher.SeedArticle(implMsgID, protocol.Article{
		Body: "## Summary\n\nAdd foo widget to the bar subsystem.\n\n## Decisions\n\nNone.\n",
	})
	fetcher.SeedArticle(reviewMsgID, protocol.Article{
		Body: "## Review\n\nVERDICT: PASS\n\nCode looks good.\n",
	})
	store.SeedHistory(runID, []StageRecord{
		// Newest-first as StageHistory promises.
		{RunID: runID, Stage: protocol.StageCompound, ExitCode: 0, ResultMessageID: "<compound@honeycomb.local>"},
		{RunID: runID, Stage: protocol.StageReview, ExitCode: 0, ResultMessageID: reviewMsgID},
		{RunID: runID, Stage: protocol.StageImplement, ExitCode: 0, ResultMessageID: implMsgID},
	})
	ticketFetcher.SeedTicket("hc-42", TicketContent{Title: "Support foo widgets"})

	_, cancel := runOpener(t, opener)
	defer cancel()

	observer.ch <- compoundEvent(runID, "hc-42")

	// EventPRPushed must arrive FIRST — emitted right after Push
	// succeeds, before the gh pr create round-trip starts. Carries the
	// branch (so TUI can render "branch pushed: honeycomb/run-abc123")
	// but no PR coordinates yet.
	pushed := waitForEvent(t, events)
	assert.Equal(t, EventPRPushed, pushed.Type, "EventPRPushed must precede EventPROpened on the success path")
	assert.Equal(t, runID, pushed.TaskID)
	assert.Equal(t, runID, pushed.RunID, "EventPRPushed must mirror TaskID into RunID for run-scoped TUI filters")
	assert.Equal(t, "hc-42", pushed.TicketID)
	assert.Equal(t, "honeycomb/"+runID, pushed.Branch)
	assert.Zero(t, pushed.PRNumber, "PRNumber must be zero on EventPRPushed — no PR exists yet")
	assert.Empty(t, pushed.PRURL, "PRURL must be empty on EventPRPushed — no PR exists yet")

	// EventPROpened follows once gh pr create returns the PR coordinates.
	e := waitForEvent(t, events)
	assert.Equal(t, EventPROpened, e.Type)
	assert.Equal(t, runID, e.TaskID)
	assert.Equal(t, runID, e.RunID, "EventPROpened must mirror TaskID into RunID for run-scoped TUI filters")
	assert.Equal(t, "hc-42", e.TicketID)
	assert.Equal(t, "honeycomb/"+runID, e.Branch, "EventPROpened must carry the branch alongside PR coordinates")
	assert.Equal(t, 42, e.PRNumber)
	assert.Equal(t, "https://github.com/owner/repo/pull/42", e.PRURL)

	// Git push was invoked on the run's branch with upstream flag.
	gitCalls := git.Calls()
	require.Len(t, gitCalls, 1)
	assert.Equal(t, "honeycomb/"+runID, gitCalls[0].Branch)
	assert.Equal(t, "origin", gitCalls[0].Remote)
	assert.True(t, gitCalls[0].SetUpstream)

	// ListPRs ran first (idempotency check).
	listCalls := gh.ListCalls()
	require.Len(t, listCalls, 1)
	assert.Equal(t, "honeycomb/"+runID, listCalls[0])

	// CreatePR received a sensible title/body.
	createCalls := gh.CreateCalls()
	require.Len(t, createCalls, 1)
	create := createCalls[0]
	assert.Equal(t, "honeycomb/"+runID, create.Head)
	assert.Equal(t, "main", create.Base)
	assert.Equal(t, "hc-42: Support foo widgets", create.Title)
	assert.Contains(t, create.Body, "## Summary")
	assert.Contains(t, create.Body, "Add foo widget to the bar subsystem")
	assert.Contains(t, create.Body, "## Review")
	assert.Contains(t, create.Body, "VERDICT: PASS")
	assert.Contains(t, create.Body, "Closes https://github.com/owner/repo/issues/hc-42")
}

// TestPRAutoOpener_PersistsPRStateOnSuccess pins the GitHub rate-limit
// remediation: when CreatePR returns a fresh PR, the opener MUST
// persist the new PR number and a baseline "open" LastState onto the
// run's RunRecord BEFORE EventPROpened fires. Without this write,
// PRPollerSink.ActiveRuns (which now gates on PRNumber > 0) would
// never include the run in its poll set, and the OPEN → MERGED
// transition would never be observed — the exact dead-on-arrival
// scenario the feature tries to avoid.
//
// The test seeds the store with an existing RunRecord and asserts
// (a) exactly one SetPRState ran, (b) it carried the PR number from
// CreatePRResult, and (c) the baseline LastState was "open". Fields
// other than PRState must round-trip unchanged — the narrow setter
// must NOT clobber CurrentStageResultID, CurrentGateResultID, or any
// other in-flight broker write.
func TestPRAutoOpener_PersistsPRStateOnSuccess(t *testing.T) {
	opener, observer, store, _, _, _, _, events := setup(t)

	const runID = "run-persist"
	store.SeedRecord(runID, RunRecord{
		RunID:                runID,
		TicketID:             "hc-persist",
		State:                task.StateCompleted,
		Stage:                protocol.StageCompound,
		CurrentStageResultID: "<stage@local>",
		CurrentGateResultID:  "<gate@local>",
	})

	_, cancel := runOpener(t, opener)
	defer cancel()

	observer.ch <- compoundEvent(runID, "hc-persist")
	// Skip the intermediate EventPRPushed (asserted in
	// TestPRAutoOpener_OpensPROnCompoundSuccess) — this test cares
	// about the persistence shape on EventPROpened.
	e := waitForTerminalEvent(t, events)
	require.Equal(t, EventPROpened, e.Type)

	writes := store.PRStateWrites()
	require.Len(t, writes, 1, "exactly one SetPRState must run on the success path")
	write := writes[0]
	assert.Equal(t, runID, write.RunID)
	assert.Equal(t, 42, write.Number,
		"persisted PRNumber must match CreatePRResult.Number")
	assert.Equal(t, "open", write.State,
		"persisted LastState must be the baseline 'open' so the poller's translator "+
			"produces no redundant EventPROpened on the next tick")
	// Narrow-setter discipline: the rest of the RunRecord — stage
	// result-IDs, ticket ID, stage, state — must round-trip unchanged.
	// The fake applies SetPRState in place without touching anything
	// else; the assertions below verify that property from the stored
	// record rather than from the write-log payload.
	got, ok := store.RecordSnapshot(runID)
	require.True(t, ok, "record must still be present after SetPRState")
	assert.Equal(t, 42, got.PRState.PRNumber)
	assert.Equal(t, "open", got.PRState.LastState)
	assert.Equal(t, "hc-persist", got.TicketID)
	assert.Equal(t, protocol.StageCompound, got.Stage)
	assert.Equal(t, "<stage@local>", got.CurrentStageResultID)
	assert.Equal(t, "<gate@local>", got.CurrentGateResultID)
}

// TestPRAutoOpener_PersistsPRStateOnExistingPR mirrors the happy-path
// persistence test for the idempotency branch: when ListPRs finds a
// prior PR for the same branch (e.g. a crashed run reopened in a
// previous process lifetime), the re-emit path must ALSO persist the
// PR number. Otherwise a resume-from-crash leaves the RunRecord's
// PRNumber at zero and the poller gating excludes the run forever.
func TestPRAutoOpener_PersistsPRStateOnExistingPR(t *testing.T) {
	opener, observer, store, _, _, _, gh, events := setup(t)
	gh.listPRs = []github.PRSnapshot{
		{
			Number:    77,
			State:     github.PRStateOpen,
			URL:       "https://github.com/owner/repo/pull/77",
			CreatedAt: time.Now(),
		},
	}

	const runID = "run-existing-persist"
	store.SeedRecord(runID, RunRecord{
		RunID:    runID,
		TicketID: "hc-existing",
		State:    task.StateCompleted,
	})

	_, cancel := runOpener(t, opener)
	defer cancel()

	observer.ch <- compoundEvent(runID, "hc-existing")
	e := waitForEvent(t, events)
	require.Equal(t, EventPROpened, e.Type)
	require.Equal(t, 77, e.PRNumber)

	writes := store.PRStateWrites()
	require.Len(t, writes, 1,
		"re-emitting an existing PR must still persist the PR number on the RunRecord")
	assert.Equal(t, 77, writes[0].Number)
	assert.Equal(t, "open", writes[0].State)
}

// TestPRAutoOpener_ExistingMergedPRDoesNotDowngradeState pins the
// correctness bug surfaced by the prior review: ListPRs uses
// `gh pr list --state all` (see internal/ticket/github/client.go and
// its test TestListPRs), so on a compound rerun after the PR has
// already been merged, the existing-PR path receives a PRSnapshot with
// State == PRStateMerged. Writing "open" into RunRecord.PRState.LastState
// in that case would regress the persisted terminal state and re-admit
// the run to PRPollerSink's cleanup-cohort gate
// (prpoller.go: runs with LastState == "merged" are skipped), causing
// merge-cleanup work to fire a second time for an already-settled run.
//
// Expectations:
//   - SetPRState runs exactly once (mirrors the open-PR test).
//   - The persisted LastState is "merged" — verbatim from the snapshot,
//     NOT "open".
//   - PRNumber still lands on the record so the poller's PRNumber>0
//     gate does not spuriously drop the run.
//   - EventPROpened is still emitted (no regression on event shape —
//     the re-emit contract is pre-existing and not in scope).
func TestPRAutoOpener_ExistingMergedPRDoesNotDowngradeState(t *testing.T) {
	opener, observer, store, _, _, _, gh, events := setup(t)
	gh.listPRs = []github.PRSnapshot{
		{
			Number:    99,
			State:     github.PRStateMerged,
			URL:       "https://github.com/owner/repo/pull/99",
			CreatedAt: time.Now().Add(-time.Hour),
			MergedAt:  time.Now().Add(-30 * time.Minute),
			Merged:    true,
		},
	}

	const runID = "run-existing-merged"
	store.SeedRecord(runID, RunRecord{
		RunID:    runID,
		TicketID: "hc-merged",
		State:    task.StateCompleted,
	})

	_, cancel := runOpener(t, opener)
	defer cancel()

	observer.ch <- compoundEvent(runID, "hc-merged")
	e := waitForEvent(t, events)
	require.Equal(t, EventPROpened, e.Type)
	require.Equal(t, 99, e.PRNumber)

	writes := store.PRStateWrites()
	require.Len(t, writes, 1)
	write := writes[0]
	assert.Equal(t, 99, write.Number,
		"PRNumber must still land so PRPollerSink.ActiveRuns includes the run")
	assert.Equal(t, "merged", write.State,
		"LastState must reflect the snapshot's merged state — "+
			"overwriting with 'open' would re-admit the run to the "+
			"cleanup-cohort poll gate and retrigger merge cleanup")
}

// TestPRAutoOpener_ExistingClosedPRDoesNotDowngradeState covers the
// symmetric closed-without-merge case. A closed PR (abandoned before
// merge) is also a terminal state; downgrading it to "open" would make
// the poller treat the run as pollable and re-emit transition events
// for a lifecycle that had already ended. Same shape as the merged
// test — the distinction is just the PRState value we pass through.
func TestPRAutoOpener_ExistingClosedPRDoesNotDowngradeState(t *testing.T) {
	opener, observer, store, _, _, _, gh, events := setup(t)
	gh.listPRs = []github.PRSnapshot{
		{
			Number:    101,
			State:     github.PRStateClosed,
			URL:       "https://github.com/owner/repo/pull/101",
			CreatedAt: time.Now().Add(-2 * time.Hour),
			ClosedAt:  time.Now().Add(-time.Hour),
		},
	}

	const runID = "run-existing-closed"
	store.SeedRecord(runID, RunRecord{
		RunID:    runID,
		TicketID: "hc-closed",
		State:    task.StateCompleted,
	})

	_, cancel := runOpener(t, opener)
	defer cancel()

	observer.ch <- compoundEvent(runID, "hc-closed")
	e := waitForEvent(t, events)
	require.Equal(t, EventPROpened, e.Type)
	require.Equal(t, 101, e.PRNumber)

	writes := store.PRStateWrites()
	require.Len(t, writes, 1)
	assert.Equal(t, "closed", writes[0].State,
		"closed-without-merge is a terminal state; must not be downgraded to 'open'")
}

// TestPRAutoOpener_PersistPRStatePreservesMergeCleanupState pins the
// state-clobber race the prior review flagged: persistPRState used to
// do a Get→Upsert on the full RunRecord, so a MergeCleanupState value
// already written to the row was pulled into memory at Get time and
// then written back verbatim at Upsert time. If the MergeCleanupAgent
// advanced the column between those two calls, its progress would be
// regressed — phase 1 (ticket_closed) would reappear after the agent
// had moved on to phase 2 (knowledge_persisted), causing the agent to
// redo completed cleanup work.
//
// The fix is the narrow setter: SetPRState only UPDATEs the pr_state
// and updated_at columns, never reads merge_cleanup_state, and never
// writes merge_cleanup_state. The test verifies the fake applies that
// discipline and — by extension — the prod DoltStore SetPRState
// signature honours the same contract: we seed a non-zero
// MergeCleanupState alongside a zero PRState, run the opener's
// persist path, and assert the pre-seeded cleanup state survives
// untouched.
//
// This is the exact scenario the correctness review called out —
// without the narrow setter, the opener would stomp on an in-flight
// MergeCleanupAgent advance and retrigger finished cleanup phases.
func TestPRAutoOpener_PersistPRStatePreservesMergeCleanupState(t *testing.T) {
	opener, observer, store, _, _, _, _, events := setup(t)

	const runID = "run-cleanup-preserve"
	// Seed the record with a cleanup-agent write that landed first.
	// Phase 1 (ticket_closed) is the most common real-world scenario:
	// the agent finished closing the ticket and wrote the marker, then
	// the PRAutoOpener sees the compound-completed event for a run that
	// had already progressed into cleanup (e.g. the compound stage
	// re-emitted after a broker restart).
	store.SeedRecord(runID, RunRecord{
		RunID:             runID,
		TicketID:          "hc-cleanup-preserve",
		State:             task.StateCompleted,
		Stage:             protocol.StageCompound,
		MergeCleanupState: CleanupStateTicketClosed,
	})

	_, cancel := runOpener(t, opener)
	defer cancel()

	observer.ch <- compoundEvent(runID, "hc-cleanup-preserve")
	// Skip the intermediate EventPRPushed — this test pins the
	// merge-cleanup-state preservation property on EventPROpened.
	e := waitForTerminalEvent(t, events)
	require.Equal(t, EventPROpened, e.Type)

	require.Len(t, store.PRStateWrites(), 1, "SetPRState must run exactly once on the success path")
	got, ok := store.RecordSnapshot(runID)
	require.True(t, ok, "record must still be present after SetPRState")
	assert.Equal(t, 42, got.PRState.PRNumber, "PRNumber must land")
	assert.Equal(t, "open", got.PRState.LastState, "LastState must land as 'open'")
	// The load-bearing assertion: MergeCleanupState must NOT be
	// regressed. The narrow setter doesn't touch the column, so the
	// seeded CleanupStateTicketClosed survives the opener's write. A
	// Get-then-Upsert implementation would pull the "ticket_closed"
	// value into memory at Get time and write it back at Upsert time;
	// in a real run a concurrent SetMergeCleanupState advancing to
	// "knowledge_persisted" would then be clobbered by that stale
	// write. This test pins the property that makes the clobber
	// impossible: the setter simply does not write the column.
	assert.Equal(t, CleanupStateTicketClosed, got.MergeCleanupState,
		"persistPRState must not touch MergeCleanupState — doing so "+
			"would clobber any concurrent MergeCleanupAgent advance")
}

// TestPRAutoOpener_PersistFailureStillEmitsSuccess pins the documented
// Risk from the plan: if SetPRState fails, the PR is already open on
// GitHub so we MUST still fire EventPROpened; the operator sees a
// WARN log about the state-persistence failure and can reconcile
// manually. The inverse (swallowing the success event because the
// local store hiccuped) would leave the TUI showing "PR pending"
// forever for a PR that is actually open.
func TestPRAutoOpener_PersistFailureStillEmitsSuccess(t *testing.T) {
	opener, observer, store, _, _, _, _, events := setup(t)
	store.setPRStateErr = errors.New("dolt transient write conflict")
	store.SeedRecord("run-store-fail", RunRecord{RunID: "run-store-fail"})

	_, cancel := runOpener(t, opener)
	defer cancel()

	observer.ch <- compoundEvent("run-store-fail", "hc-store-fail")

	// Skip the intermediate EventPRPushed; this test pins the
	// "persist failure must not block EventPROpened" guarantee.
	e := waitForTerminalEvent(t, events)
	assert.Equal(t, EventPROpened, e.Type,
		"store SetPRState failure must not block EventPROpened — the PR is already open on GitHub")
	assert.Equal(t, 42, e.PRNumber)
}

func TestPRAutoOpener_IgnoresIrrelevantEvents(t *testing.T) {
	opener, observer, _, _, _, git, gh, events := setup(t)

	_, cancel := runOpener(t, opener)
	defer cancel()

	// Wrong type
	observer.ch <- BrokerEvent{Type: EventStageStarted, Stage: protocol.StageCompound, ExitCode: 0, TaskID: "run-x"}
	// Wrong stage
	observer.ch <- BrokerEvent{Type: EventStageCompleted, Stage: protocol.StageReview, ExitCode: 0, TaskID: "run-y"}
	// Non-zero exit code
	observer.ch <- BrokerEvent{Type: EventStageCompleted, Stage: protocol.StageCompound, ExitCode: 1, TaskID: "run-z"}
	// Empty TaskID
	observer.ch <- BrokerEvent{Type: EventStageCompleted, Stage: protocol.StageCompound, ExitCode: 0, TaskID: ""}

	// Give the opener a moment to process.
	select {
	case e := <-events:
		t.Fatalf("expected no events, got %v", e.Type)
	case <-time.After(250 * time.Millisecond):
	}

	assert.Empty(t, git.Calls(), "push must not run for irrelevant events")
	assert.Empty(t, gh.CreateCalls(), "create must not run for irrelevant events")
}

func TestPRAutoOpener_SkipsDuplicateRunID(t *testing.T) {
	opener, observer, _, _, _, git, gh, events := setup(t)
	_, cancel := runOpener(t, opener)
	defer cancel()

	observer.ch <- compoundEvent("run-dup", "hc-dup")
	// First completion emits EventPRPushed then EventPROpened. Drain
	// both so the no-event-on-duplicate assertion below sees a clean
	// channel.
	pushed := waitForEvent(t, events)
	require.Equal(t, EventPRPushed, pushed.Type, "first completion must emit EventPRPushed before EventPROpened")
	opened := waitForEvent(t, events)
	require.Equal(t, EventPROpened, opened.Type, "first completion must open the PR")

	// Second completion for the same run must be skipped on the
	// fast-path without touching git or gh.
	observer.ch <- compoundEvent("run-dup", "hc-dup")
	select {
	case e := <-events:
		t.Fatalf("expected no second event, got %v", e.Type)
	case <-time.After(250 * time.Millisecond):
	}
	assert.Len(t, git.Calls(), 1, "second completion must not push again")
	assert.Len(t, gh.CreateCalls(), 1, "second completion must not create again")
}

func TestPRAutoOpener_IdempotentWithExistingPR(t *testing.T) {
	opener, observer, _, _, _, git, gh, events := setup(t)
	gh.listPRs = []github.PRSnapshot{
		{Number: 7, URL: "https://github.com/owner/repo/pull/7", CreatedAt: time.Now().Add(-time.Hour)},
		{Number: 11, URL: "https://github.com/owner/repo/pull/11", CreatedAt: time.Now()},
	}

	_, cancel := runOpener(t, opener)
	defer cancel()

	observer.ch <- compoundEvent("run-existing", "hc-exists")

	e := waitForEvent(t, events)
	assert.Equal(t, EventPROpened, e.Type)
	// Newest PR wins the re-emit.
	assert.Equal(t, 11, e.PRNumber)
	assert.Equal(t, "https://github.com/owner/repo/pull/11", e.PRURL)

	assert.Empty(t, git.Calls(), "push must not run when a PR already exists")
	assert.Empty(t, gh.CreateCalls(), "create must not run when a PR already exists")
}

func TestPRAutoOpener_PushFailureEmitsCreationFailed(t *testing.T) {
	opener, observer, _, _, _, git, gh, events := setup(t)
	git.pushErr = errors.New("auth failed")

	_, cancel := runOpener(t, opener)
	defer cancel()

	observer.ch <- compoundEvent("run-push-fail", "hc-fail")

	e := waitForEvent(t, events)
	assert.Equal(t, EventPRCreationFailed, e.Type)
	assert.Equal(t, "run-push-fail", e.TaskID)
	assert.Equal(t, "run-push-fail", e.RunID, "EventPRCreationFailed must mirror TaskID into RunID for run-scoped TUI filters")
	assert.Contains(t, e.PRFailureReason, "push")
	assert.Contains(t, e.PRFailureReason, "auth failed")
	assert.Empty(t, e.PRURL, "PRURL must stay empty on failures — reason belongs in PRFailureReason")

	assert.Empty(t, gh.CreateCalls(), "create must not run when push fails")
}

func TestPRAutoOpener_CreateFailureEmitsCreationFailed(t *testing.T) {
	opener, observer, _, _, _, _, gh, events := setup(t)
	gh.createErr = errors.New("gh exit 1: already merged")

	_, cancel := runOpener(t, opener)
	defer cancel()

	observer.ch <- compoundEvent("run-create-fail", "hc-f2")

	// Push succeeded so EventPRPushed fires first; the create failure
	// then surfaces as EventPRCreationFailed. Skip the intermediate.
	e := waitForTerminalEvent(t, events)
	assert.Equal(t, EventPRCreationFailed, e.Type)
	assert.Equal(t, "run-create-fail", e.TaskID)
	assert.Equal(t, "run-create-fail", e.RunID, "EventPRCreationFailed must mirror TaskID into RunID for run-scoped TUI filters")
	assert.Equal(t, "honeycomb/run-create-fail", e.Branch,
		"create-failure event must carry the branch so observers can render the failed push target")
	assert.Contains(t, e.PRFailureReason, "create")
	assert.Contains(t, e.PRFailureReason, "already merged",
		"underlying gh error must surface in the failure reason so operators can diagnose")
	assert.Empty(t, e.PRURL, "PRURL must stay empty on failures")
}

func TestPRAutoOpener_ListPRsErrorFallsThroughToCreate(t *testing.T) {
	opener, observer, _, _, _, git, gh, events := setup(t)
	gh.listErr = errors.New("transient api 500")

	_, cancel := runOpener(t, opener)
	defer cancel()

	observer.ch <- compoundEvent("run-list-err", "hc-le")
	// Push then create both succeed, so EventPRPushed fires first then
	// EventPROpened — same shape as the happy path. Skip the
	// intermediate; the property under test is "ListPRs error doesn't
	// block PR creation", not the event sequence.
	e := waitForTerminalEvent(t, events)
	assert.Equal(t, EventPROpened, e.Type,
		"transient ListPRs failure must not block PR creation")

	assert.Len(t, git.Calls(), 1)
	assert.Len(t, gh.CreateCalls(), 1)
}

func TestPRAutoOpener_MissingStageArticlesFallsBackToMinimalBody(t *testing.T) {
	opener, observer, store, _, _, _, gh, events := setup(t)
	// No implement/review records — StageHistory returns an empty slice.
	store.SeedHistory("run-bare", []StageRecord{})

	_, cancel := runOpener(t, opener)
	defer cancel()

	observer.ch <- compoundEvent("run-bare", "hc-bare")
	// Drain to the terminal event so CreatePR has finished writing its
	// args before the assertions below read them. waitForEvent alone
	// might return on EventPRPushed (emitted before CreatePR runs),
	// which would race the createCalls read against the still-running
	// CreatePR call.
	_ = waitForTerminalEvent(t, events)

	createCalls := gh.CreateCalls()
	require.Len(t, createCalls, 1)
	create := createCalls[0]
	// Title should still reference the ticket.
	assert.Contains(t, create.Title, "hc-bare")
	// Body should still have a Summary section (the fallback text).
	assert.Contains(t, create.Body, "## Summary")
	assert.Contains(t, create.Body, "honeycomb/run-bare")
}

func TestPRAutoOpener_StopsOnContextCancel(t *testing.T) {
	opener, _, _, _, _, _, _, _ := setup(t)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- opener.Run(ctx) }()

	cancel()

	select {
	case err := <-done:
		assert.ErrorIs(t, err, context.Canceled)
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return after context cancel")
	}
}

func TestBuildPRContent(t *testing.T) {
	tests := []struct {
		name            string
		ticketID        string
		ticketTitle     string
		urlPrefix       string
		branch          string
		implBodies      []string
		reviewBody      string
		wantTitle       []string       // substrings that must appear in the title
		wantTitleCounts map[string]int // expected exact counts of substrings in the title
		wantBody        []string
		absentFromTitle []string // substrings that must NOT appear in the title
		absentFromBody  []string
		wantCloses      bool
		wantTicketBare  bool
	}{
		{
			name:        "extracts Summary section and title from ticket",
			ticketID:    "hc-1",
			ticketTitle: "Support foo widgets",
			urlPrefix:   "https://github.com/owner/repo/issues/",
			branch:      "honeycomb/run-1",
			implBodies:  []string{"Some preamble.\n\n## Summary\n\nAdd widget support\n\n## Files\n\n- a.go\n"},
			reviewBody:  "## Review\nGood.\n",
			wantTitle:   []string{"hc-1", "Support foo widgets"},
			wantBody:    []string{"## Summary", "Add widget support", "## Review", "Good.", "Closes https://github.com/owner/repo/issues/hc-1"},
			wantCloses:  true,
		},
		{
			// The fetched ticket title is authoritative metadata from
			// the upstream tracker. deriveTitle MUST pass it through
			// verbatim (modulo surrounding whitespace) — stripping
			// pipeline-internal markers like "Re:" or "Address feedback"
			// here would corrupt legitimate ticket titles that happen to
			// begin with those words. Sanitization is reserved for the
			// prose-fallback path (see the "prose fallback strips ..."
			// cases below).
			name:        "preserves authoritative fetched ticket title verbatim",
			ticketID:    "hc-1",
			ticketTitle: "Re: Address feedback: support foo widgets",
			implBodies:  []string{"..."},
			wantTitle:   []string{"hc-1: Re: Address feedback: support foo widgets"},
		},
		{
			// A second authoritative-title case: a ticket title that
			// starts with a marker word as a substring ("Refactor" begins
			// with "Re") should not be touched. Pins that the verbatim
			// pass-through holds for normal English titles too.
			name:        "preserves ticket title that begins with marker substring",
			ticketID:    "hc-1b",
			ticketTitle: "Refactor PR opener body builder",
			implBodies:  []string{"..."},
			wantTitle:   []string{"hc-1b: Refactor PR opener body builder"},
		},
		{
			// Prose-fallback sanitization MUST strip the "Address
			// feedback for <topic>" iteration marker and the joiner
			// "for ". Regression guard for a previously-dead branch
			// where TrimSpace ran before the joiner check, leaving "for"
			// on the front of the title. Companion cases below exercise
			// the "by " and "on " joiners.
			name:       "prose fallback strips Address feedback for <topic>",
			ticketID:   "hc-7",
			implBodies: []string{"Address feedback for caching layer\n"},
			wantTitle:  []string{"hc-7: caching layer"},
			absentFromTitle: []string{
				"Address feedback",
				"for caching", // joiner must be stripped, not retained
			},
		},
		{
			name:       "prose fallback strips Address feedback by <author>",
			ticketID:   "hc-8",
			implBodies: []string{"Address feedback by reviewer-bot\n"},
			wantTitle:  []string{"hc-8: reviewer-bot"},
			absentFromTitle: []string{
				"Address feedback",
				"by reviewer-bot",
			},
		},
		{
			name:       "prose fallback strips Address feedback on <topic>",
			ticketID:   "hc-9",
			implBodies: []string{"Address feedback on retry semantics\n"},
			wantTitle:  []string{"hc-9: retry semantics"},
			absentFromTitle: []string{
				"Address feedback",
				"on retry",
			},
		},
		{
			// Colon joiner variant: "Address feedback: <topic>".
			name:       "prose fallback strips Address feedback colon form",
			ticketID:   "hc-10",
			implBodies: []string{"Re: Address feedback: support foo widgets\n"},
			wantTitle:  []string{"hc-10: support foo widgets"},
			absentFromTitle: []string{
				"Re:",
				"Address feedback",
			},
		},
		{
			name:        "aggregates multiple iteration summaries",
			ticketID:    "hc-2",
			ticketTitle: "Fix bug",
			implBodies: []string{
				"## Summary\nFinal fix\n",
				"## Summary\nInitial attempt\n",
			},
			wantBody: []string{"## Summary", "Final fix", "## Iteration history", "- Final fix", "- Initial attempt"},
		},
		{
			name:           "no ticket url prefix uses bare Ticket: line",
			ticketID:       "hc-3",
			ticketTitle:    "Do thing",
			branch:         "honeycomb/run-3",
			implBodies:     []string{"## Summary\n\nDo thing\n"},
			wantTitle:      []string{"hc-3", "Do thing"},
			wantBody:       []string{"Ticket: hc-3"},
			absentFromBody: []string{"Closes"},
			wantTicketBare: true,
		},
		{
			// Regression guard: when the ticket fetch fails (no
			// ticketTitle), the fallback path MUST keep the ticket ID
			// prefix on the title so reviewers can still grep PRs by
			// ticket. A prior implementation stripped the prefix here
			// and produced bare prose titles — this case pins it back.
			name:       "ticket fetch failure keeps ticket ID prefix on prose fallback",
			ticketID:   "hc-4",
			implBodies: []string{"Implementing feature X\n"},
			wantTitle:  []string{"hc-4: Implementing feature X"},
		},
		{
			// Companion case: when the prose already begins with the
			// ticket ID, deriveTitle must reuse it rather than prepend
			// a second copy ("hc-6: hc-6: ..." is the bug to avoid).
			// wantTitleCounts pins the prefix to exactly one occurrence
			// so a future regression that prepends unconditionally would
			// fail this case rather than silently double the ID.
			name:            "ticket fetch failure does not double-prefix when prose already has ticket ID",
			ticketID:        "hc-6",
			implBodies:      []string{"hc-6: Implementing feature Y\n"},
			wantTitle:       []string{"hc-6: Implementing feature Y"},
			wantTitleCounts: map[string]int{"hc-6:": 1},
		},
		{
			name:       "long review body is truncated",
			ticketID:   "hc-5",
			branch:     "honeycomb/run-5",
			implBodies: []string{"## Summary\nshort\n"},
			reviewBody: "## Review\n" + strings.Repeat("x", 5000),
			wantBody:   []string{"## Review", "…"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			title, body := buildPRContent(tt.ticketID, tt.ticketTitle, tt.urlPrefix, tt.branch, tt.implBodies, tt.reviewBody)
			for _, want := range tt.wantTitle {
				assert.Contains(t, title, want, "title missing %q", want)
			}
			for sub, want := range tt.wantTitleCounts {
				assert.Equal(t, want, strings.Count(title, sub),
					"title must contain %q exactly %d time(s); got %q", sub, want, title)
			}
			for _, absent := range tt.absentFromTitle {
				assert.NotContains(t, title, absent, "title must not contain %q", absent)
			}
			for _, want := range tt.wantBody {
				assert.Contains(t, body, want, "body missing %q", want)
			}
			for _, absent := range tt.absentFromBody {
				assert.NotContains(t, body, absent, "body must not contain %q", absent)
			}
			assert.LessOrEqual(t, utf8.RuneCountInString(title), 72, "title must fit in 72 chars")
		})
	}
}

func TestExtractSection(t *testing.T) {
	md := `## Summary

Line one.
Line two.

## Next

Other content.
`
	got := extractSection(md, "Summary")
	assert.Equal(t, "Line one.\nLine two.", got)

	// Case-insensitive heading match.
	assert.Equal(t, "Line one.\nLine two.", extractSection(md, "summary"))

	// Trailing colon in heading is accepted.
	mdColon := "## Summary:\nX\n"
	assert.Equal(t, "X", extractSection(mdColon, "Summary"))

	// Missing section returns empty.
	assert.Empty(t, extractSection(md, "Nonexistent"))
}

func TestFirstProseLine_SkipsHeadingsAndBullets(t *testing.T) {
	md := "# Title\n\n## Subtitle\n\n- bullet\n* bullet 2\n| a | b |\n\nFirst real line.\nSecond.\n"
	assert.Equal(t, "First real line.", firstProseLine(md))
}

// TestPRAutoOpener_RetriesAfterTransientFailure pins the Copilot nit
// on dedup: the pre-fix code marked the runID as processed BEFORE
// attempting push/create, so a transient failure (push auth blip, gh
// rate-limit) would prevent any future retry within the process
// lifetime. Fix: mark up front for concurrent-call protection, but
// clear the entry on any failure path via deferred cleanup. A second
// completion event for the same run then re-runs through the full
// flow and can recover.
func TestPRAutoOpener_RetriesAfterTransientFailure(t *testing.T) {
	opener, observer, _, _, _, git, gh, events := setup(t)
	git.pushErr = errors.New("transient auth failure")

	_, cancel := runOpener(t, opener)
	defer cancel()

	// First completion: push fails, opener emits EventPRCreationFailed
	// and clears the dedup entry so retries are possible.
	observer.ch <- compoundEvent("run-retry", "hc-retry")
	e := waitForEvent(t, events)
	require.Equal(t, EventPRCreationFailed, e.Type, "first attempt must emit failure")
	require.Len(t, git.Calls(), 1, "first attempt must call push once")

	// Simulate the transient failure clearing. pushErr is read under
	// the fake's mutex on every Push call, so write it under the same
	// mutex from the test side to avoid a clear-vs-read race with any
	// in-flight Push from a residual goroutine.
	git.mu.Lock()
	git.pushErr = nil
	git.mu.Unlock()

	// Second completion for the same run: must retry rather than
	// short-circuit on the dedup entry. The pre-fix code left the
	// run in opened[] after failure, so this second event would have
	// been silently skipped.
	observer.ch <- compoundEvent("run-retry", "hc-retry")
	// Push now succeeds, so EventPRPushed fires first then
	// EventPROpened. Skip the intermediate.
	e = waitForTerminalEvent(t, events)
	assert.Equal(t, EventPROpened, e.Type,
		"retry after transient failure must produce EventPROpened, not be silently skipped")
	assert.Equal(t, 2, len(git.Calls()),
		"retry must call push a second time")
	assert.Equal(t, 1, len(gh.CreateCalls()),
		"retry must call CreatePR (only fires on the successful attempt)")
}

// TestPRAutoOpener_SuccessBlocksDuplicate confirms the complement of the
// retry case: once a run has successfully opened (or re-emitted for an
// existing PR), the dedup entry stays in place so a re-emitted event
// doesn't trigger another push/create round-trip. This is the
// TestPRAutoOpener_SkipsDuplicateRunID contract, preserved under the
// "clear on failure" refactor.
func TestPRAutoOpener_SuccessBlocksDuplicate(t *testing.T) {
	opener, observer, _, _, _, git, gh, events := setup(t)
	_, cancel := runOpener(t, opener)
	defer cancel()

	observer.ch <- compoundEvent("run-dup-success", "hc-1")
	// First completion emits EventPRPushed then EventPROpened — drain
	// both so the no-event-on-duplicate assertion below sees a clean
	// channel.
	pushed := waitForEvent(t, events)
	require.Equal(t, EventPRPushed, pushed.Type)
	e := waitForEvent(t, events)
	require.Equal(t, EventPROpened, e.Type)

	// Second completion for a run that ALREADY succeeded must be
	// silently skipped — the dedup entry is sticky on success.
	observer.ch <- compoundEvent("run-dup-success", "hc-1")
	select {
	case ev := <-events:
		t.Fatalf("expected no second event on successful-dup, got %v", ev.Type)
	case <-time.After(250 * time.Millisecond):
	}
	assert.Len(t, git.Calls(), 1, "successful run must not push a second time on duplicate event")
	assert.Len(t, gh.CreateCalls(), 1, "successful run must not create a second time on duplicate event")
}

// TestDeriveTitle_TruncatesOnRuneBoundary pins the UTF-8 safety nit on
// the title truncation: a byte-level slice at maxLen-1 could cut mid-
// rune when the summary line contains multi-byte characters (emoji,
// diacritics, conventional-commit prefixes with → arrows). The fix
// slices on the rune boundary and preserves the "…" suffix.
func TestDeriveTitle_TruncatesOnRuneBoundary(t *testing.T) {
	// Prefix that guarantees the total exceeds the 72-rune budget
	// AND that the boundary lands mid-rune under byte-slice math.
	// "好" is 3 bytes, "é" is 2 bytes — mixing them makes any byte
	// cut likely to fail utf8.Valid.
	line := strings.Repeat("好é", 50) // 100 runes, 250 bytes
	title := deriveTitle("hc-123", "", []string{line})

	require.True(t, utf8.ValidString(title),
		"truncated title must be valid UTF-8; got %q", title)
	assert.LessOrEqual(t, utf8.RuneCountInString(title), 72,
		"title must stay within the 72-rune budget")
	assert.True(t, strings.HasSuffix(title, "…"),
		"truncated title must end with an ellipsis marker")
}

// TestBuildPRContent_ReviewExcerptTruncatesOnRuneBoundary pins the
// same UTF-8 safety property for the review-body excerpt. A large
// review with non-ASCII content must yield a PR body whose excerpt
// section is valid UTF-8 regardless of where the 2 KB byte cap lands.
func TestBuildPRContent_ReviewExcerptTruncatesOnRuneBoundary(t *testing.T) {
	// ~3 KB of 3-byte runes forces the truncation to land mid-rune
	// under the pre-fix byte slice. After the fix, truncateUTF8
	// drops straddling runes entirely.
	review := strings.Repeat("漢", 1000) // 1000 runes, 3000 bytes

	_, body := buildPRContent("hc-1", "", "", "honeycomb/run-x", []string{"Summary text\n"}, review)

	require.True(t, utf8.ValidString(body),
		"PR body must be valid UTF-8 after review truncation")
	assert.Contains(t, body, "## Review", "review section must still be present")
	assert.Contains(t, body, "…", "truncated review must carry the ellipsis marker")
}

// TestPRAutoOpener_PushTimeoutFails pins the Copilot nit on
// per-operation timeouts. The auto-opener's Run ctx has no deadline
// (pipeline wiring uses context.WithoutCancel), so without the
// per-call timeout a hung `git push` would block the event loop
// indefinitely. With the timeout in place, a push that hangs past
// the budget returns ctx.DeadlineExceeded and the opener emits
// EventPRCreationFailed rather than blocking.
//
// The test patches prAutoPushTimeout to 50ms so the regression
// manifests in well under test-timeout budget.
func TestPRAutoOpener_PushTimeoutFails(t *testing.T) {
	originalTimeout := prAutoPushTimeout
	prAutoPushTimeout = 50 * time.Millisecond
	t.Cleanup(func() { prAutoPushTimeout = originalTimeout })

	opener, observer, _, _, _, git, _, events := setup(t)
	// Block until the per-call context times out, then return whatever
	// ctx.Err() is (DeadlineExceeded). The opener wraps this into
	// "push: <err>" in PRFailureReason.
	git.pushHook = func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	}

	_, cancel := runOpener(t, opener)
	defer cancel()

	observer.ch <- compoundEvent("run-hang", "hc-hang")

	e := waitForEvent(t, events)
	assert.Equal(t, EventPRCreationFailed, e.Type,
		"a hung push must surface as EventPRCreationFailed, not block the event loop")
	assert.Contains(t, e.PRFailureReason, "push",
		"failure reason must name the operation that timed out")
	assert.Contains(t, e.PRFailureReason, "deadline exceeded",
		"failure reason must include the underlying timeout error")
}

// TestPRAutoOpener_CleanupMidCallDoesNotKillExternalOps pins the
// Cleanup-races-with-handler bug that hc-4ni.4's run surfaced: the
// pipeline's broker.Run() returns microseconds after compound emits
// EventStageCompleted (all tasks terminal), the TUI's runPipelineCmd
// defer fires Cleanup, Cleanup cancels the opener's Run ctx — and
// the in-flight handleCompound's ListPRs/Push/CreatePR subprocesses
// get SIGKILLed because their contexts derive from the Run ctx.
// Symptoms in the wild: "signal: killed" on ListPRs, "context
// canceled" on Push, zero PRs opened, and the operator has to open
// every PR by hand (defeating the whole auto-opener feature).
//
// The fix shields per-op contexts via context.WithoutCancel(Run ctx)
// so Cleanup cancelling Run cannot propagate into the external
// calls. The per-op timeouts (30s / 60s / 30s) still bound each
// call. The Run loop still exits promptly on ctx.Done — it just
// doesn't preempt an in-flight handleCompound.
//
// Drives that scenario exactly: a Push hook blocks until the outer
// Run ctx is cancelled, then checks the per-call ctx to confirm it
// WASN'T cancelled along with it. Before the fix, the per-call ctx
// WAS cancelled because it derived from the Run ctx.
func TestPRAutoOpener_CleanupMidCallDoesNotKillExternalOps(t *testing.T) {
	opener, observer, _, _, _, git, gh, events := setup(t)

	// Gate the test on two signals:
	//   pushStarted — the handler has reached Push and is running
	//   pushReleased — the test has cancelled Run and lets Push return
	pushStarted := make(chan struct{})
	pushReleased := make(chan struct{})
	var pushCtxCancelled bool

	git.pushHook = func(ctx context.Context) error {
		close(pushStarted)
		<-pushReleased
		// After Run's outer context is cancelled, assert the per-call
		// ctx is still live — this is the shield the fix provides.
		if ctx.Err() != nil {
			pushCtxCancelled = true
		}
		return nil
	}

	// Configure a PR coordinate for the follow-up CreatePR so the
	// happy-path EventPROpened fires on success.
	gh.createResult = github.CreatePRResult{
		URL:    "https://github.com/owner/repo/pull/99",
		Number: 99,
	}

	runCtx, runCancel := context.WithCancel(t.Context())
	runDone := make(chan error, 1)
	go func() { runDone <- opener.Run(runCtx) }()

	observer.ch <- compoundEvent("run-cleanup-race", "hc-race")

	// Wait for the handler to enter Push — it's now mid-flight, same
	// as the hc-4ni.4 scenario.
	<-pushStarted

	// Simulate the pipeline's Cleanup: cancel the Run ctx while Push
	// is still running. Pre-fix, this would kill Push's subprocess
	// because pushCtx derived from the Run ctx.
	runCancel()

	// Release Push. With the shield, pushCtx is still alive so the
	// handler proceeds and emits EventPROpened.
	close(pushReleased)

	// Skip the intermediate EventPRPushed; this test pins the
	// "Cleanup mid-call must not kill in-flight push" guarantee on
	// the final EventPROpened arrival.
	e := waitForTerminalEvent(t, events)
	assert.Equal(t, EventPROpened, e.Type,
		"Run ctx cancel mid-handler must not kill the in-flight op — pre-fix this yielded EventPRCreationFailed")
	assert.False(t, pushCtxCancelled,
		"per-call ctx must not have been cancelled when Run ctx was cancelled — the WithoutCancel shield is what makes this work")

	// Run loop must exit cleanly once the handler returns and the
	// next select iteration picks up ctx.Done. Single consumer on
	// runDone so there's no race with a t.Cleanup that would also
	// try to drain the channel.
	select {
	case err := <-runDone:
		assert.ErrorIs(t, err, context.Canceled)
	case <-time.After(2 * time.Second):
		t.Fatal("Run should exit after cancel once handler returns")
	}
}
