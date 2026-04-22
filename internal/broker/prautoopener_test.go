package broker

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/theappiary/honeycomb/internal/broker/task"
	"github.com/theappiary/honeycomb/internal/protocol"
	"github.com/theappiary/honeycomb/internal/ticket/github"
)

// fakeGitClient records Push invocations for assertions.
type fakeGitClient struct {
	mu      sync.Mutex
	calls   []fakeGitPushCall
	pushErr error
}

type fakeGitPushCall struct {
	Branch      string
	Remote      string
	SetUpstream bool
}

func (f *fakeGitClient) Push(ctx context.Context, branch, remote string, setUpstream bool) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, fakeGitPushCall{Branch: branch, Remote: remote, SetUpstream: setUpstream})
	return f.pushErr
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

// fakeRunStore provides a minimal in-memory RunStore scoped to
// PRAutoOpener's needs — only StageHistory is read, so other methods
// return zero values.
type fakeRunStore struct {
	NoopRunStore
	mu      sync.Mutex
	history map[string][]StageRecord
	err     error
}

func (f *fakeRunStore) StageHistory(ctx context.Context, runID string) ([]StageRecord, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return nil, f.err
	}
	return f.history[runID], nil
}

// setup returns a wired-up opener plus the knobs tests pull to assert
// on downstream behaviour. The test-emit callback pushes events into
// the returned channel so assertions can receive them with a timeout.
func setup(t *testing.T, opts ...PRAutoOpenerOption) (*PRAutoOpener, *Observer, *fakeRunStore, *fakeFetcher, *fakeGitClient, *fakeGithubClient, chan BrokerEvent) {
	t.Helper()
	observer := NewObserver(16)
	store := &fakeRunStore{history: make(map[string][]StageRecord)}
	fetcher := &fakeFetcher{articles: make(map[string]protocol.Article)}
	git := &fakeGitClient{}
	gh := &fakeGithubClient{createDefaultOn: true}
	events := make(chan BrokerEvent, 16)
	emit := func(e BrokerEvent) { events <- e }

	opener, err := NewPRAutoOpener(observer, store, fetcher, git, gh, emit, "honeycomb", opts...)
	require.NoError(t, err)
	return opener, observer, store, fetcher, git, gh, events
}

// runOpener starts opener.Run in a goroutine and returns a cancel func
// that both cancels the context and waits for Run to return.
func runOpener(t *testing.T, opener *PRAutoOpener) (context.Context, context.CancelFunc) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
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
	opener, observer, store, fetcher, git, gh, events := setup(t,
		WithPRAutoOpenerBase("main"),
		WithPRAutoOpenerTicketURLPrefix("https://github.com/owner/repo/issues/"),
	)

	// Seed implement + review articles so the opener has real content
	// to build a title and body from.
	const runID = "run-abc123"
	const implMsgID = "<impl@honeycomb.local>"
	const reviewMsgID = "<review@honeycomb.local>"
	fetcher.articles[implMsgID] = protocol.Article{
		Body: "## Summary\n\nAdd foo widget to the bar subsystem.\n\n## Decisions\n\nNone.\n",
	}
	fetcher.articles[reviewMsgID] = protocol.Article{
		Body: "## Review\n\nVERDICT: PASS\n\nCode looks good.\n",
	}
	store.history[runID] = []StageRecord{
		// Newest-first as StageHistory promises.
		{RunID: runID, Stage: protocol.StageCompound, ExitCode: 0, ResultMessageID: "<compound@honeycomb.local>"},
		{RunID: runID, Stage: protocol.StageReview, ExitCode: 0, ResultMessageID: reviewMsgID},
		{RunID: runID, Stage: protocol.StageImplement, ExitCode: 0, ResultMessageID: implMsgID},
	}

	_, cancel := runOpener(t, opener)
	defer cancel()

	observer.ch <- compoundEvent(runID, "hc-42")

	e := waitForEvent(t, events)
	assert.Equal(t, EventPROpened, e.Type)
	assert.Equal(t, runID, e.TaskID)
	assert.Equal(t, "hc-42", e.TicketID)
	assert.Equal(t, 42, e.PRNumber)
	assert.Equal(t, "https://github.com/owner/repo/pull/42", e.PRURL)

	// Git push was invoked on the run's branch with upstream flag.
	require.Len(t, git.calls, 1)
	assert.Equal(t, "honeycomb/"+runID, git.calls[0].Branch)
	assert.Equal(t, "origin", git.calls[0].Remote)
	assert.True(t, git.calls[0].SetUpstream)

	// ListPRs ran first (idempotency check).
	require.Len(t, gh.listCalls, 1)
	assert.Equal(t, "honeycomb/"+runID, gh.listCalls[0])

	// CreatePR received a sensible title/body.
	require.Len(t, gh.createCalls, 1)
	create := gh.createCalls[0]
	assert.Equal(t, "honeycomb/"+runID, create.Head)
	assert.Equal(t, "main", create.Base)
	assert.Contains(t, create.Title, "hc-42")
	assert.Contains(t, create.Title, "Add foo widget")
	assert.Contains(t, create.Body, "## Summary")
	assert.Contains(t, create.Body, "Add foo widget to the bar subsystem")
	assert.Contains(t, create.Body, "## Review")
	assert.Contains(t, create.Body, "VERDICT: PASS")
	assert.Contains(t, create.Body, "Closes https://github.com/owner/repo/issues/hc-42")
}

func TestPRAutoOpener_IgnoresIrrelevantEvents(t *testing.T) {
	opener, observer, _, _, git, gh, events := setup(t)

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

	assert.Empty(t, git.calls, "push must not run for irrelevant events")
	assert.Empty(t, gh.createCalls, "create must not run for irrelevant events")
}

func TestPRAutoOpener_SkipsDuplicateRunID(t *testing.T) {
	opener, observer, _, _, git, gh, events := setup(t)
	_, cancel := runOpener(t, opener)
	defer cancel()

	observer.ch <- compoundEvent("run-dup", "hc-dup")
	_ = waitForEvent(t, events) // first opens successfully

	// Second completion for the same run must be skipped on the
	// fast-path without touching git or gh.
	observer.ch <- compoundEvent("run-dup", "hc-dup")
	select {
	case e := <-events:
		t.Fatalf("expected no second event, got %v", e.Type)
	case <-time.After(250 * time.Millisecond):
	}
	assert.Len(t, git.calls, 1, "second completion must not push again")
	assert.Len(t, gh.createCalls, 1, "second completion must not create again")
}

func TestPRAutoOpener_IdempotentWithExistingPR(t *testing.T) {
	opener, observer, _, _, git, gh, events := setup(t)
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

	assert.Empty(t, git.calls, "push must not run when a PR already exists")
	assert.Empty(t, gh.createCalls, "create must not run when a PR already exists")
}

func TestPRAutoOpener_PushFailureEmitsCreationFailed(t *testing.T) {
	opener, observer, _, _, git, gh, events := setup(t)
	git.pushErr = errors.New("auth failed")

	_, cancel := runOpener(t, opener)
	defer cancel()

	observer.ch <- compoundEvent("run-push-fail", "hc-fail")

	e := waitForEvent(t, events)
	assert.Equal(t, EventPRCreationFailed, e.Type)
	assert.Equal(t, "run-push-fail", e.TaskID)
	assert.Contains(t, e.PRURL, "push")
	assert.Contains(t, e.PRURL, "auth failed")

	assert.Empty(t, gh.createCalls, "create must not run when push fails")
}

func TestPRAutoOpener_CreateFailureEmitsCreationFailed(t *testing.T) {
	opener, observer, _, _, _, gh, events := setup(t)
	gh.createErr = errors.New("gh exit 1: already merged")

	_, cancel := runOpener(t, opener)
	defer cancel()

	observer.ch <- compoundEvent("run-create-fail", "hc-f2")

	e := waitForEvent(t, events)
	assert.Equal(t, EventPRCreationFailed, e.Type)
	assert.Equal(t, "run-create-fail", e.TaskID)
	assert.Contains(t, e.PRURL, "create")
	assert.Contains(t, e.PRURL, "already merged")
}

func TestPRAutoOpener_ListPRsErrorFallsThroughToCreate(t *testing.T) {
	opener, observer, _, _, git, gh, events := setup(t)
	gh.listErr = errors.New("transient api 500")

	_, cancel := runOpener(t, opener)
	defer cancel()

	observer.ch <- compoundEvent("run-list-err", "hc-le")
	e := waitForEvent(t, events)
	assert.Equal(t, EventPROpened, e.Type,
		"transient ListPRs failure must not block PR creation")

	assert.Len(t, git.calls, 1)
	assert.Len(t, gh.createCalls, 1)
}

func TestPRAutoOpener_MissingStageArticlesFallsBackToMinimalBody(t *testing.T) {
	opener, observer, store, _, _, gh, events := setup(t)
	// No implement/review records — StageHistory returns an empty slice.
	store.history["run-bare"] = []StageRecord{}

	_, cancel := runOpener(t, opener)
	defer cancel()

	observer.ch <- compoundEvent("run-bare", "hc-bare")
	_ = waitForEvent(t, events)

	require.Len(t, gh.createCalls, 1)
	create := gh.createCalls[0]
	// Title should still reference the ticket.
	assert.Contains(t, create.Title, "hc-bare")
	// Body should still have a Summary section (the fallback text).
	assert.Contains(t, create.Body, "## Summary")
	assert.Contains(t, create.Body, "honeycomb/run-bare")
}

func TestPRAutoOpener_StopsOnContextCancel(t *testing.T) {
	opener, _, _, _, _, _, _ := setup(t)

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
		name           string
		ticketID       string
		urlPrefix      string
		branch         string
		implBody       string
		reviewBody     string
		wantTitle      []string // substrings that must appear
		wantBody       []string
		absentFromBody []string
		wantCloses     bool
		wantTicketBare bool
	}{
		{
			name:       "extracts Summary section and title",
			ticketID:   "hc-1",
			urlPrefix:  "https://github.com/owner/repo/issues/",
			branch:     "honeycomb/run-1",
			implBody:   "Some preamble.\n\n## Summary\n\nAdd widget support\n\n## Files\n\n- a.go\n",
			reviewBody: "## Review\nGood.\n",
			wantTitle:  []string{"hc-1", "Some preamble"},
			wantBody:   []string{"## Summary", "Add widget support", "## Review", "Good.", "Closes https://github.com/owner/repo/issues/hc-1"},
			wantCloses: true,
		},
		{
			name:           "no ticket url prefix uses bare Ticket: line",
			ticketID:       "hc-2",
			branch:         "honeycomb/run-2",
			implBody:       "## Summary\n\nDo thing\n",
			wantTitle:      []string{"hc-2", "Do thing"},
			wantBody:       []string{"Ticket: hc-2"},
			absentFromBody: []string{"Closes"},
			wantTicketBare: true,
		},
		{
			name:      "empty impl body falls back to branch-based summary",
			ticketID:  "hc-3",
			branch:    "honeycomb/run-3",
			wantTitle: []string{"honeycomb: hc-3"},
			wantBody:  []string{"honeycomb/run-3"},
		},
		{
			name:       "long review body is truncated",
			ticketID:   "hc-4",
			branch:     "honeycomb/run-4",
			implBody:   "## Summary\nshort\n",
			reviewBody: "## Review\n" + strings.Repeat("x", 5000),
			wantBody:   []string{"## Review", "…"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			title, body := buildPRContent(tt.ticketID, tt.urlPrefix, tt.branch, tt.implBody, tt.reviewBody)
			for _, want := range tt.wantTitle {
				assert.Contains(t, title, want, "title missing %q", want)
			}
			for _, want := range tt.wantBody {
				assert.Contains(t, body, want, "body missing %q", want)
			}
			for _, absent := range tt.absentFromBody {
				assert.NotContains(t, body, absent, "body must not contain %q", absent)
			}
			assert.LessOrEqual(t, len(title), 72, "title must fit in 72 chars")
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
