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

	"github.com/theappiary/honeycomb/internal/broker/task"
	"github.com/theappiary/honeycomb/internal/protocol"
)

// cleanupAgentRunStore is an in-memory RunStore tailored to the
// MergeCleanupAgent's access pattern: Get, SetMergeCleanupState, and
// StageHistory. The rest of the interface is satisfied by embedding
// NoopRunStore so unrelated test code doesn't have to fake methods
// the agent never touches.
type cleanupAgentRunStore struct {
	NoopRunStore
	mu        sync.Mutex
	records   map[string]RunRecord
	history   map[string][]StageRecord
	getErr    error
	setErr    error
	setCalls  []setCleanupCall
	historyEr error
}

type setCleanupCall struct {
	runID string
	state CleanupState
}

func newCleanupStore() *cleanupAgentRunStore {
	return &cleanupAgentRunStore{
		records: make(map[string]RunRecord),
		history: make(map[string][]StageRecord),
	}
}

func (s *cleanupAgentRunStore) Get(_ context.Context, runID string) (RunRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.getErr != nil {
		return RunRecord{}, s.getErr
	}
	r, ok := s.records[runID]
	if !ok {
		return RunRecord{}, ErrRunNotFound
	}
	return r, nil
}

func (s *cleanupAgentRunStore) SetMergeCleanupState(_ context.Context, runID string, state CleanupState) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.setCalls = append(s.setCalls, setCleanupCall{runID, state})
	if s.setErr != nil {
		return s.setErr
	}
	r, ok := s.records[runID]
	if !ok {
		return ErrRunNotFound
	}
	r.MergeCleanupState = state
	s.records[runID] = r
	return nil
}

func (s *cleanupAgentRunStore) StageHistory(_ context.Context, runID string) ([]StageRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.historyEr != nil {
		return nil, s.historyEr
	}
	return s.history[runID], nil
}

func (s *cleanupAgentRunStore) setRecord(r RunRecord) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.records[r.RunID] = r
}

func (s *cleanupAgentRunStore) setHistory(runID string, recs []StageRecord) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.history[runID] = recs
}

// cleanupAgentFetcher is a narrow NNTPFetcher that returns a
// pre-seeded article keyed by Message-ID. Tests seed the compound
// stage's article here so the agent's Phase-2 fetch succeeds.
type cleanupAgentFetcher struct {
	mu       sync.Mutex
	articles map[string]protocol.Article
	err      error
	calls    []string
}

func (f *cleanupAgentFetcher) Fetch(_ context.Context, msgID string) (protocol.Article, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, msgID)
	if f.err != nil {
		return protocol.Article{}, f.err
	}
	a, ok := f.articles[msgID]
	if !ok {
		return protocol.Article{}, fmt.Errorf("no article %s", msgID)
	}
	return a, nil
}

func (f *cleanupAgentFetcher) FetchRecentKnowledge(_ context.Context, _ string, _ int, _ []string) ([]protocol.Article, error) {
	return nil, nil
}

// cleanupAgentPoster is a narrow NNTPPoster that records every Post
// call so tests can assert on repost behaviour. Returns a synthetic
// Message-ID by default so the post-loop can thread subsequent work.
type cleanupAgentPoster struct {
	mu    sync.Mutex
	posts []string
	err   error
}

func (p *cleanupAgentPoster) Post(_ context.Context, article string) (string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.posts = append(p.posts, article)
	if p.err != nil {
		return "", p.err
	}
	return "<reposted@honeycomb.local>", nil
}

// cleanupAgentCloser records every Close invocation and can be made
// to fail on the first N calls to exercise the retry path.
type cleanupAgentCloser struct {
	mu       sync.Mutex
	closed   []string
	failFor  int32 // atomic: number of initial calls that should return err
	err      error
	callsObs int32
}

func (c *cleanupAgentCloser) Close(_ context.Context, ticketID string) error {
	n := atomic.AddInt32(&c.callsObs, 1)
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.failFor > 0 && n <= c.failFor {
		return c.err
	}
	c.closed = append(c.closed, ticketID)
	return nil
}

// cleanupAgentReaper records every Remove invocation. If errOn is
// non-empty, Remove returns errFn(branch) the first time that
// branch is seen; subsequent invocations on the same branch succeed.
type cleanupAgentReaper struct {
	mu         sync.Mutex
	removed    []string
	errForOnce map[string]error
}

func (r *cleanupAgentReaper) Remove(_ context.Context, branch string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err, ok := r.errForOnce[branch]; ok {
		delete(r.errForOnce, branch)
		return err
	}
	r.removed = append(r.removed, branch)
	return nil
}

// agentFixture wires a MergeCleanupAgent with fake dependencies for
// table-driven tests. events is the channel the emit callback pushes
// into; tests receive from it with a short timeout.
type agentFixture struct {
	t        *testing.T
	observer *Observer
	store    *cleanupAgentRunStore
	fetcher  *cleanupAgentFetcher
	poster   *cleanupAgentPoster
	closer   *cleanupAgentCloser
	reaper   *cleanupAgentReaper
	events   chan BrokerEvent
	agent    *MergeCleanupAgent
}

func newAgentFixture(t *testing.T, opts ...MergeCleanupOption) *agentFixture {
	t.Helper()
	f := &agentFixture{
		t:        t,
		observer: NewObserver(16),
		store:    newCleanupStore(),
		fetcher:  &cleanupAgentFetcher{articles: make(map[string]protocol.Article)},
		poster:   &cleanupAgentPoster{},
		closer:   &cleanupAgentCloser{},
		reaper:   &cleanupAgentReaper{errForOnce: make(map[string]error)},
		events:   make(chan BrokerEvent, 16),
	}
	emit := func(e BrokerEvent) { f.events <- e }
	allOpts := append([]MergeCleanupOption{
		WithMergeCleanupTicketCloser(f.closer),
		WithMergeCleanupPoster(f.poster),
	}, opts...)
	agent, err := NewMergeCleanupAgent(
		f.observer, f.store, f.fetcher, f.reaper, emit, "honeycomb",
		allOpts...,
	)
	require.NoError(t, err)
	f.agent = agent
	return f
}

// runAgent starts agent.Run in a goroutine bound to a short-lived
// context. Returns a stop func that cancels the context and waits
// for Run to exit.
func (f *agentFixture) runAgent() func() {
	f.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	done := make(chan struct{})
	go func() {
		_ = f.agent.Run(ctx)
		close(done)
	}()
	return func() {
		cancel()
		<-done
	}
}

// waitForEvent receives one BrokerEvent from f.events, failing the
// test after 2s if nothing arrives.
func (f *agentFixture) waitForEvent() BrokerEvent {
	f.t.Helper()
	select {
	case e := <-f.events:
		return e
	case <-time.After(2 * time.Second):
		f.t.Fatal("timed out waiting for event")
		return BrokerEvent{}
	}
}

func mergedEvent(taskID, ticketID string) BrokerEvent {
	return BrokerEvent{
		Type:      EventPRMerged,
		TaskID:    taskID,
		TicketID:  ticketID,
		Stage:     protocol.StageCompound,
		State:     task.StateCompleted,
		Timestamp: time.Now(),
	}
}

func TestMergeCleanupAgent_HappyPath_AdvancesAllPhases(t *testing.T) {
	f := newAgentFixture(t)
	runID := "run-abc"
	ticketID := "bd-42"
	f.store.setRecord(RunRecord{
		RunID: runID, TicketID: ticketID,
		State: task.StateCompleted, Stage: protocol.StageCompound,
	})
	// Compound stage produced a knowledge-typed article in the
	// pipeline newsgroup — agent should repost to the knowledge
	// newsgroup because the article isn't there yet.
	compoundMsgID := "<compound-abc@honeycomb.local>"
	f.store.setHistory(runID, []StageRecord{
		{
			RunID: runID, Stage: protocol.StageCompound,
			ResultMessageID: compoundMsgID,
			ExitCode:        0,
			StartedAt:       time.Now().Add(-time.Minute),
			EndedAt:         time.Now(),
		},
	})
	f.fetcher.articles[compoundMsgID] = protocol.Article{
		From:          "agent@honeycomb.local",
		Newsgroups:    "honeycomb.honeycomb.pipeline.compound",
		Subject:       "Pattern: keep cleanup idempotent",
		MessageID:     compoundMsgID,
		Date:          time.Now().Format(time.RFC1123Z),
		Stage:         protocol.StageCompound,
		RunID:         runID,
		TicketID:      ticketID,
		Status:        protocol.StatusComplete,
		Repo:          "honeycomb",
		KnowledgeType: protocol.KnowledgeTypePattern,
		Body:          "KNOWLEDGE_TYPE: Pattern\n\nEnsure every phase re-runs safely.\n",
	}

	stop := f.runAgent()
	defer stop()

	f.observer.ch <- mergedEvent(runID, ticketID)

	e := f.waitForEvent()
	assert.Equal(t, EventRunComplete, e.Type)
	assert.Equal(t, runID, e.TaskID)
	assert.Equal(t, ticketID, e.TicketID)

	// Ticket closed exactly once.
	assert.Equal(t, []string{ticketID}, f.closer.closed, "ticket should be closed once")

	// Knowledge article reposted to the knowledge newsgroup.
	assert.Len(t, f.poster.posts, 1, "knowledge article should be reposted exactly once")
	assert.Contains(t, f.poster.posts[0], protocol.KnowledgeNewsgroup("honeycomb"))

	// Worktree removed.
	assert.Equal(t, []string{"honeycomb/" + runID}, f.reaper.removed)

	// State advanced through every phase.
	states := make([]CleanupState, 0, len(f.store.setCalls))
	for _, c := range f.store.setCalls {
		states = append(states, c.state)
	}
	assert.Equal(t, []CleanupState{
		CleanupStateTicketClosed,
		CleanupStateKnowledgePersisted,
		CleanupStateComplete,
	}, states)
}

func TestMergeCleanupAgent_AlreadyComplete_IsNoop(t *testing.T) {
	f := newAgentFixture(t)
	runID := "run-done"
	f.store.setRecord(RunRecord{
		RunID: runID, TicketID: "bd-1",
		State: task.StateCompleted, Stage: protocol.StageCompound,
		MergeCleanupState: CleanupStateComplete,
	})

	stop := f.runAgent()
	defer stop()

	f.observer.ch <- mergedEvent(runID, "bd-1")

	// No event should be emitted — wait a short slice to prove
	// silence rather than timeout the test.
	select {
	case e := <-f.events:
		t.Fatalf("unexpected event for already-complete run: %+v", e)
	case <-time.After(200 * time.Millisecond):
	}
	assert.Empty(t, f.closer.closed, "no ticket-close call expected")
	assert.Empty(t, f.reaper.removed, "no worktree remove expected")
	assert.Empty(t, f.store.setCalls, "no state mutation expected")
}

func TestMergeCleanupAgent_ResumesFromPartialState(t *testing.T) {
	f := newAgentFixture(t)
	runID := "run-resume"
	f.store.setRecord(RunRecord{
		RunID: runID, TicketID: "bd-2",
		State: task.StateCompleted, Stage: protocol.StageCompound,
		MergeCleanupState: CleanupStateKnowledgePersisted,
	})

	stop := f.runAgent()
	defer stop()

	f.observer.ch <- mergedEvent(runID, "bd-2")

	e := f.waitForEvent()
	assert.Equal(t, EventRunComplete, e.Type)
	// Phase 1 and 2 should have been skipped.
	assert.Empty(t, f.closer.closed, "ticket close should not fire on resume past phase 1")
	assert.Empty(t, f.poster.posts, "knowledge repost should not fire on resume past phase 2")
	assert.Equal(t, []string{"honeycomb/" + runID}, f.reaper.removed)
	// Only the terminal state should have been written.
	assert.Equal(t, []setCleanupCall{{runID, CleanupStateComplete}}, f.store.setCalls)
}

func TestMergeCleanupAgent_TicketCloseFailure_HaltsPhase(t *testing.T) {
	f := newAgentFixture(t)
	runID := "run-closefail"
	f.store.setRecord(RunRecord{
		RunID: runID, TicketID: "bd-3",
		State: task.StateCompleted, Stage: protocol.StageCompound,
	})
	f.closer.err = errors.New("bd offline")
	f.closer.failFor = 999 // always fail

	stop := f.runAgent()
	defer stop()

	f.observer.ch <- mergedEvent(runID, "bd-3")

	// No EventRunComplete should fire.
	select {
	case e := <-f.events:
		t.Fatalf("unexpected event on failed ticket close: %+v", e)
	case <-time.After(200 * time.Millisecond):
	}
	assert.Empty(t, f.store.setCalls, "no state mutation when ticket close fails")
	assert.Empty(t, f.reaper.removed, "reaper must not run when ticket close fails")
}

func TestMergeCleanupAgent_NoTicketCloser_SkipsPhase1(t *testing.T) {
	f := newAgentFixture(t)
	// Remove the closer wired by newAgentFixture.
	f.agent.ticketCloser = nil
	runID := "run-noctcloser"
	f.store.setRecord(RunRecord{
		RunID: runID, TicketID: "bd-4",
		State: task.StateCompleted, Stage: protocol.StageCompound,
	})

	stop := f.runAgent()
	defer stop()

	f.observer.ch <- mergedEvent(runID, "bd-4")

	e := f.waitForEvent()
	assert.Equal(t, EventRunComplete, e.Type)
	assert.Empty(t, f.closer.closed, "no ticket closer means no close call")
	assert.Equal(t, []string{"honeycomb/" + runID}, f.reaper.removed)
}

func TestMergeCleanupAgent_KnowledgeAlreadyInNewsgroup_SkipsRepost(t *testing.T) {
	f := newAgentFixture(t)
	runID := "run-already-persisted"
	f.store.setRecord(RunRecord{
		RunID: runID, TicketID: "bd-5",
		State: task.StateCompleted, Stage: protocol.StageCompound,
	})
	compoundMsgID := "<compound-ap@honeycomb.local>"
	f.store.setHistory(runID, []StageRecord{
		{RunID: runID, Stage: protocol.StageCompound, ResultMessageID: compoundMsgID, ExitCode: 0, StartedAt: time.Now()},
	})
	// The compound article was posted directly to the knowledge
	// newsgroup — no repost needed.
	f.fetcher.articles[compoundMsgID] = protocol.Article{
		Newsgroups:    protocol.KnowledgeNewsgroup("honeycomb"),
		MessageID:     compoundMsgID,
		KnowledgeType: protocol.KnowledgeTypePattern,
		Body:          "already here",
	}

	stop := f.runAgent()
	defer stop()

	f.observer.ch <- mergedEvent(runID, "bd-5")

	e := f.waitForEvent()
	assert.Equal(t, EventRunComplete, e.Type)
	assert.Empty(t, f.poster.posts, "no repost expected when article is already in knowledge newsgroup")
}

func TestMergeCleanupAgent_WorktreeAlreadyGone_TreatedAsSuccess(t *testing.T) {
	f := newAgentFixture(t)
	runID := "run-nowork"
	branch := "honeycomb/" + runID
	f.store.setRecord(RunRecord{
		RunID: runID, TicketID: "bd-6",
		State: task.StateCompleted, Stage: protocol.StageCompound,
		MergeCleanupState: CleanupStateKnowledgePersisted,
	})
	f.reaper.errForOnce[branch] = errors.New("fatal: 'honeycomb/run-nowork' is not a working tree")

	stop := f.runAgent()
	defer stop()

	f.observer.ch <- mergedEvent(runID, "bd-6")

	e := f.waitForEvent()
	assert.Equal(t, EventRunComplete, e.Type)
	// The "not a working tree" error was swallowed, so state still
	// advances to Complete.
	require.NotEmpty(t, f.store.setCalls)
	assert.Equal(t, CleanupStateComplete, f.store.setCalls[len(f.store.setCalls)-1].state)
}

func TestMergeCleanupAgent_WorktreeRealFailure_HaltsPhase(t *testing.T) {
	f := newAgentFixture(t)
	runID := "run-wtfail"
	branch := "honeycomb/" + runID
	f.store.setRecord(RunRecord{
		RunID: runID, TicketID: "bd-7",
		State: task.StateCompleted, Stage: protocol.StageCompound,
		MergeCleanupState: CleanupStateKnowledgePersisted,
	})
	f.reaper.errForOnce[branch] = errors.New("fatal: worktree is locked")

	stop := f.runAgent()
	defer stop()

	f.observer.ch <- mergedEvent(runID, "bd-7")

	select {
	case e := <-f.events:
		t.Fatalf("unexpected event on worktree failure: %+v", e)
	case <-time.After(200 * time.Millisecond):
	}
	assert.Empty(t, f.store.setCalls, "no state mutation when reaper fails")
}

func TestMergeCleanupAgent_IgnoresNonMergedEvents(t *testing.T) {
	f := newAgentFixture(t)
	stop := f.runAgent()
	defer stop()

	f.observer.ch <- BrokerEvent{Type: EventStageCompleted, TaskID: "run-x"}
	f.observer.ch <- BrokerEvent{Type: EventPROpened, TaskID: "run-x"}

	select {
	case e := <-f.events:
		t.Fatalf("unexpected event from non-merge input: %+v", e)
	case <-time.After(200 * time.Millisecond):
	}
	assert.Empty(t, f.closer.closed)
	assert.Empty(t, f.reaper.removed)
}

func TestMergeCleanupAgent_RunNotFound_Skips(t *testing.T) {
	f := newAgentFixture(t)
	stop := f.runAgent()
	defer stop()

	// The run is not in the store — agent should silently skip
	// rather than panic on ErrRunNotFound.
	f.observer.ch <- mergedEvent("run-missing", "bd-9")

	select {
	case e := <-f.events:
		t.Fatalf("unexpected event for missing run: %+v", e)
	case <-time.After(200 * time.Millisecond):
	}
	assert.Empty(t, f.closer.closed)
}

func TestMergeCleanupAgent_RepostMissingPoster_DoesNotFail(t *testing.T) {
	f := newAgentFixture(t)
	f.agent.poster = nil // verification-only mode
	runID := "run-noposter"
	f.store.setRecord(RunRecord{
		RunID: runID, TicketID: "bd-10",
		State: task.StateCompleted, Stage: protocol.StageCompound,
	})
	compoundMsgID := "<compound-np@honeycomb.local>"
	f.store.setHistory(runID, []StageRecord{
		{RunID: runID, Stage: protocol.StageCompound, ResultMessageID: compoundMsgID, ExitCode: 0, StartedAt: time.Now()},
	})
	f.fetcher.articles[compoundMsgID] = protocol.Article{
		// Not in the knowledge newsgroup — would require a repost.
		Newsgroups:    "honeycomb.honeycomb.pipeline.compound",
		MessageID:     compoundMsgID,
		KnowledgeType: protocol.KnowledgeTypePattern,
		Body:          "something",
	}

	stop := f.runAgent()
	defer stop()

	f.observer.ch <- mergedEvent(runID, "bd-10")

	e := f.waitForEvent()
	assert.Equal(t, EventRunComplete, e.Type,
		"missing poster should not block cleanup — the run already shipped")
}

func TestMergeCleanupAgent_Validation(t *testing.T) {
	observer := NewObserver(1)
	store := newCleanupStore()
	fetcher := &cleanupAgentFetcher{articles: map[string]protocol.Article{}}
	reaper := &cleanupAgentReaper{errForOnce: map[string]error{}}
	emit := func(BrokerEvent) {}

	tests := []struct {
		name    string
		mutate  func() (*Observer, RunStore, NNTPFetcher, WorktreeReaper, func(BrokerEvent), string)
		wantErr string
	}{
		{
			name: "nil observer",
			mutate: func() (*Observer, RunStore, NNTPFetcher, WorktreeReaper, func(BrokerEvent), string) {
				return nil, store, fetcher, reaper, emit, "honeycomb"
			},
			wantErr: "observer is required",
		},
		{
			name: "nil store",
			mutate: func() (*Observer, RunStore, NNTPFetcher, WorktreeReaper, func(BrokerEvent), string) {
				return observer, nil, fetcher, reaper, emit, "honeycomb"
			},
			wantErr: "store is required",
		},
		{
			name: "nil fetcher",
			mutate: func() (*Observer, RunStore, NNTPFetcher, WorktreeReaper, func(BrokerEvent), string) {
				return observer, store, nil, reaper, emit, "honeycomb"
			},
			wantErr: "fetcher is required",
		},
		{
			name: "nil reaper",
			mutate: func() (*Observer, RunStore, NNTPFetcher, WorktreeReaper, func(BrokerEvent), string) {
				return observer, store, fetcher, nil, emit, "honeycomb"
			},
			wantErr: "worktree reaper is required",
		},
		{
			name: "nil emit",
			mutate: func() (*Observer, RunStore, NNTPFetcher, WorktreeReaper, func(BrokerEvent), string) {
				return observer, store, fetcher, reaper, nil, "honeycomb"
			},
			wantErr: "emit callback is required",
		},
		{
			name: "empty repo",
			mutate: func() (*Observer, RunStore, NNTPFetcher, WorktreeReaper, func(BrokerEvent), string) {
				return observer, store, fetcher, reaper, emit, "  "
			},
			wantErr: "repo is required",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			obs, st, ft, rp, em, repo := tt.mutate()
			_, err := NewMergeCleanupAgent(obs, st, ft, rp, em, repo)
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.wantErr)
		})
	}
}

func TestTreatAsRemoved(t *testing.T) {
	cases := []struct {
		err     error
		treated bool
	}{
		{errors.New("fatal: 'path' is not a working tree"), true},
		{errors.New("no such file or directory"), true},
		{errors.New("error: branch 'foo' not found"), true},
		{errors.New("fatal: not a git repository"), true},
		{errors.New("fatal: worktree is locked"), false},
		{errors.New("permission denied"), false},
		{nil, false},
	}
	for _, c := range cases {
		got := treatAsRemoved(c.err)
		assert.Equal(t, c.treated, got, "err=%v", c.err)
	}
}
