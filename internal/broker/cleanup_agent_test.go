package broker

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/theappiary/honeycomb/internal/broker/task"
	"github.com/theappiary/honeycomb/internal/protocol"
	"github.com/theappiary/honeycomb/internal/ticket/github"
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

// RunsNeedingCleanup returns every record whose MergeCleanupState is
// not Complete. The in-memory retry tests rely on this to surface
// stuck runs without reaching a real Dolt store.
func (s *cleanupAgentRunStore) RunsNeedingCleanup(_ context.Context) ([]RunRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]RunRecord, 0, len(s.records))
	for _, r := range s.records {
		if r.MergeCleanupState == CleanupStateComplete {
			continue
		}
		out = append(out, r)
	}
	return out, nil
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

// cleanupAgentReaper records every Remove and SyncMain invocation. If
// errForOnce[branch] is set, Remove returns that error the first time
// the branch is seen; subsequent invocations on the same branch
// succeed. syncMainErr (when set) is returned on every SyncMain call;
// syncMainCalls counts how many times SyncMain ran so tests can assert
// it fired exactly once per cleanup cycle.
type cleanupAgentReaper struct {
	mu            sync.Mutex
	removed       []string
	errForOnce    map[string]error
	syncMainErr   error
	syncMainCalls int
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

// SyncMain implements the WorktreeReaper Phase-4 host-main refresh.
// Returns r.syncMainErr (which defaults to nil) so tests can pin the
// agent's behaviour under either a working host repo or a real sync
// failure, and tracks the call count so tests can assert the phase
// fired the right number of times.
func (r *cleanupAgentReaper) SyncMain(_ context.Context) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.syncMainCalls++
	return r.syncMainErr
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

// waitForRunComplete drains per-phase cleanup events until
// EventRunComplete arrives, returning the terminal event and the list
// of phase events that preceded it. Tests use this to pin the terminal
// event without coupling to the exact intermediate emissions a 5-phase
// cleanup produces. Fails the test if EventRunComplete does not arrive
// within the timeout.
func (f *agentFixture) waitForRunComplete() (BrokerEvent, []BrokerEvent) {
	f.t.Helper()
	return drainUntilRunComplete(f.t, f.events, 2*time.Second)
}

// drainUntilRunComplete is the channel-agnostic counterpart to
// agentFixture.waitForRunComplete: integration tests that wire their
// own events channel (rather than the fixture's) use this helper to
// drain per-phase cleanup events until EventRunComplete arrives.
// Fails the test (via t.Fatalf) if the terminal event does not show
// up within timeout.
func drainUntilRunComplete(t *testing.T, events <-chan BrokerEvent, timeout time.Duration) (BrokerEvent, []BrokerEvent) {
	t.Helper()
	deadline := time.After(timeout)
	var phases []BrokerEvent
	for {
		select {
		case e := <-events:
			if e.Type == EventRunComplete {
				return e, phases
			}
			phases = append(phases, e)
		case <-deadline:
			t.Fatalf("timed out waiting for EventRunComplete; saw phases: %v", phases)
			return BrokerEvent{}, phases
		}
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

	terminal, phases := f.waitForRunComplete()
	assert.Equal(t, runID, terminal.TaskID)
	assert.Equal(t, ticketID, terminal.TicketID)

	// All four phase events must precede EventRunComplete in order.
	phaseTypes := make([]BrokerEventType, 0, len(phases))
	for _, p := range phases {
		phaseTypes = append(phaseTypes, p.Type)
	}
	assert.Equal(t, []BrokerEventType{
		EventTicketClosed,
		EventKnowledgePersisted,
		EventWorktreeReaped,
		EventMainSynced,
	}, phaseTypes,
		"every cleanup phase must emit its event in order before EventRunComplete")

	// Each per-phase event must carry a non-negative CleanupDuration —
	// the plan's "durations in articles are plausible" guard. Equal to 0
	// is acceptable on a fast test runner; negative is the regression.
	for _, p := range phases {
		assert.GreaterOrEqual(t, p.CleanupDuration, time.Duration(0),
			"phase %q must report a non-negative CleanupDuration", p.CleanupPhase)
		assert.NotEmpty(t, p.CleanupPhase, "phase event must carry CleanupPhase name")
	}

	// Ticket closed exactly once.
	assert.Equal(t, []string{ticketID}, f.closer.closed, "ticket should be closed once")

	// Knowledge article reposted to the knowledge newsgroup, plus one
	// observability article per phase posted to the cleanup newsgroup.
	cleanupNG := cleanupNewsgroup("honeycomb")
	knowledgePosts, cleanupPosts := 0, 0
	for _, post := range f.poster.posts {
		switch {
		case strings.Contains(post, "Newsgroups: "+protocol.KnowledgeNewsgroup("honeycomb")):
			knowledgePosts++
		case strings.Contains(post, "Newsgroups: "+cleanupNG):
			cleanupPosts++
		}
	}
	assert.Equal(t, 1, knowledgePosts,
		"knowledge article should be reposted to knowledge newsgroup exactly once")
	assert.Equal(t, 4, cleanupPosts,
		"each of the four cleanup phases must post one observability article to %s", cleanupNG)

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
		CleanupStateWorktreeReaped,
		CleanupStateMainSynced,
		CleanupStateComplete,
	}, states)

	// Phase 4 — host main fast-forward — must have fired exactly once.
	f.reaper.mu.Lock()
	syncCalls := f.reaper.syncMainCalls
	f.reaper.mu.Unlock()
	assert.Equal(t, 1, syncCalls,
		"SyncMain must run once per cleanup cycle so the host main is fast-forwarded after every merged run")
}

// TestMergeCleanupAgent_EmitUsesRecordFields pins the Copilot nit on
// the emit site: the retry ticker synthesises EventPRMerged carrying
// only TaskID, and any observer that forwarded a merge from upstream
// may have stale State/Stage. EventRunComplete must carry the values
// from the loaded RunRecord — that's the authoritative snapshot taken
// at handle time — so downstream consumers never see a zero-valued
// TicketID/State/Stage on retry-driven completions.
func TestMergeCleanupAgent_EmitUsesRecordFields(t *testing.T) {
	f := newAgentFixture(t)
	runID := "run-retry"
	recordTicket := "bd-99"
	f.store.setRecord(RunRecord{
		RunID: runID, TicketID: recordTicket,
		State: task.StateCompleted, Stage: protocol.StageCompound,
	})
	compoundMsgID := "<compound-retry@honeycomb.local>"
	f.store.setHistory(runID, []StageRecord{{
		RunID: runID, Stage: protocol.StageCompound,
		ResultMessageID: compoundMsgID, ExitCode: 0,
		StartedAt: time.Now().Add(-time.Minute), EndedAt: time.Now(),
	}})
	f.fetcher.articles[compoundMsgID] = protocol.Article{
		From: "agent@honeycomb.local", Newsgroups: "honeycomb.honeycomb.knowledge",
		Subject: "Pattern", MessageID: compoundMsgID, Date: time.Now().Format(time.RFC1123Z),
		Stage: protocol.StageCompound, RunID: runID, TicketID: recordTicket,
		Status: protocol.StatusComplete, Repo: "honeycomb",
		KnowledgeType: protocol.KnowledgeTypePattern, Body: "KNOWLEDGE_TYPE: Pattern\n\nx\n",
	}

	stop := f.runAgent()
	defer stop()

	// Bare merge event — the shape the retry ticker produces. No
	// TicketID, zero-valued Stage/State.
	f.observer.ch <- BrokerEvent{
		Type:      EventPRMerged,
		TaskID:    runID,
		Timestamp: time.Now(),
	}

	e, _ := f.waitForRunComplete()
	assert.Equal(t, runID, e.TaskID)
	assert.Equal(t, recordTicket, e.TicketID,
		"TicketID must come from the loaded record, not the inbound event")
	assert.Equal(t, task.StateCompleted, e.State,
		"State must come from the loaded record so retry-driven completions are fully-formed")
	assert.Equal(t, protocol.StageCompound, e.Stage,
		"Stage must come from the loaded record so retry-driven completions are fully-formed")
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

	// Drain the per-phase events the agent emits before EventRunComplete.
	// Resuming from CleanupStateKnowledgePersisted re-runs phases 3 and 4
	// (worktree reap, main sync), so two phase events fire before the
	// terminal EventRunComplete. The final event is the run-complete.
	var events []BrokerEventType
	for {
		e := f.waitForEvent()
		events = append(events, e.Type)
		if e.Type == EventRunComplete {
			assert.Equal(t, runID, e.TaskID)
			break
		}
	}
	assert.Equal(t, []BrokerEventType{
		EventWorktreeReaped,
		EventMainSynced,
		EventRunComplete,
	}, events,
		"resuming from CleanupStateKnowledgePersisted must re-run phases 3 and 4 only")

	// Phase 1 and 2 should have been skipped.
	assert.Empty(t, f.closer.closed, "ticket close should not fire on resume past phase 1")
	for _, post := range f.poster.posts {
		assert.NotContains(t, post, "Newsgroups: "+protocol.KnowledgeNewsgroup("honeycomb"),
			"knowledge repost should not fire on resume past phase 2")
	}
	assert.Equal(t, []string{"honeycomb/" + runID}, f.reaper.removed)
	// Only phases 3-5 state transitions should have been written.
	assert.Equal(t, []setCleanupCall{
		{runID, CleanupStateWorktreeReaped},
		{runID, CleanupStateMainSynced},
		{runID, CleanupStateComplete},
	}, f.store.setCalls)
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

	_, _ = f.waitForRunComplete()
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

	_, _ = f.waitForRunComplete()
	// Phase 2 must skip the knowledge repost because the article is
	// already in the knowledge newsgroup. The cleanup observability
	// path (Phase 1-4 reports) still posts to the cleanup newsgroup,
	// so filter on Newsgroups header to assert only the knowledge
	// newsgroup saw no traffic.
	for _, post := range f.poster.posts {
		assert.NotContains(t, post, "Newsgroups: "+protocol.KnowledgeNewsgroup("honeycomb"),
			"no repost expected when article is already in knowledge newsgroup")
	}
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

	_, _ = f.waitForRunComplete()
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

// TestMergeCleanupAgent_SyncMainFailure_HaltsPhase4 pins the contract
// for Phase 4: a real `git checkout` / `git pull` failure (broken git
// config, dirty operator checkout, non-fast-forward divergence) must
// keep the persisted CleanupState at WorktreeReaped so the retry
// ticker re-drives the sync rather than silently advancing to Complete
// as if the host main were already up-to-date. The cleanup contract
// for Phases 1-3 is unchanged: ticket close, knowledge repost, and
// worktree reap have all already landed when SyncMain fails, and the
// pre-Phase-4 state-write attempts are preserved on the fixture.
func TestMergeCleanupAgent_SyncMainFailure_HaltsPhase4(t *testing.T) {
	f := newAgentFixture(t)
	runID := "run-syncfail"
	f.store.setRecord(RunRecord{
		RunID: runID, TicketID: "bd-sync",
		State: task.StateCompleted, Stage: protocol.StageCompound,
		// Pre-seed past Phases 1-3 so the only phase that can run is 4.
		MergeCleanupState: CleanupStateWorktreeReaped,
	})
	f.reaper.syncMainErr = errors.New("fatal: Not possible to fast-forward, aborting.")

	stop := f.runAgent()
	defer stop()

	f.observer.ch <- mergedEvent(runID, "bd-sync")

	// SyncMain failed — no EventRunComplete must fire and no
	// state-advance to MainSynced may land. Wait a short slice to
	// prove silence.
	select {
	case e := <-f.events:
		t.Fatalf("unexpected event on SyncMain failure: %+v", e)
	case <-time.After(200 * time.Millisecond):
	}

	// SyncMain was called exactly once — the agent must not retry the
	// failing phase from inside a single handleMerge invocation; that
	// is the retry ticker's job.
	f.reaper.mu.Lock()
	syncCalls := f.reaper.syncMainCalls
	f.reaper.mu.Unlock()
	assert.Equal(t, 1, syncCalls,
		"SyncMain must be invoked once per handleMerge cycle even on failure")

	// State must NOT have advanced past WorktreeReaped — otherwise the
	// next retry would think Phase 4 already ran. Phases 1-3 were
	// pre-seeded, so the only state-write attempted by this cycle
	// would have been to MainSynced; that attempt must have been
	// blocked by the SyncMain error.
	assert.Empty(t, f.store.setCalls,
		"no state mutation when SyncMain fails — the persisted marker must stay at WorktreeReaped")

	got, err := f.store.Get(context.Background(), runID)
	require.NoError(t, err)
	assert.Equal(t, CleanupStateWorktreeReaped, got.MergeCleanupState,
		"persisted state must stay at WorktreeReaped so the retry ticker re-drives Phase 4")
}

// TestMergeCleanupAgent_ResumesFromMainSynced pins the agent's behaviour
// when a previous cycle reached CleanupStateMainSynced but failed to
// flip the final marker to Complete (Dolt hiccup between Phase 4 and
// the terminal write). The retry must NOT re-run any of Phases 1-4 —
// every external side effect already landed — and must drive only the
// final Complete transition + EventRunComplete.
func TestMergeCleanupAgent_ResumesFromMainSynced(t *testing.T) {
	f := newAgentFixture(t)
	runID := "run-resume-mainsynced"
	f.store.setRecord(RunRecord{
		RunID: runID, TicketID: "bd-resume",
		State: task.StateCompleted, Stage: protocol.StageCompound,
		MergeCleanupState: CleanupStateMainSynced,
	})

	stop := f.runAgent()
	defer stop()

	f.observer.ch <- mergedEvent(runID, "bd-resume")

	terminal, phases := f.waitForRunComplete()
	assert.Equal(t, runID, terminal.TaskID)
	assert.Empty(t, phases,
		"resuming from CleanupStateMainSynced must not re-emit any phase event — the only outstanding work is the Complete flip")

	assert.Empty(t, f.closer.closed, "ticket close must not re-run on resume past phase 1")
	assert.Empty(t, f.reaper.removed, "worktree reap must not re-run on resume past phase 3")
	f.reaper.mu.Lock()
	syncCalls := f.reaper.syncMainCalls
	f.reaper.mu.Unlock()
	assert.Equal(t, 0, syncCalls,
		"SyncMain must not re-run on resume past phase 4")
	assert.Equal(t, []setCleanupCall{
		{runID, CleanupStateComplete},
	}, f.store.setCalls)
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

	terminal, _ := f.waitForRunComplete()
	assert.Equal(t, EventRunComplete, terminal.Type,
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

// blockingCloser is a TicketCloser that blocks every Close call on the
// gate channel until the test releases it, and signals entered the
// first time a call enters. Tests use it to park Phase 1 in flight so
// they can race the Run-ctx cancel against the external call.
type blockingCloser struct {
	mu        sync.Mutex
	closed    []string
	gate      chan struct{}
	entered   chan struct{}
	enterOnce sync.Once
}

func (c *blockingCloser) Close(_ context.Context, ticketID string) error {
	c.enterOnce.Do(func() { close(c.entered) })
	<-c.gate
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = append(c.closed, ticketID)
	return nil
}

// ctxRecordingStore wraps cleanupAgentRunStore to capture the
// ctx.Err() observed at each SetMergeCleanupState call. The
// shutdown-race test uses the recorded errors to prove that
// handleMerge shields its state writes from Run-ctx cancellation.
type ctxRecordingStore struct {
	*cleanupAgentRunStore
	ctxMu   sync.Mutex
	ctxErrs []error
}

func (s *ctxRecordingStore) SetMergeCleanupState(ctx context.Context, runID string, state CleanupState) error {
	s.ctxMu.Lock()
	s.ctxErrs = append(s.ctxErrs, ctx.Err())
	s.ctxMu.Unlock()
	return s.cleanupAgentRunStore.SetMergeCleanupState(ctx, runID, state)
}

// TestMergeCleanupAgent_ShutdownMidCleanup_PersistsStateAfterCancel is
// a regression guard for a correctness defect surfaced during review:
// pipeline.Cleanup cancels the agent's Run ctx before waiting for Run
// to drain, so handleMerge can land mid-phase with a cancelled ctx. If
// the state writes used that ctx unchanged, the external side effect
// (e.g. `gh issue close`) would succeed and the companion
// SetMergeCleanupState write would fail with context.Canceled; on the
// next startup, the agent would then retry an already-mutated phase.
//
// The test cancels the Run ctx while Phase 1 is blocked inside the
// closer, then asserts that every SetMergeCleanupState call received a
// ctx whose Err() was nil (the handleMerge shield held) and that the
// final persisted state is CleanupStateComplete (a resume-on-startup
// would have nothing to do).
func TestMergeCleanupAgent_ShutdownMidCleanup_PersistsStateAfterCancel(t *testing.T) {
	observer := NewObserver(4)
	store := &ctxRecordingStore{cleanupAgentRunStore: newCleanupStore()}
	fetcher := &cleanupAgentFetcher{articles: map[string]protocol.Article{}}
	reaper := &cleanupAgentReaper{errForOnce: map[string]error{}}

	runID := "run-shutdown"
	ticketID := "bd-101"
	store.setRecord(RunRecord{
		RunID: runID, TicketID: ticketID,
		State: task.StateCompleted, Stage: protocol.StageCompound,
	})
	// No compound history → Phase 2 advances to KnowledgePersisted
	// without fetching an article; reaper.errForOnce is empty so Phase
	// 3 succeeds at once. Phase 1's closer is the only blocker, which
	// is exactly the point: we want cancellation to land while a
	// detached external call is still in flight so the shield is
	// exercised at the point the regression used to strike.

	closer := &blockingCloser{
		gate:    make(chan struct{}),
		entered: make(chan struct{}),
	}

	// Buffered for every phase event (4) plus EventRunComplete (1).
	// A smaller channel would block reportPhase's emit and stall the
	// agent goroutine before the handleMerge shield is exercised.
	events := make(chan BrokerEvent, 8)
	agent, err := NewMergeCleanupAgent(
		observer, store, fetcher, reaper,
		func(e BrokerEvent) { events <- e },
		"honeycomb",
		WithMergeCleanupTicketCloser(closer),
	)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		_ = agent.Run(ctx)
		close(done)
	}()

	observer.ch <- mergedEvent(runID, ticketID)

	// Wait for the closer to be entered — Phase 1 is now in flight.
	select {
	case <-closer.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Phase 1 to enter the closer")
	}

	// Cancel the Run ctx while Phase 1 is blocked inside the closer.
	// Without the handleMerge shield, the subsequent state writes
	// would fail with context.Canceled. Match the ordering used by
	// pipeline.Cleanup (cancel → drain), but drain after releasing
	// the closer so handleMerge can actually finish.
	cancel()

	// Release the closer so handleMerge can continue through the
	// remaining phases. The shield should keep the state writes on a
	// live ctx.
	close(closer.gate)

	// Drain events until EventRunComplete arrives — the full sequence
	// must land despite the mid-phase cancel.
	terminalDeadline := time.After(3 * time.Second)
	var saw []BrokerEventType
	for {
		select {
		case e := <-events:
			saw = append(saw, e.Type)
			if e.Type == EventRunComplete {
				assert.Equal(t, runID, e.TaskID)
				goto drained
			}
		case <-terminalDeadline:
			t.Fatalf("expected EventRunComplete despite shutdown mid-phase; saw %v", saw)
		}
	}
drained:

	// Run goroutine must drain — pipeline.Cleanup blocks on this.
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return after cancel + handleMerge completion")
	}

	// Every SetMergeCleanupState call must have seen a ctx.Err()==nil.
	// A non-nil Err here is the regression — shutdown tore down the
	// state write alongside the external side effect. With the
	// 5-phase pipeline (4 phases each followed by a state advance,
	// plus the final flip from MainSynced → Complete) the shield must
	// hold across all five writes.
	store.ctxMu.Lock()
	recorded := append([]error(nil), store.ctxErrs...)
	store.ctxMu.Unlock()
	require.Len(t, recorded, 5,
		"expected five SetMergeCleanupState calls (four phase advances + the final flip to Complete); got %d", len(recorded))
	for i, got := range recorded {
		assert.NoError(t, got,
			"SetMergeCleanupState call %d ran on a cancelled ctx; the handleMerge shield is broken", i)
	}

	// Final state must be Complete so a resume-on-startup finds
	// nothing to retry.
	record, err := store.Get(context.Background(), runID)
	require.NoError(t, err)
	assert.Equal(t, CleanupStateComplete, record.MergeCleanupState,
		"state must reach Complete so the next startup does not retry a mutated phase")
}

// integrationRunStore is the subset of RunStore the end-to-end
// integration tests exercise: a RunRecord map with read/upsert, plus
// the compound StageHistory the agent's Phase 2 walks. Enough methods
// to back a real PRPollerSink + Translator + MergeCleanupAgent
// pipeline end-to-end without touching Dolt.
type integrationRunStore struct {
	NoopRunStore
	mu      sync.Mutex
	records map[string]RunRecord
	history map[string][]StageRecord
}

func newIntegrationRunStore() *integrationRunStore {
	return &integrationRunStore{
		records: make(map[string]RunRecord),
		history: make(map[string][]StageRecord),
	}
}

func (s *integrationRunStore) Upsert(_ context.Context, r RunRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	// Mirror the DoltStore's COALESCE behaviour for pr_state /
	// merge_cleanup_state so a poller-driven Upsert doesn't clobber
	// the agent's progress marker. The real Dolt path handles this
	// via ON DUPLICATE KEY UPDATE COALESCE; the in-memory store must
	// match or tests would diverge from production.
	if existing, ok := s.records[r.RunID]; ok {
		if r.PRState.IsZero() {
			r.PRState = existing.PRState
		}
		if r.MergeCleanupState == CleanupStatePending {
			r.MergeCleanupState = existing.MergeCleanupState
		}
	}
	s.records[r.RunID] = r
	return nil
}

func (s *integrationRunStore) Active(_ context.Context) ([]RunRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]RunRecord, 0, len(s.records))
	for _, r := range s.records {
		if !isTerminalState(r.State) {
			out = append(out, r)
		}
	}
	return out, nil
}

func (s *integrationRunStore) Get(_ context.Context, runID string) (RunRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.records[runID]
	if !ok {
		return RunRecord{}, ErrRunNotFound
	}
	return r, nil
}

func (s *integrationRunStore) SetMergeCleanupState(_ context.Context, runID string, state CleanupState) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.records[runID]
	if !ok {
		return ErrRunNotFound
	}
	r.MergeCleanupState = state
	s.records[runID] = r
	return nil
}

func (s *integrationRunStore) StageHistory(_ context.Context, runID string) ([]StageRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.history[runID], nil
}

func (s *integrationRunStore) RunsNeedingCleanup(_ context.Context) ([]RunRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]RunRecord, 0, len(s.records))
	for _, r := range s.records {
		if r.MergeCleanupState == CleanupStateComplete {
			continue
		}
		out = append(out, r)
	}
	return out, nil
}

func (s *integrationRunStore) setRecord(r RunRecord) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.records[r.RunID] = r
}

func (s *integrationRunStore) setHistory(runID string, recs []StageRecord) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.history[runID] = recs
}

// integrationPRClient is a minimal github.PRClient that scripts a
// branch-to-snapshot response. The end-to-end integration tests use
// it to drive a real github.Poller against the real PRPollerSink
// without touching gh or the network.
type integrationPRClient struct {
	mu        sync.Mutex
	byBranch  map[string]github.PRSnapshot
	byNumber  map[int]github.PRSnapshot
	listCalls int
	viewCalls int
}

func (c *integrationPRClient) setSnapshot(branch string, snap github.PRSnapshot) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.byBranch == nil {
		c.byBranch = make(map[string]github.PRSnapshot)
	}
	if c.byNumber == nil {
		c.byNumber = make(map[int]github.PRSnapshot)
	}
	c.byBranch[branch] = snap
	c.byNumber[snap.Number] = snap
}

func (c *integrationPRClient) ListPRs(_ context.Context, branch string) ([]github.PRSnapshot, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.listCalls++
	snap, ok := c.byBranch[branch]
	if !ok {
		return nil, nil
	}
	return []github.PRSnapshot{snap}, nil
}

func (c *integrationPRClient) ViewPR(_ context.Context, number int) (github.PRSnapshot, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.viewCalls++
	snap, ok := c.byNumber[number]
	if !ok {
		return github.PRSnapshot{}, fmt.Errorf("no view pr for number %d", number)
	}
	return snap, nil
}

// TestMergeCleanupAgent_Integration_CompletedRunPRMergedDrivesCleanup
// is the end-to-end correctness guard the previous review demanded:
// it drives the real PRPollerSink + Translator + MergeCleanupAgent
// pipeline to prove that a terminal-state run whose PR later merges
// still reaches CleanupStateComplete. Before the fix, the poller's
// Active-only filter would have excluded the completed run, so
// EventPRMerged would never reach the agent. This test fails without
// the prpoller.ActiveRuns change.
func TestMergeCleanupAgent_Integration_CompletedRunPRMergedDrivesCleanup(t *testing.T) {
	runID := "run-integration-merged"
	ticketID := "bd-integration-1"
	branch := branchForRun(runID)

	store := newIntegrationRunStore()
	// The pipeline has already shipped (State=Completed) and the poller
	// has previously observed the PR as OPEN. That is the exact
	// scenario the old ActiveRuns filter excluded — the review's fail
	// case: completed task + open PR = never polled again.
	store.setRecord(RunRecord{
		RunID: runID, TicketID: ticketID,
		State: task.StateCompleted, Stage: protocol.StageCompound,
		PRState: PRState{
			PRNumber:          42,
			LastState:         string(github.PRStateOpen),
			LastObservedUpdAt: time.Date(2026, 4, 22, 10, 0, 0, 0, time.UTC),
		},
	})
	compoundMsgID := "<compound-integration-merged@honeycomb.local>"
	store.setHistory(runID, []StageRecord{{
		RunID: runID, Stage: protocol.StageCompound,
		ResultMessageID: compoundMsgID, ExitCode: 0,
		StartedAt: time.Now().Add(-time.Minute),
		EndedAt:   time.Now(),
	}})

	observer := NewObserver(16)
	fetcher := &cleanupAgentFetcher{articles: map[string]protocol.Article{
		compoundMsgID: {
			Newsgroups:    protocol.KnowledgeNewsgroup("honeycomb"),
			MessageID:     compoundMsgID,
			KnowledgeType: protocol.KnowledgeTypePattern,
			Body:          "already in knowledge newsgroup",
		},
	}}
	closer := &cleanupAgentCloser{}
	reaper := &cleanupAgentReaper{errForOnce: map[string]error{}}
	events := make(chan BrokerEvent, 16)

	// Wire the real PRPollerSink to the Observer so Translator events
	// flow to the MergeCleanupAgent exactly as they would in
	// production. This is the integration coverage the review asked
	// for — no synthetic events short-circuit the path under test.
	emit := func(e BrokerEvent) { observer.ch <- e }
	sink := NewPRPollerSink(store, emit)

	// Fake gh client returns a MERGED snapshot for the run's branch.
	// ListPRs → 1 result with statusCheckRollup; the poller's short-
	// circuit logic sees a new updatedAt so it calls ViewPR next.
	mergedAt := time.Date(2026, 4, 22, 11, 0, 0, 0, time.UTC)
	client := &integrationPRClient{}
	client.setSnapshot(branch, github.PRSnapshot{
		Number:         42,
		State:          github.PRStateMerged,
		URL:            "https://example/pr/42",
		UpdatedAt:      mergedAt,
		MergeCommitOID: "abcdef0123456789",
	})

	agent, err := NewMergeCleanupAgent(
		observer, store, fetcher, reaper,
		func(e BrokerEvent) { events <- e },
		"honeycomb",
		WithMergeCleanupTicketCloser(closer),
		// Disable the retry ticker for this test — we want to prove
		// the poller-driven path works end-to-end, not the retry.
		WithMergeCleanupRetryInterval(0),
	)
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	done := make(chan struct{})
	go func() {
		_ = agent.Run(ctx)
		close(done)
	}()

	// Poll once through the real github.Poller → PRPollerSink →
	// Translator → Observer → MergeCleanupAgent path. A merged PR on
	// top of the persisted OPEN snapshot emits EventPRMerged.
	poller := github.NewPoller(client, sink)
	require.NoError(t, poller.Poll(ctx))

	terminal, _ := drainUntilRunComplete(t, events, 2*time.Second)
	assert.Equal(t, runID, terminal.TaskID,
		"EventRunComplete must carry the run id from the loaded record")

	// Confirm the agent actually did the work (not just fired the
	// event). Tickets closed, worktree reaped, state persisted.
	assert.Equal(t, []string{ticketID}, closer.closed)
	assert.Equal(t, []string{branch}, reaper.removed)
	// Phase 4 — host main fast-forward — must have run as part of the
	// integration cycle.
	reaper.mu.Lock()
	syncCalls := reaper.syncMainCalls
	reaper.mu.Unlock()
	assert.GreaterOrEqual(t, syncCalls, 1,
		"SyncMain must be called at least once so the host main is fast-forwarded after the merged run")

	got, err := store.Get(ctx, runID)
	require.NoError(t, err)
	assert.Equal(t, CleanupStateComplete, got.MergeCleanupState)
	assert.Equal(t, string(github.PRStateMerged), got.PRState.LastState,
		"poller must have persisted the MERGED snapshot")

	cancel()
	<-done
}

// TestMergeCleanupAgent_Integration_RetryTickRecoversStuckCleanup
// proves the retry path the review called out as missing. A run is
// pre-seeded in CleanupStateTicketClosed (as if Phase 1 succeeded on
// a previous invocation that then died before Phase 2 could land),
// with PRState.LastState already MERGED. No EventPRMerged will ever
// fire again — the translator only emits it on the OPEN -> MERGED
// edge. Without reprocessStuck, the run is wedged. With it, the
// ticker rediscovers the stuck cleanup and drives it to completion.
func TestMergeCleanupAgent_Integration_RetryTickRecoversStuckCleanup(t *testing.T) {
	runID := "run-integration-stuck"
	ticketID := "bd-integration-2"
	branch := branchForRun(runID)

	store := newIntegrationRunStore()
	// Pre-seed mid-cleanup state: Phase 1 (ticket close) is done, but
	// Phase 2 (knowledge persist) and Phase 3 (worktree reap) are not.
	// The PR's persisted LastState is MERGED so no further
	// EventPRMerged will be emitted by the translator.
	store.setRecord(RunRecord{
		RunID: runID, TicketID: ticketID,
		State: task.StateCompleted, Stage: protocol.StageCompound,
		MergeCleanupState: CleanupStateTicketClosed,
		PRState: PRState{
			PRNumber:  99,
			LastState: string(github.PRStateMerged),
		},
	})
	// No compound StageHistory — Phase 2 short-circuits (advances to
	// KnowledgePersisted without an NNTP round-trip).

	observer := NewObserver(4)
	fetcher := &cleanupAgentFetcher{articles: map[string]protocol.Article{}}
	closer := &cleanupAgentCloser{} // should NOT be called — Phase 1 already done
	reaper := &cleanupAgentReaper{errForOnce: map[string]error{}}
	// Buffered for every cleanup phase event (4) plus EventRunComplete (1)
	// with headroom — a tighter buffer would block reportPhase's emit
	// and stall the agent goroutine.
	events := make(chan BrokerEvent, 16)

	agent, err := NewMergeCleanupAgent(
		observer, store, fetcher, reaper,
		func(e BrokerEvent) { events <- e },
		"honeycomb",
		WithMergeCleanupTicketCloser(closer),
		// Aggressive tick so the test finishes in a few ms. The
		// ticker is the component under test: every tick calls
		// RunsNeedingCleanup, filters on PRState.LastState=MERGED,
		// and synthesises an EventPRMerged for each stuck run.
		WithMergeCleanupRetryInterval(10*time.Millisecond),
	)
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	done := make(chan struct{})
	go func() {
		_ = agent.Run(ctx)
		close(done)
	}()

	terminal, _ := drainUntilRunComplete(t, events, 2*time.Second)
	assert.Equal(t, runID, terminal.TaskID,
		"retry tick must re-drive stuck cleanup to completion without a fresh EventPRMerged")

	// Phase 1 was already complete in the pre-seeded state — the
	// retry must not re-close the ticket.
	assert.Empty(t, closer.closed,
		"retry must not redo Phase 1 when MergeCleanupState is already TicketClosed")
	// Phase 3 ran because the retry tick picked the run up.
	assert.Equal(t, []string{branch}, reaper.removed)
	// Phase 4 also ran — SyncMain must be invoked exactly once on the
	// recovery path so the host main is fast-forwarded.
	reaper.mu.Lock()
	syncCalls := reaper.syncMainCalls
	reaper.mu.Unlock()
	assert.Equal(t, 1, syncCalls,
		"retry must drive the recovery all the way through Phase 4 (host main sync)")

	got, err := store.Get(ctx, runID)
	require.NoError(t, err)
	assert.Equal(t, CleanupStateComplete, got.MergeCleanupState)

	cancel()
	<-done
}

// TestMergeCleanupAgent_Integration_RetryTickSkipsUnmergedRuns guards
// against the retry loop triggering cleanup for runs whose PR never
// merged. The cleanup contract only applies to MERGED PRs; a run in
// CleanupStatePending with an OPEN PR (or no PR at all) must stay
// untouched by the ticker.
func TestMergeCleanupAgent_Integration_RetryTickSkipsUnmergedRuns(t *testing.T) {
	store := newIntegrationRunStore()

	// Run with an OPEN PR — must NOT be re-driven.
	store.setRecord(RunRecord{
		RunID: "run-open", TicketID: "bd-open",
		State: task.StateRunning, Stage: protocol.StageCompound,
		PRState: PRState{PRNumber: 10, LastState: string(github.PRStateOpen)},
	})
	// Run with no PR observed yet — must NOT be re-driven.
	store.setRecord(RunRecord{
		RunID: "run-nopr", TicketID: "bd-nopr",
		State: task.StateCompleted, Stage: protocol.StageCompound,
	})
	// Run with MERGED PR and cleanup already complete — must NOT be
	// re-driven (nothing left to do).
	store.setRecord(RunRecord{
		RunID: "run-done", TicketID: "bd-done",
		State: task.StateCompleted, Stage: protocol.StageCompound,
		MergeCleanupState: CleanupStateComplete,
		PRState:           PRState{PRNumber: 20, LastState: string(github.PRStateMerged)},
	})

	observer := NewObserver(4)
	fetcher := &cleanupAgentFetcher{articles: map[string]protocol.Article{}}
	closer := &cleanupAgentCloser{}
	reaper := &cleanupAgentReaper{errForOnce: map[string]error{}}
	// Buffered for every cleanup phase event (4) plus EventRunComplete (1)
	// with headroom — a tighter buffer would block reportPhase's emit
	// and stall the agent goroutine.
	events := make(chan BrokerEvent, 16)

	agent, err := NewMergeCleanupAgent(
		observer, store, fetcher, reaper,
		func(e BrokerEvent) { events <- e },
		"honeycomb",
		WithMergeCleanupTicketCloser(closer),
		WithMergeCleanupRetryInterval(10*time.Millisecond),
	)
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	done := make(chan struct{})
	go func() {
		_ = agent.Run(ctx)
		close(done)
	}()

	// Give the ticker a few periods to fire. Any activity would
	// surface as an EventRunComplete or a closer/reaper side effect.
	select {
	case e := <-events:
		t.Fatalf("retry tick produced unexpected event: %+v", e)
	case <-time.After(150 * time.Millisecond):
	}

	assert.Empty(t, closer.closed, "ticker must not close tickets for unmerged/already-clean runs")
	assert.Empty(t, reaper.removed, "ticker must not reap worktrees for unmerged/already-clean runs")

	cancel()
	<-done
}

// TestMergeCleanupAgent_ActiveRunMerge_SkipsCleanup is a regression
// guard for the correctness defect flagged by the previous review: a
// PR that merges while the run is still in a non-terminal task state
// must NOT trigger cleanup. EventPRMerged fires on every OPEN->MERGED
// transition regardless of run state; phases 1-3 (ticket close,
// knowledge repost, worktree reap) would destroy the in-flight
// pipeline's working directory if they ran under a StateRunning /
// StateGated / StateQueued / StateRouting run.
//
// The agent's only correct response to a premature merge is to log
// and defer — the retry ticker re-evaluates every persisted-merged
// run on each period, so the cleanup fires naturally once the
// pipeline reaches a terminal state. The table covers every
// non-terminal state the task state machine can enter so we catch
// future additions (e.g. a new StateReviewing) at test time.
func TestMergeCleanupAgent_ActiveRunMerge_SkipsCleanup(t *testing.T) {
	cases := []struct {
		name  string
		state task.State
	}{
		{"queued", task.StateQueued},
		{"running", task.StateRunning},
		{"gated", task.StateGated},
		{"routing", task.StateRouting},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newAgentFixture(t)
			runID := "run-active-" + string(tc.state)
			ticketID := "bd-active-" + string(tc.state)
			f.store.setRecord(RunRecord{
				RunID: runID, TicketID: ticketID,
				State: tc.state, Stage: protocol.StageImplement,
			})

			stop := f.runAgent()
			defer stop()

			f.observer.ch <- BrokerEvent{
				Type:      EventPRMerged,
				TaskID:    runID,
				TicketID:  ticketID,
				Stage:     protocol.StageImplement,
				State:     tc.state,
				Timestamp: time.Now(),
			}

			// No EventRunComplete must fire — waiting a short slice
			// proves silence rather than timeout.
			select {
			case e := <-f.events:
				t.Fatalf("unexpected event for active-run merge: %+v", e)
			case <-time.After(200 * time.Millisecond):
			}
			assert.Empty(t, f.closer.closed,
				"ticket must not be closed while run is %s", tc.state)
			assert.Empty(t, f.reaper.removed,
				"worktree must not be reaped while run is %s", tc.state)
			assert.Empty(t, f.store.setCalls,
				"cleanup state must not advance while run is %s", tc.state)

			got, err := f.store.Get(context.Background(), runID)
			require.NoError(t, err)
			assert.Equal(t, CleanupStatePending, got.MergeCleanupState,
				"cleanup state must stay Pending while run is %s", tc.state)
		})
	}
}

// TestMergeCleanupAgent_RetryTickSkipsActiveRunMerge complements the
// observer-driven guard above by proving the retry ticker path is
// also safe: a run whose PRState is persisted as MERGED but whose
// task State is still non-terminal must stay untouched by the ticker.
// reprocessStuck synthesises EventPRMerged from persisted state
// alone, so without the terminal-state gate in handleMerge, the
// ticker would re-drive cleanup every period against an active
// pipeline — a compounding failure, not a one-shot one.
func TestMergeCleanupAgent_RetryTickSkipsActiveRunMerge(t *testing.T) {
	store := newIntegrationRunStore()
	store.setRecord(RunRecord{
		RunID: "run-active-merged", TicketID: "bd-active-merged",
		State: task.StateRunning, Stage: protocol.StageImplement,
		// Persisted PR is MERGED so reprocessStuck will synthesise
		// an EventPRMerged on every tick. The terminal-state gate
		// in handleMerge must block the cleanup from running while
		// State is still non-terminal.
		PRState: PRState{
			PRNumber:  55,
			LastState: string(github.PRStateMerged),
		},
	})

	observer := NewObserver(4)
	fetcher := &cleanupAgentFetcher{articles: map[string]protocol.Article{}}
	closer := &cleanupAgentCloser{}
	reaper := &cleanupAgentReaper{errForOnce: map[string]error{}}
	// Buffered for every cleanup phase event (4) plus EventRunComplete (1)
	// with headroom — a tighter buffer would block reportPhase's emit
	// and stall the agent goroutine.
	events := make(chan BrokerEvent, 16)

	agent, err := NewMergeCleanupAgent(
		observer, store, fetcher, reaper,
		func(e BrokerEvent) { events <- e },
		"honeycomb",
		WithMergeCleanupTicketCloser(closer),
		WithMergeCleanupRetryInterval(10*time.Millisecond),
	)
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	done := make(chan struct{})
	go func() {
		_ = agent.Run(ctx)
		close(done)
	}()

	// Let the ticker fire a handful of times. Any activity (event,
	// close, reap) means the terminal-state gate leaked.
	select {
	case e := <-events:
		t.Fatalf("retry tick produced unexpected event for active run: %+v", e)
	case <-time.After(150 * time.Millisecond):
	}
	assert.Empty(t, closer.closed,
		"retry tick must not close tickets while run is non-terminal")
	assert.Empty(t, reaper.removed,
		"retry tick must not reap worktrees while run is non-terminal")

	got, err := store.Get(context.Background(), "run-active-merged")
	require.NoError(t, err)
	assert.Equal(t, CleanupStatePending, got.MergeCleanupState,
		"cleanup state must stay Pending across retry ticks while run is non-terminal")

	cancel()
	<-done
}

// phase2StateFailStore wraps cleanupAgentRunStore to fail
// SetMergeCleanupState exactly once when the target state matches
// failOn. Subsequent calls pass through to the underlying store.
// Used to reproduce the post-success / state-write-failure window in
// Phase 2: the external side effect (poster.Post) landed but the
// companion state transition did not, so the next retry needs to
// detect the prior side effect rather than redo it.
type phase2StateFailStore struct {
	*cleanupAgentRunStore
	mu      sync.Mutex
	failOn  CleanupState
	failErr error
	failed  bool
}

func (s *phase2StateFailStore) SetMergeCleanupState(_ context.Context, runID string, state CleanupState) error {
	s.mu.Lock()
	// Record the call on the underlying store even if we are about to
	// fail it — the test inspects setCalls to prove the write was
	// attempted on the first try and not on the second. Use the inner
	// store's mutex directly; embedded-field selector is explicit to
	// avoid ambiguity with phase2StateFailStore.mu on the outer type.
	inner := s.cleanupAgentRunStore
	inner.mu.Lock()
	inner.setCalls = append(inner.setCalls, setCleanupCall{runID, state})
	inner.mu.Unlock()

	if !s.failed && state == s.failOn {
		s.failed = true
		s.mu.Unlock()
		return s.failErr
	}
	s.mu.Unlock()
	// Delegate to the underlying store's record-mutating logic without
	// re-recording the setCall (we already did it above). Inline the
	// mutation that cleanupAgentRunStore.SetMergeCleanupState would
	// perform after the setErr short-circuit.
	inner.mu.Lock()
	defer inner.mu.Unlock()
	r, ok := inner.records[runID]
	if !ok {
		return ErrRunNotFound
	}
	r.MergeCleanupState = state
	inner.records[runID] = r
	return nil
}

// postingFetcherPoster is a test double that couples a poster to a
// fetcher: every successful Post also seeds the fetcher's articles
// map with the posted article, keyed by the Message-ID extracted from
// the formatted wire text. This mirrors a real NNTP substrate where a
// post-then-fetch round-trip resolves the freshly-posted Message-ID
// on subsequent reads — and is the fulcrum of the Phase-2
// idempotency test: once a post lands, the retry path must see the
// deterministic Message-ID already in the substrate and skip the
// second post.
type postingFetcherPoster struct {
	mu      sync.Mutex
	posts   []string
	fetcher *cleanupAgentFetcher
}

func (p *postingFetcherPoster) Post(_ context.Context, article string) (string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.posts = append(p.posts, article)
	msgID := extractHeaderFromWire(article, "Message-ID")
	if msgID != "" && p.fetcher != nil {
		p.fetcher.mu.Lock()
		p.fetcher.articles[msgID] = protocol.Article{
			MessageID:  msgID,
			Newsgroups: extractHeaderFromWire(article, "Newsgroups"),
		}
		p.fetcher.mu.Unlock()
	}
	return msgID, nil
}

// extractHeaderFromWire is a minimal test helper — not a
// production-grade parser, but sufficient for the formatted article
// produced by protocol.FormatArticle in this package's tests.
func extractHeaderFromWire(article, header string) string {
	needle := strings.ToLower(header) + ":"
	for line := range strings.SplitSeq(article, "\r\n") {
		if strings.HasPrefix(strings.ToLower(line), needle) {
			return strings.TrimSpace(strings.SplitN(line, ":", 2)[1])
		}
	}
	return ""
}

// TestMergeCleanupAgent_Phase2PostSucceedsStateWriteFails_NoDoublePost
// is the regression guard for the correctness defect flagged by the
// previous review: Phase 2 was not idempotent under a post-success /
// state-write-failure window. If poster.Post landed the reposted
// article on the substrate and the subsequent
// SetMergeCleanupState(CleanupStateKnowledgePersisted) write failed,
// the run stayed at CleanupStateTicketClosed and the next retry
// posted a second copy with a fresh Message-ID — a silent
// duplicate-post into the knowledge newsgroup.
//
// The fix is a deterministic Message-ID derived from
// (runID, originalCompoundMsgID) so the retry probes NNTP for the
// existence of its own prior repost via Fetch before posting.
// A successful Fetch on that deterministic ID proves the earlier
// attempt landed the side effect; the retry advances state without
// re-posting. A Fetch miss means we have never posted (or the
// substrate lost the article) and we post once.
//
// The test wires a store that fails the first
// SetMergeCleanupState(..., CleanupStateKnowledgePersisted) write and
// a poster that seeds the fetcher with the reposted article on
// success. After the first (failing) cycle and a retry tick, the
// poster must have been called exactly once and the run must reach
// CleanupStateComplete.
func TestMergeCleanupAgent_Phase2PostSucceedsStateWriteFails_NoDoublePost(t *testing.T) {
	runID := "run-phase2-retry"
	ticketID := "bd-phase2"
	compoundMsgID := "<compound-phase2@honeycomb.local>"

	inner := newCleanupStore()
	// Pre-seed past Phase 1. The post-success / state-write-failure
	// window only exists in Phase 2, so start the test at exactly the
	// state a successful Phase 1 would leave the record in.
	inner.setRecord(RunRecord{
		RunID: runID, TicketID: ticketID,
		State: task.StateCompleted, Stage: protocol.StageCompound,
		MergeCleanupState: CleanupStateTicketClosed,
		// Persisted PR is MERGED so the retry ticker's
		// reprocessStuck surfaces this run every tick.
		PRState: PRState{PRNumber: 7, LastState: "merged"},
	})
	inner.setHistory(runID, []StageRecord{{
		RunID: runID, Stage: protocol.StageCompound,
		ResultMessageID: compoundMsgID, ExitCode: 0,
		StartedAt: time.Now().Add(-time.Minute),
		EndedAt:   time.Now(),
	}})

	// The store fails the first SetMergeCleanupState(...,
	// CleanupStateKnowledgePersisted) write. Subsequent writes
	// succeed so Phase 3 and the final Complete transition can land
	// on the retry.
	store := &phase2StateFailStore{
		cleanupAgentRunStore: inner,
		failOn:               CleanupStateKnowledgePersisted,
		failErr:              errors.New("dolt: transient connection drop"),
	}

	fetcher := &cleanupAgentFetcher{articles: map[string]protocol.Article{
		compoundMsgID: {
			// Full set of required fields so FormatArticle succeeds on
			// the repost — a minimal article would trip the header
			// validator and the test would observe "format error",
			// not the idempotency path under test.
			From:          "compound@honeycomb.local",
			Newsgroups:    "honeycomb.honeycomb.pipeline.compound",
			Subject:       "Pattern: phase-2 idempotency",
			MessageID:     compoundMsgID,
			Date:          time.Now().Format(time.RFC1123Z),
			Stage:         protocol.StageCompound,
			RunID:         runID,
			TicketID:      ticketID,
			Status:        protocol.StatusComplete,
			Repo:          "honeycomb",
			KnowledgeType: protocol.KnowledgeTypePattern,
			Body:          "pattern body",
		},
	}}
	// Poster seeds the fetcher on successful post so the retry's
	// existence probe resolves the deterministic Message-ID — exactly
	// what a real NNTP substrate does.
	poster := &postingFetcherPoster{fetcher: fetcher}
	reaper := &cleanupAgentReaper{errForOnce: map[string]error{}}
	// Buffered for every cleanup phase event (4) plus EventRunComplete (1)
	// with headroom — a tighter buffer would block reportPhase's emit
	// and stall the agent goroutine.
	events := make(chan BrokerEvent, 16)

	agent, err := NewMergeCleanupAgent(
		NewObserver(4), store, fetcher, reaper,
		func(e BrokerEvent) { events <- e },
		"honeycomb",
		// No ticket closer: Phase 1 is pre-completed so the closer
		// would never be called, but leaving it nil also proves the
		// retry cycle does not spuriously re-enter Phase 1.
		WithMergeCleanupPoster(poster),
		// Aggressive retry so the test finishes in milliseconds. The
		// first tick fails the state write; the second (or a later)
		// tick must advance through the idempotency-guarded post to
		// Complete without a second Post.
		WithMergeCleanupRetryInterval(10*time.Millisecond),
	)
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	done := make(chan struct{})
	go func() {
		_ = agent.Run(ctx)
		close(done)
	}()

	terminal, _ := drainUntilRunComplete(t, events, 2*time.Second)
	assert.Equal(t, runID, terminal.TaskID,
		"retry must reach EventRunComplete despite first state write failing")

	// The critical assertion: the poster was invoked exactly once for
	// the knowledge-newsgroup repost across both the failing first
	// cycle and the successful retry. A second knowledge-newsgroup
	// Post under a fresh Message-ID is the duplicate-post bug the
	// idempotency guard exists to prevent. The cleanup-newsgroup
	// observability posts (one per phase) are separately
	// dedup-guarded by their own deterministic Message-IDs.
	poster.mu.Lock()
	posts := append([]string(nil), poster.posts...)
	poster.mu.Unlock()
	knowledgePostCount := 0
	for _, p := range posts {
		if strings.Contains(p, "Newsgroups: "+protocol.KnowledgeNewsgroup("honeycomb")) {
			knowledgePostCount++
		}
	}
	assert.Equal(t, 1, knowledgePostCount,
		"knowledge-newsgroup poster must be invoked exactly once across the failing cycle and retry; a second post is the duplicate-post regression")

	// The first SetMergeCleanupState(KnowledgePersisted) attempt
	// failed; the retry's attempt succeeded, then Complete landed.
	// setCalls therefore records the attempted-but-failed write, the
	// succeeded retry, and the terminal Complete.
	inner.mu.Lock()
	calls := append([]setCleanupCall(nil), inner.setCalls...)
	inner.mu.Unlock()
	require.GreaterOrEqual(t, len(calls), 3,
		"expected at least 3 set-state calls (failed KnowledgePersisted, succeeded KnowledgePersisted, Complete); got %d", len(calls))
	// The first KnowledgePersisted call is the one that failed.
	assert.Equal(t, CleanupStateKnowledgePersisted, calls[0].state,
		"first set-state attempt must target KnowledgePersisted")
	// Somewhere later, KnowledgePersisted is attempted again and
	// succeeds; Complete lands after it.
	var sawSuccessfulPersisted, sawComplete bool
	for _, c := range calls[1:] {
		switch c.state {
		case CleanupStateKnowledgePersisted:
			sawSuccessfulPersisted = true
		case CleanupStateComplete:
			sawComplete = true
		}
	}
	assert.True(t, sawSuccessfulPersisted,
		"retry must re-attempt the KnowledgePersisted state write")
	assert.True(t, sawComplete,
		"retry must advance all the way to CleanupStateComplete")

	// Final persisted state is Complete.
	got, err := inner.Get(context.Background(), runID)
	require.NoError(t, err)
	assert.Equal(t, CleanupStateComplete, got.MergeCleanupState)

	// The reposted article must carry the deterministic Message-ID.
	// This pins the contract: the ID is not a UUID, it's derivable
	// from (runID, origMsgID), which is why the retry's existence
	// probe works at all.
	fetcher.mu.Lock()
	repostMsgID := knowledgeRepostMessageID(runID, compoundMsgID)
	_, exists := fetcher.articles[repostMsgID]
	fetcher.mu.Unlock()
	assert.True(t, exists,
		"poster must have seeded the fetcher with the deterministic repost Message-ID %q", repostMsgID)

	cancel()
	<-done
}

// TestKnowledgeRepostMessageID covers the deterministic-Message-ID
// helper directly: identical inputs must produce identical output,
// different inputs must diverge, and an empty runID or origMsgID must
// return an empty string rather than a wildcard that could poison the
// knowledge newsgroup.
func TestKnowledgeRepostMessageID(t *testing.T) {
	cases := []struct {
		name       string
		runID      string
		origMsgID  string
		wantEmpty  bool
		wantPrefix string
	}{
		{
			name:       "stable for same inputs",
			runID:      "run-abc",
			origMsgID:  "<compound-abc@honeycomb.local>",
			wantPrefix: "<knowledge-repost-",
		},
		{
			name:       "different runID diverges",
			runID:      "run-xyz",
			origMsgID:  "<compound-abc@honeycomb.local>",
			wantPrefix: "<knowledge-repost-",
		},
		{
			name:       "different origMsgID diverges",
			runID:      "run-abc",
			origMsgID:  "<compound-other@honeycomb.local>",
			wantPrefix: "<knowledge-repost-",
		},
		{
			name:      "empty runID returns empty",
			runID:     "",
			origMsgID: "<compound-abc@honeycomb.local>",
			wantEmpty: true,
		},
		{
			name:      "empty origMsgID returns empty",
			runID:     "run-abc",
			origMsgID: "",
			wantEmpty: true,
		},
		{
			name:      "whitespace-only inputs return empty",
			runID:     "  ",
			origMsgID: "  ",
			wantEmpty: true,
		},
	}
	// Collect IDs from the non-empty cases to assert pairwise
	// divergence in a single pass.
	seen := map[string]string{}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := knowledgeRepostMessageID(tc.runID, tc.origMsgID)
			if tc.wantEmpty {
				assert.Empty(t, got)
				return
			}
			assert.True(t, strings.HasPrefix(got, tc.wantPrefix),
				"got %q should have prefix %q", got, tc.wantPrefix)
			// Stable: calling again yields the same output.
			got2 := knowledgeRepostMessageID(tc.runID, tc.origMsgID)
			assert.Equal(t, got, got2, "helper must be deterministic")
			// Diverges from every other non-empty case.
			key := tc.runID + "\x00" + tc.origMsgID
			for prevKey, prevGot := range seen {
				if prevKey != key {
					assert.NotEqual(t, prevGot, got,
						"different (runID, origMsgID) must not collide on Message-ID")
				}
			}
			seen[key] = got
		})
	}
}

// TestCleanupReportMessageID covers the deterministic Message-ID
// helper for the per-phase cleanup observability articles. Same shape
// as TestKnowledgeRepostMessageID: identical inputs must produce
// identical output, different inputs must diverge, and an empty runID
// or phase must return an empty string rather than a wildcard that
// could poison the cleanup newsgroup.
func TestCleanupReportMessageID(t *testing.T) {
	cases := []struct {
		name      string
		runID     string
		phase     string
		wantEmpty bool
	}{
		{name: "stable for same inputs", runID: "run-abc", phase: "ticket_closed"},
		{name: "different runID diverges", runID: "run-xyz", phase: "ticket_closed"},
		{name: "different phase diverges", runID: "run-abc", phase: "main_synced"},
		{name: "empty runID returns empty", runID: "", phase: "ticket_closed", wantEmpty: true},
		{name: "empty phase returns empty", runID: "run-abc", phase: "", wantEmpty: true},
		{name: "whitespace-only inputs return empty", runID: " ", phase: " ", wantEmpty: true},
	}
	seen := map[string]string{}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := cleanupReportMessageID(tc.runID, tc.phase)
			if tc.wantEmpty {
				assert.Empty(t, got)
				return
			}
			assert.True(t, strings.HasPrefix(got, "<cleanup-report-"),
				"got %q should start with <cleanup-report-", got)
			// Stable: calling again yields the same output.
			got2 := cleanupReportMessageID(tc.runID, tc.phase)
			assert.Equal(t, got, got2, "helper must be deterministic")
			key := tc.runID + "\x00" + tc.phase
			for prevKey, prevGot := range seen {
				if prevKey != key {
					assert.NotEqual(t, prevGot, got,
						"different (runID, phase) must not collide on Message-ID")
				}
			}
			seen[key] = got
		})
	}
}

// TestTreatAsRemoved pins the narrowed matcher introduced by the
// Copilot review: only the two specific stderr shapes `git worktree
// remove` and `git branch -D` emit for a missing target are accepted.
// Broad phrases like "no such file or directory", "not a git
// repository", or a bare "not found" can also surface for wiring
// bugs (misconfigured repo root, git invoked against the wrong cwd)
// where silently advancing cleanup to Complete would mask a real
// failure — those must now return false.
func TestTreatAsRemoved(t *testing.T) {
	cases := []struct {
		name    string
		err     error
		treated bool
	}{
		// Accepted: specific missing-target shapes.
		{"worktree remove target missing", errors.New("fatal: 'path' is not a working tree"), true},
		{"branch -D target missing", errors.New("error: branch 'foo' not found"), true},

		// Rejected by the narrowing: previously accepted as benign,
		// now surface as real failures so operators triage them.
		{"generic ENOENT no longer swallowed", errors.New("no such file or directory"), false},
		{"generic 'not a git repository' no longer swallowed", errors.New("fatal: not a git repository"), false},
		{"bare 'not found' no longer swallowed", errors.New("object not found"), false},

		// Negative cases kept from the original table.
		{"locked worktree", errors.New("fatal: worktree is locked"), false},
		{"permission denied", errors.New("permission denied"), false},
		{"nil", nil, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			assert.Equal(t, c.treated, treatAsRemoved(c.err))
		})
	}
}

// TestReportPhase_EmptyTicketIDUsesPlaceholderInBody pins the report-body
// regression where an operator-initiated run with no ticket id rendered
// a blank "TICKET:" line in the cleanup observability article. The body
// must mirror the X-Honeycomb-Ticket header by routing the value
// through ticketIDOrPlaceholder, so an empty TicketID surfaces as
// "TICKET: none" rather than "TICKET: ".
func TestReportPhase_EmptyTicketIDUsesPlaceholderInBody(t *testing.T) {
	f := newAgentFixture(t)
	record := RunRecord{
		RunID:    "run-no-ticket",
		TicketID: "",
		Stage:    protocol.StageCompound,
	}

	f.agent.reportPhase(context.Background(), record, "ticket_closed", EventTicketClosed, time.Millisecond)

	// Drain the in-process event emit so the buffered channel doesn't block
	// later tests sharing the fixture pattern.
	select {
	case <-f.events:
	case <-time.After(time.Second):
		t.Fatal("expected per-phase BrokerEvent to be emitted")
	}

	f.poster.mu.Lock()
	posts := append([]string(nil), f.poster.posts...)
	f.poster.mu.Unlock()

	require.Len(t, posts, 1, "reportPhase must post exactly one cleanup article")
	placeholder := ticketIDOrPlaceholder("")
	assert.Contains(t, posts[0], "TICKET: "+placeholder,
		"body must render placeholder for empty TicketID, not a blank value")
	assert.NotContains(t, posts[0], "TICKET: \n",
		"body must not contain a blank TICKET line")
}
