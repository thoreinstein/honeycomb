package broker

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/theappiary/honeycomb/internal/broker/task"
	"github.com/theappiary/honeycomb/internal/protocol"
	"github.com/theappiary/honeycomb/internal/ticket/github"
)

// memRunStore is a minimal in-memory RunStore used by the sink tests.
// Only the methods the sink exercises are implemented; the rest return
// nil/zero so the interface is satisfied without accidentally covering
// behaviour that isn't under test.
//
// mu guards every method that reads or writes records / gets / upserts
// so concurrency-sensitive tests (e.g. TestAdoptRunByID_Concurrency)
// can run under -race without spurious data-race reports on the test
// fixture itself. Single-threaded tests that read records / gets /
// upserts directly remain unaffected — they don't contend on mu.
//
// beforeGet is an optional hook invoked at the top of Get, BEFORE the
// store lookup runs. Concurrency tests use this to install a
// deterministic arrival barrier inside the Broker's adoption path:
// every worker parks here so the goroutines all contend on the
// authoritative b.mu.Lock() in AdoptRun simultaneously, instead of
// relying on a close(start) channel and Go's scheduler to release them
// in lockstep. The hook is read under m.mu but invoked OUTSIDE the
// lock so it is free to block on its own synchronization primitives
// (WaitGroup.Done, channel receives) without deadlocking other
// memRunStore callers.
type memRunStore struct {
	mu      sync.Mutex
	records map[string]RunRecord
	// verdicts is keyed by runID|stage|gateIndex. RecordVerdict
	// overwrites the entry on each call, so the stored value is the
	// LAST WRITTEN one regardless of Verdict.RecordedAt — tests that
	// care about chronological ordering must record verdicts in the
	// order they want to observe. Diverges from DoltStore, which
	// returns the row with the max recorded_at; the simplification is
	// intentional for the limited test surface here.
	verdicts  map[string]Verdict
	getErr    error
	upErr     error
	beforeGet func()
	// gets / upserts count invocations so tests can assert on the
	// single-Get-single-Upsert contract of Notify.
	gets    int
	upserts int
}

func newMemStore(records ...RunRecord) *memRunStore {
	m := &memRunStore{
		records:  make(map[string]RunRecord),
		verdicts: make(map[string]Verdict),
	}
	for _, r := range records {
		m.records[r.RunID] = r
	}
	return m
}

// verdictKey is the lookup tuple for memRunStore.verdicts. Mirrors the
// (RunID, Stage, GateIndex) primary key DoltStore uses so callers can
// seed a verdict and have GateVerdict find it under the same coordinates
// the broker queries with.
func verdictKey(runID string, stage protocol.Stage, gateIndex int) string {
	return fmt.Sprintf("%s|%s|%d", runID, stage, gateIndex)
}

func (m *memRunStore) Upsert(_ context.Context, r RunRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.upserts++
	if m.upErr != nil {
		return m.upErr
	}
	m.records[r.RunID] = r
	return nil
}

func (m *memRunStore) Active(_ context.Context) ([]RunRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]RunRecord, 0, len(m.records))
	for _, r := range m.records {
		if !isTerminalState(r.State) {
			out = append(out, r)
		}
	}
	return out, nil
}

func (m *memRunStore) Get(_ context.Context, id string) (RunRecord, error) {
	// Fast path: with no hook installed, take the lock once for the
	// lookup. This is the common case for every test that doesn't
	// exercise the concurrency barrier.
	m.mu.Lock()
	hook := m.beforeGet
	if hook == nil {
		defer m.mu.Unlock()
		m.gets++
		if m.getErr != nil {
			return RunRecord{}, m.getErr
		}
		r, ok := m.records[id]
		if !ok {
			return RunRecord{}, ErrRunNotFound
		}
		return r, nil
	}
	// Slow path: snapshot the hook, drop the lock, and invoke it
	// OUTSIDE m.mu. Holding the lock across a potentially blocking hook
	// (e.g. TestAdoptRunByID_Concurrency's arrival barrier) would
	// serialize every concurrent Get through this method, defeating the
	// race the test is trying to provoke.
	m.mu.Unlock()
	hook()

	m.mu.Lock()
	defer m.mu.Unlock()
	m.gets++
	if m.getErr != nil {
		return RunRecord{}, m.getErr
	}
	r, ok := m.records[id]
	if !ok {
		return RunRecord{}, ErrRunNotFound
	}
	return r, nil
}

func (m *memRunStore) List(context.Context, RunFilter) ([]RunRecord, error) {
	return nil, nil
}

func (m *memRunStore) RecordStage(context.Context, StageRecord) error { return nil }
func (m *memRunStore) StageHistory(context.Context, string) ([]StageRecord, error) {
	return nil, nil
}
func (m *memRunStore) RecordVerdict(_ context.Context, v Verdict) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.verdicts == nil {
		m.verdicts = make(map[string]Verdict)
	}
	m.verdicts[verdictKey(v.RunID, v.Stage, v.GateIndex)] = v
	return nil
}
func (m *memRunStore) GateVerdict(_ context.Context, runID string, stage protocol.Stage, gateIndex int) (Verdict, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	v, ok := m.verdicts[verdictKey(runID, stage, gateIndex)]
	if !ok {
		return Verdict{}, ErrVerdictNotFound
	}
	return v, nil
}
func (m *memRunStore) RunVerdicts(context.Context, string) ([]Verdict, error) {
	return nil, nil
}
func (m *memRunStore) SetMergeCleanupState(context.Context, string, CleanupState) error {
	return nil
}

func (m *memRunStore) SetPRState(_ context.Context, id string, number int, state string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	r, ok := m.records[id]
	if !ok {
		return ErrRunNotFound
	}
	r.PRState.PRNumber = number
	if state != "" {
		r.PRState.LastState = state
	}
	r.UpdatedAt = time.Now()
	m.records[id] = r
	return nil
}

func (m *memRunStore) AppendSeenCommentIDs(_ context.Context, id string, ids []string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	r, ok := m.records[id]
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
	// Tests rely on a deterministic order; the production DoltStore
	// sorts identically.
	for i := 1; i < len(merged); i++ {
		for j := i; j > 0 && merged[j-1] > merged[j]; j-- {
			merged[j-1], merged[j] = merged[j], merged[j-1]
		}
	}
	r.PRState.SeenCommentIDs = merged
	r.UpdatedAt = time.Now()
	m.records[id] = r
	return nil
}

// AppendSeenReviewIDs mirrors AppendSeenCommentIDs against the
// PRState.SeenReviewIDs slice so review-namespace dedup is testable
// against the same in-memory store.
func (m *memRunStore) AppendSeenReviewIDs(_ context.Context, id string, ids []string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	r, ok := m.records[id]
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
	for i := 1; i < len(merged); i++ {
		for j := i; j > 0 && merged[j-1] > merged[j]; j-- {
			merged[j-1], merged[j] = merged[j], merged[j-1]
		}
	}
	r.PRState.SeenReviewIDs = merged
	r.UpdatedAt = time.Now()
	m.records[id] = r
	return nil
}

// BumpCommentIteration mirrors the DoltStore narrow-setter contract:
// atomically increment PRState.CommentIterations[threadRoot] for the
// given run while leaving every other RunRecord field untouched.
// Missing runs surface ErrRunNotFound so the agent's loop-guard path
// stays exercisable under test.
func (m *memRunStore) BumpCommentIteration(_ context.Context, id, threadRoot string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	r, ok := m.records[id]
	if !ok {
		return ErrRunNotFound
	}
	if r.PRState.CommentIterations == nil {
		r.PRState.CommentIterations = make(map[string]int)
	}
	r.PRState.CommentIterations[threadRoot]++
	r.UpdatedAt = time.Now()
	m.records[id] = r
	return nil
}

// BumpCheckIteration mirrors BumpCommentIteration against the
// CheckFixIterations namespace.
func (m *memRunStore) BumpCheckIteration(_ context.Context, id, checkName string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	r, ok := m.records[id]
	if !ok {
		return ErrRunNotFound
	}
	if r.PRState.CheckFixIterations == nil {
		r.PRState.CheckFixIterations = make(map[string]int)
	}
	r.PRState.CheckFixIterations[checkName]++
	r.UpdatedAt = time.Now()
	m.records[id] = r
	return nil
}

func (m *memRunStore) RunsNeedingCleanup(context.Context) ([]RunRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]RunRecord, 0, len(m.records))
	for _, r := range m.records {
		if r.MergeCleanupState == CleanupStateComplete {
			continue
		}
		out = append(out, r)
	}
	return out, nil
}

func (m *memRunStore) RunsWithOpenPR(context.Context) ([]RunRecord, error) {
	return nil, nil
}

// fixedTranslator returns a Translator with a deterministic clock so
// event timestamps are comparable across test runs.
func fixedTranslator(at time.Time) *Translator {
	return NewTranslator().WithClock(func() time.Time { return at })
}

func TestPRPollerSink_ActiveRuns_IncludesTerminalWithPendingCleanup(t *testing.T) {
	// Two cohorts must feed ActiveRuns:
	//   1. Non-terminal runs — their pipeline is still in flight.
	//   2. Terminal runs whose MergeCleanupState is not Complete —
	//      the pipeline shipped but the PR may only merge later, so
	//      the poller must keep observing until cleanup finishes.
	// Runs with MergeCleanupState=Complete stay excluded: there is
	// nothing left for the MergeCleanupAgent to do, so re-polling
	// them only burns API budget. This is the fix for the review's
	// "merged PR for a completed run is never observed" finding.
	// Every record carries a non-zero PRState.PRNumber so the new
	// "no PR discovered yet" gate in ActiveRuns doesn't filter these
	// out before the cohort logic runs. The gate is proven separately
	// by TestPRPollerSink_ActiveRuns_GatesOnPRNumber.
	store := newMemStore(
		RunRecord{
			RunID: "run-active", TicketID: "t1",
			State:   task.StateRunning,
			PRState: PRState{PRNumber: 10, LastState: "open"},
		},
		RunRecord{
			RunID: "run-done-pending", TicketID: "t2",
			State:   task.StateCompleted,
			PRState: PRState{PRNumber: 20, LastState: "open"},
		},
		RunRecord{
			RunID: "run-fail-pending", TicketID: "t3",
			State:   task.StateFailed,
			PRState: PRState{PRNumber: 30, LastState: "open"},
		},
		RunRecord{
			RunID: "run-done-cleaned", TicketID: "t4",
			State:             task.StateCompleted,
			MergeCleanupState: CleanupStateComplete,
			PRState:           PRState{PRNumber: 40, LastState: "merged"},
		},
		RunRecord{
			RunID: "run-done-midcleanup", TicketID: "t5",
			State:             task.StateCompleted,
			MergeCleanupState: CleanupStateTicketClosed,
			PRState:           PRState{PRNumber: 50, LastState: "open"},
		},
	)

	sink := NewPRPollerSink(store, func(BrokerEvent) {})
	snaps, err := sink.ActiveRuns(t.Context())
	require.NoError(t, err)

	ids := make(map[string]bool, len(snaps))
	for _, s := range snaps {
		ids[s.RunID] = true
	}
	assert.True(t, ids["run-active"], "non-terminal runs always included")
	assert.True(t, ids["run-done-pending"],
		"terminal run with pending cleanup must be polled so a future merge is observed")
	assert.True(t, ids["run-fail-pending"],
		"terminal-failed run with pending cleanup must be polled too")
	assert.True(t, ids["run-done-midcleanup"],
		"terminal run mid-cleanup must be polled until cleanup completes")
	assert.False(t, ids["run-done-cleaned"],
		"terminal run with MergeCleanupState=Complete must NOT be polled")
}

// TestPRPollerSink_ActiveRuns_DedupsAcrossCohorts guards against a
// RunStore whose Active() and RunsNeedingCleanup() overlap. The two
// queries are disjoint by intent (non-terminal vs terminal-incomplete),
// but the poller must dedup defensively — any duplicate snapshot would
// trigger two ViewPR calls per tick.
func TestPRPollerSink_ActiveRuns_DedupsAcrossCohorts(t *testing.T) {
	store := &duplicatingStore{memRunStore: newMemStore(RunRecord{
		RunID: "run-1", TicketID: "t1", State: task.StateRunning,
		// PRNumber non-zero so the new gate does not filter this row
		// out before the dedup path runs — we're testing dedup here,
		// not the gate.
		PRState: PRState{PRNumber: 11, LastState: "open"},
	})}
	sink := NewPRPollerSink(store, func(BrokerEvent) {})
	snaps, err := sink.ActiveRuns(t.Context())
	require.NoError(t, err)
	require.Len(t, snaps, 1, "duplicate RunID across cohorts must collapse to a single poll snapshot")
}

// duplicatingStore intentionally returns the same record from both
// Active() and RunsNeedingCleanup() to exercise the sink's dedup path.
type duplicatingStore struct {
	*memRunStore
}

func (d *duplicatingStore) RunsNeedingCleanup(ctx context.Context) ([]RunRecord, error) {
	// Mirror every record Active() would have returned so the sink
	// sees overlap between the two cohorts.
	return d.Active(ctx)
}

// TestPRPollerSink_ActiveRuns_SkipsNonTerminalCleanupCohort pins the
// Copilot nit on the cleanup-cohort filter: RunsNeedingCleanup's
// contract allows non-terminal rows to surface if cleanup state was
// written before the task state settled. In-flight runs are already
// covered by cohort 1, so adding them again here would double-poll
// every tick and burn GitHub API budget. The sink must drop such
// rows from cohort 2.
func TestPRPollerSink_ActiveRuns_SkipsNonTerminalCleanupCohort(t *testing.T) {
	store := &overlappingCohortStore{
		memRunStore: newMemStore(
			RunRecord{
				RunID: "run-active", TicketID: "t1",
				State: task.StateRunning,
				// PRNumber non-zero so the new gate is not what drops
				// the duplicate — the cohort filter is what this test
				// exercises.
				PRState: PRState{PRNumber: 11, LastState: "open"},
			},
		),
		needsCleanup: []RunRecord{
			// Non-terminal row in the cleanup cohort — a wiring or
			// ordering bug upstream could produce this. The sink
			// must skip it so we don't ViewPR the same run twice.
			{
				RunID: "run-active", TicketID: "t1",
				State:   task.StateRunning,
				PRState: PRState{PRNumber: 11, LastState: "open"},
			},
		},
	}
	sink := NewPRPollerSink(store, func(BrokerEvent) {})
	snaps, err := sink.ActiveRuns(t.Context())
	require.NoError(t, err)
	require.Len(t, snaps, 1,
		"non-terminal row in the cleanup cohort must not duplicate the active-cohort entry")
	assert.Equal(t, "run-active", snaps[0].RunID)
}

// TestPRPollerSink_ActiveRuns_SkipsAlreadyMergedFromCleanupCohort pins
// the Copilot nit on the merged-already filter: once a run's PR is
// persisted as MERGED, no further PR-state transitions are possible
// and the cleanup agent's retry ticker drives the remaining phases
// from its own clock. Polling adds no signal, only API load.
func TestPRPollerSink_ActiveRuns_SkipsAlreadyMergedFromCleanupCohort(t *testing.T) {
	store := &overlappingCohortStore{
		memRunStore: newMemStore(),
		needsCleanup: []RunRecord{
			{
				RunID: "run-merged", TicketID: "t1",
				State:             task.StateCompleted,
				MergeCleanupState: CleanupStateKnowledgePersisted,
				PRState:           PRState{PRNumber: 99, LastState: string(github.PRStateMerged)},
			},
			{
				RunID: "run-open", TicketID: "t2",
				State:             task.StateCompleted,
				MergeCleanupState: CleanupStatePending,
				PRState:           PRState{PRNumber: 100, LastState: "open"},
			},
		},
	}
	sink := NewPRPollerSink(store, func(BrokerEvent) {})
	snaps, err := sink.ActiveRuns(t.Context())
	require.NoError(t, err)
	require.Len(t, snaps, 1,
		"already-merged runs must be dropped from the poll set; the cleanup retry ticker owns them now")
	assert.Equal(t, "run-open", snaps[0].RunID,
		"open / non-merged cleanup cohort entries must still be polled")
}

// TestPRPollerSink_ActiveRuns_GatesOnPRNumber pins the GitHub
// rate-limit remediation: a run whose PRState.PRNumber is still zero
// has no PR for the poller to GraphQL against. Before this gate, each
// tick would spend a `gh pr list --head <branch>` round-trip per such
// run trying to discover one — at 10s tick × ~20 in-flight runs that
// alone would torch the 5000 req/hr budget within a few hours. The
// gate drops these runs from the poll set entirely; PRAutoOpener is
// now the authoritative writer of PRNumber (see phase 1), so by the
// time a run actually has a PR the number is populated here.
//
// The test seeds both cohorts with rows that have PRNumber==0 and
// confirms ActiveRuns returns an empty poll set — the "zero-call
// proof" the plan's testing strategy calls for.
func TestPRPollerSink_ActiveRuns_GatesOnPRNumber(t *testing.T) {
	store := &overlappingCohortStore{
		memRunStore: newMemStore(
			// Cohort 1: non-terminal, no PR discovered yet.
			RunRecord{
				RunID: "run-no-pr-active", TicketID: "t1",
				State:   task.StateRunning,
				PRState: PRState{PRNumber: 0},
			},
			// Cohort 1 sanity: a run WITH a PR must still make it
			// through so this test doesn't accidentally pass by
			// dropping everything.
			RunRecord{
				RunID: "run-has-pr-active", TicketID: "t2",
				State:   task.StateRunning,
				PRState: PRState{PRNumber: 99, LastState: "open"},
			},
		),
		// Cohort 2: terminal, cleanup pending, no PR discovered yet.
		// Exercising the cleanup branch proves the gate fires in both
		// cohorts rather than only the active loop.
		needsCleanup: []RunRecord{
			{
				RunID: "run-no-pr-cleanup", TicketID: "t3",
				State:             task.StateCompleted,
				MergeCleanupState: CleanupStateTicketClosed,
				PRState:           PRState{PRNumber: 0},
			},
		},
	}

	sink := NewPRPollerSink(store, func(BrokerEvent) {})
	snaps, err := sink.ActiveRuns(t.Context())
	require.NoError(t, err)

	ids := make(map[string]bool, len(snaps))
	for _, s := range snaps {
		ids[s.RunID] = true
	}
	assert.False(t, ids["run-no-pr-active"],
		"active run with PRNumber==0 must be dropped so the poller does not burn a GraphQL call discovering a PR that PRAutoOpener has not yet opened")
	assert.False(t, ids["run-no-pr-cleanup"],
		"cleanup-cohort run with PRNumber==0 must also be dropped — same rate-limit rationale")
	assert.True(t, ids["run-has-pr-active"],
		"runs with a known PRNumber must still be polled; the gate targets PRNumber==0 only")
	assert.Len(t, snaps, 1, "exactly the one run with PRNumber>0 should remain")
}

// overlappingCohortStore lets each test decide what ActiveRuns and
// RunsNeedingCleanup return independently so the filter paths can
// exercise overlaps the memRunStore's default dedup logic hides.
type overlappingCohortStore struct {
	*memRunStore
	needsCleanup []RunRecord
}

func (o *overlappingCohortStore) RunsNeedingCleanup(context.Context) ([]RunRecord, error) {
	return o.needsCleanup, nil
}

// TestPRPollerSink_ActiveRuns_CleanupLookupErrorDegradesGracefully
// ensures a transient RunsNeedingCleanup failure does not take down
// polling for the in-flight cohort. The sink logs and returns the
// partial result rather than erroring.
func TestPRPollerSink_ActiveRuns_CleanupLookupErrorDegradesGracefully(t *testing.T) {
	store := &cleanupErrStore{
		memRunStore: newMemStore(RunRecord{
			RunID: "run-1", TicketID: "t1", State: task.StateRunning,
			// PRNumber non-zero so the new gate lets the row through;
			// this test is about cleanup-query error handling, not the
			// gate.
			PRState: PRState{PRNumber: 11, LastState: "open"},
		}),
		err: errors.New("dolt offline"),
	}
	sink := NewPRPollerSink(store, func(BrokerEvent) {})
	snaps, err := sink.ActiveRuns(t.Context())
	require.NoError(t, err, "cleanup-query failure must not abort active polling")
	require.Len(t, snaps, 1)
	assert.Equal(t, "run-1", snaps[0].RunID)
}

type cleanupErrStore struct {
	*memRunStore
	err error
}

func (c *cleanupErrStore) RunsNeedingCleanup(_ context.Context) ([]RunRecord, error) {
	return nil, c.err
}

func TestPRPollerSink_ActiveRuns_ProjectsPRState(t *testing.T) {
	observed := time.Date(2026, 4, 22, 10, 0, 0, 0, time.UTC)
	store := newMemStore(RunRecord{
		RunID: "run-1", TicketID: "t1",
		State: task.StateRunning,
		PRState: PRState{
			PRNumber:          42,
			LastState:         "open",
			LastObservedUpdAt: observed,
			SeenCommentIDs:    []string{"IC_1", "IC_2"},
			SeenReviewIDs:     []string{"PRR_100"},
		},
	})

	sink := NewPRPollerSink(store, func(BrokerEvent) {})
	snaps, err := sink.ActiveRuns(t.Context())
	require.NoError(t, err)
	require.Len(t, snaps, 1)
	got := snaps[0].LastObservedPR
	assert.Equal(t, 42, got.PRNumber)
	assert.Equal(t, github.PRStateOpen, got.LastState)
	assert.True(t, got.LastObservedUpdAt.Equal(observed))
	assert.Equal(t, []string{"IC_1", "IC_2"}, got.SeenCommentIDs)
	assert.Equal(t, []string{"PRR_100"}, got.SeenReviewIDs)
}

func TestPRPollerSink_Notify_EmitsEventsAndPersistsState(t *testing.T) {
	// The happy path: Notify translates (prior, snapshot) via the
	// translator, emits events with run-enriched metadata, then
	// upserts the new PRPersistedState onto the RunRecord.
	store := newMemStore(RunRecord{
		RunID: "run-1", TicketID: "ticket-42",
		State: task.StateRunning, Stage: protocol.StageImplement,
	})

	var emitted []BrokerEvent
	sink := NewPRPollerSink(store, func(e BrokerEvent) { emitted = append(emitted, e) }).
		WithTranslator(fixedTranslator(time.Date(2026, 4, 22, 11, 0, 0, 0, time.UTC)))

	snap := github.PRSnapshot{
		Number:    42,
		State:     github.PRStateOpen,
		URL:       "https://example/pull/42",
		UpdatedAt: time.Date(2026, 4, 22, 10, 0, 0, 0, time.UTC),
	}

	run := github.RunSnapshot{
		RunID:          "run-1",
		Branch:         "honeycomb/run-1",
		LastObservedPR: github.PRPersistedState{}, // cold-start
	}

	require.NoError(t, sink.Notify(t.Context(), run, snap))

	// Cold-start emits exactly one EventPROpened.
	require.Len(t, emitted, 1)
	assert.Equal(t, EventPROpened, emitted[0].Type)
	assert.Equal(t, "run-1", emitted[0].TaskID)
	assert.Equal(t, "ticket-42", emitted[0].TicketID,
		"TicketID should be enriched from the RunRecord")
	assert.Equal(t, protocol.StageImplement, emitted[0].Stage)
	assert.Equal(t, 42, emitted[0].PRNumber)
	assert.Equal(t, "https://example/pull/42", emitted[0].PRURL)

	// State was persisted: PRNumber/LastState propagated onto the record.
	got := store.records["run-1"]
	assert.Equal(t, 42, got.PRState.PRNumber)
	assert.Equal(t, "open", got.PRState.LastState)
}

func TestPRPollerSink_Notify_PreservesOtherFields(t *testing.T) {
	// Setting PRState on an existing record must NOT wipe stage,
	// ticket, or the current-slot message IDs. The sink's Get-then-
	// Upsert dance prevents this regression.
	store := newMemStore(RunRecord{
		RunID:                "run-1",
		TicketID:             "ticket-42",
		State:                task.StateRunning,
		Stage:                protocol.StageImplement,
		GateIndex:            2,
		RetryCount:           1,
		CurrentStageResultID: "<stage-1@local>",
		CurrentGateResultID:  "<gate-1@local>",
	})

	sink := NewPRPollerSink(store, func(BrokerEvent) {})
	snap := github.PRSnapshot{
		Number:    99,
		State:     github.PRStateMerged,
		URL:       "u",
		UpdatedAt: time.Now(),
	}
	prior := github.PRPersistedState{
		PRNumber:  99,
		LastState: github.PRStateOpen,
	}
	require.NoError(t, sink.Notify(t.Context(),
		github.RunSnapshot{RunID: "run-1", Branch: "honeycomb/run-1", LastObservedPR: prior},
		snap,
	))

	got := store.records["run-1"]
	// PRState updated
	assert.Equal(t, 99, got.PRState.PRNumber)
	assert.Equal(t, "merged", got.PRState.LastState)
	// Other fields preserved
	assert.Equal(t, "ticket-42", got.TicketID)
	assert.Equal(t, protocol.StageImplement, got.Stage)
	assert.Equal(t, 2, got.GateIndex)
	assert.Equal(t, 1, got.RetryCount)
	assert.Equal(t, "<stage-1@local>", got.CurrentStageResultID)
	assert.Equal(t, "<gate-1@local>", got.CurrentGateResultID)
}

func TestPRPollerSink_Notify_SwallowsRunNotFound(t *testing.T) {
	// A run pruned between ActiveRuns and Notify should not fail the
	// tick — the poller's joined error would surface it at WARN for a
	// perfectly expected race.
	store := newMemStore()
	var emitted []BrokerEvent
	sink := NewPRPollerSink(store, func(e BrokerEvent) { emitted = append(emitted, e) })
	err := sink.Notify(t.Context(),
		github.RunSnapshot{RunID: "run-missing", Branch: "honeycomb/run-missing"},
		github.PRSnapshot{Number: 1},
	)
	assert.NoError(t, err)
	assert.Empty(t, emitted, "pruned run must not emit events")
}

func TestPRPollerSink_Notify_PropagatesOtherGetErrors(t *testing.T) {
	store := newMemStore()
	store.getErr = errors.New("dolt down")
	sink := NewPRPollerSink(store, func(BrokerEvent) {})
	err := sink.Notify(t.Context(),
		github.RunSnapshot{RunID: "run-1", Branch: "honeycomb/run-1"},
		github.PRSnapshot{Number: 1},
	)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "dolt down")
}

func TestPRPollerSink_Notify_PropagatesUpsertErrors(t *testing.T) {
	// A persistence failure after events were emitted must surface
	// as an error so the caller can log WARN. The emit happened
	// already, so the next tick will re-emit on the prior state —
	// the caller's responsibility is to be idempotent downstream.
	store := newMemStore(RunRecord{RunID: "run-1", State: task.StateRunning})
	store.upErr = errors.New("write conflict")
	sink := NewPRPollerSink(store, func(BrokerEvent) {})

	err := sink.Notify(t.Context(),
		github.RunSnapshot{RunID: "run-1", Branch: "honeycomb/run-1"},
		github.PRSnapshot{Number: 1, State: github.PRStateOpen, UpdatedAt: time.Now()},
	)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "write conflict")
}

func TestPRPollerSink_Notify_EmitBeforeSave(t *testing.T) {
	// Regression guard: events MUST be emitted before the new
	// snapshot is persisted so a crash between the two re-emits
	// rather than silently drops. We sequence by tracking upsert
	// count — emit reads zero upserts (not yet saved) while upsert
	// sees >= 1 emit.
	store := newMemStore(RunRecord{RunID: "run-1", TicketID: "t1", State: task.StateRunning})

	var emitUpsertsAtEmit int
	sink := NewPRPollerSink(store, func(BrokerEvent) {
		emitUpsertsAtEmit = store.upserts
	})

	// A non-baseline-reset snapshot produces a real lifecycle event.
	snap := github.PRSnapshot{
		Number:    42,
		State:     github.PRStateMerged,
		URL:       "u",
		UpdatedAt: time.Now(),
	}
	prior := github.PRPersistedState{
		PRNumber:  snap.Number,
		LastState: github.PRStateOpen,
	}
	require.NoError(t, sink.Notify(t.Context(),
		github.RunSnapshot{RunID: "run-1", Branch: "honeycomb/run-1", LastObservedPR: prior},
		snap,
	))

	assert.Equal(t, 0, emitUpsertsAtEmit,
		"emit must run BEFORE the state-persistence upsert")
	assert.Equal(t, 1, store.upserts, "state must still be upserted exactly once")
}

func TestPRPollerSink_Notify_MergeCommitOIDPropagated(t *testing.T) {
	// pr_merged events must carry the merge commit OID through to
	// the broker observer so downstream consumers (worktree reaper,
	// compound stage) can pin to the exact landed commit.
	store := newMemStore(RunRecord{RunID: "run-1", TicketID: "t1", State: task.StateRunning})
	var captured BrokerEvent
	sink := NewPRPollerSink(store, func(e BrokerEvent) {
		if e.Type == EventPRMerged {
			captured = e
		}
	})

	snap := github.PRSnapshot{
		Number:         42,
		State:          github.PRStateMerged,
		URL:            "u",
		UpdatedAt:      time.Now(),
		MergeCommitOID: "abcdef0123456789",
	}
	prior := github.PRPersistedState{
		PRNumber:  snap.Number,
		LastState: github.PRStateOpen,
	}
	require.NoError(t, sink.Notify(t.Context(),
		github.RunSnapshot{RunID: "run-1", Branch: "honeycomb/run-1", LastObservedPR: prior},
		snap,
	))

	assert.Equal(t, EventPRMerged, captured.Type)
	assert.Equal(t, "abcdef0123456789", captured.PRMergeCommitOID)
}

func TestPRPollerSink_Notify_StatusCheckFieldsPropagated(t *testing.T) {
	store := newMemStore(RunRecord{RunID: "run-1", TicketID: "t1", State: task.StateRunning})
	var captured BrokerEvent
	sink := NewPRPollerSink(store, func(e BrokerEvent) {
		if e.Type == EventPRStatusCheck {
			captured = e
		}
	})

	snap := github.PRSnapshot{
		Number:    42,
		State:     github.PRStateOpen,
		URL:       "u",
		UpdatedAt: time.Now(),
		StatusChecks: []github.PRStatusCheck{
			{Name: "build", Conclusion: github.PRCheckSuccess, DetailsURL: "https://ci/build/1"},
		},
	}
	// Non-empty prior with NO completed checks yet → "build" is new
	// → EventPRStatusCheck must fire.
	prior := github.PRPersistedState{
		PRNumber:  snap.Number,
		LastState: snap.State,
	}

	require.NoError(t, sink.Notify(t.Context(),
		github.RunSnapshot{RunID: "run-1", Branch: "honeycomb/run-1", LastObservedPR: prior},
		snap,
	))

	assert.Equal(t, EventPRStatusCheck, captured.Type)
	assert.Equal(t, "build", captured.PRCheckName)
	assert.Equal(t, "SUCCESS", captured.PRCheckConclusion)
	assert.Equal(t, "https://ci/build/1", captured.PRCheckDetailsURL)
}

func TestPRPollerSink_Notify_InlineCommentMetadataPropagated(t *testing.T) {
	// Inline review comments have Path/Line/InReplyTo; the event
	// must round-trip them so observers can route file-anchored
	// comments differently from issue-style ones.
	store := newMemStore(RunRecord{RunID: "run-1", TicketID: "t1", State: task.StateRunning})
	var captured BrokerEvent
	sink := NewPRPollerSink(store, func(e BrokerEvent) {
		if e.Type == EventPRCommented && e.PRCommentID == "PRRC_kwDO_500" {
			captured = e
		}
	})

	snap := github.PRSnapshot{
		Number:    42,
		State:     github.PRStateOpen,
		URL:       "u",
		UpdatedAt: time.Now(),
		Comments: []github.PRComment{
			{ID: "PRRC_kwDO_500", Path: "internal/foo.go", Line: 42, InReplyTo: "PRRC_kwDO_100"},
		},
	}
	// Prior seen-set is empty — comment ID PRRC_kwDO_500 is new.
	prior := github.PRPersistedState{
		PRNumber:  snap.Number,
		LastState: snap.State,
	}

	require.NoError(t, sink.Notify(t.Context(),
		github.RunSnapshot{RunID: "run-1", Branch: "honeycomb/run-1", LastObservedPR: prior},
		snap,
	))

	assert.Equal(t, "PRRC_kwDO_500", captured.PRCommentID)
	assert.Equal(t, "internal/foo.go", captured.PRCommentPath)
	assert.Equal(t, 42, captured.PRCommentLine)
	assert.Equal(t, "PRRC_kwDO_100", captured.PRCommentInReplyTo)
}

func TestPRPollerSink_Notify_ReviewStatePropagated(t *testing.T) {
	// pr_reviewed events must carry the gh review state so observers
	// can gate on APPROVED / CHANGES_REQUESTED without another lookup.
	store := newMemStore(RunRecord{RunID: "run-1", TicketID: "t1", State: task.StateRunning})
	var captured BrokerEvent
	sink := NewPRPollerSink(store, func(e BrokerEvent) {
		if e.Type == EventPRReviewed {
			captured = e
		}
	})

	snap := github.PRSnapshot{
		Number:    42,
		State:     github.PRStateOpen,
		URL:       "u",
		UpdatedAt: time.Now(),
		Reviews: []github.PRReview{
			{ID: "PRR_kwDO_200", State: github.PRReviewChangesRequested, Author: "alice"},
		},
	}
	prior := github.PRPersistedState{
		PRNumber:  snap.Number,
		LastState: snap.State,
	}

	require.NoError(t, sink.Notify(t.Context(),
		github.RunSnapshot{RunID: "run-1", Branch: "honeycomb/run-1", LastObservedPR: prior},
		snap,
	))

	assert.Equal(t, EventPRReviewed, captured.Type)
	assert.Equal(t, "PRR_kwDO_200", captured.PRReviewID)
	assert.Equal(t, "CHANGES_REQUESTED", captured.PRReviewState)
}

func TestBranchForRun(t *testing.T) {
	assert.Equal(t, "", branchForRun(""))
	assert.Equal(t, "honeycomb/run-abc", branchForRun("run-abc"))
}

func TestIsTerminalState(t *testing.T) {
	assert.True(t, isTerminalState(task.StateCompleted))
	assert.True(t, isTerminalState(task.StateFailed))
	assert.True(t, isTerminalState(task.StateCancelled))
	// StatePendingMerge is terminal for pipeline execution — the
	// event loop won't route another stage — but the poller DOES
	// keep observing these runs via the RunsNeedingCleanup cohort so
	// the OPEN→MERGED transition fires and drives MergeCleanupAgent.
	// Worktrees for PendingMerge runs are typically still present;
	// reaping happens in the cleanup agent's phase 3, after merge.
	assert.True(t, isTerminalState(task.StatePendingMerge))
	assert.False(t, isTerminalState(task.StateRunning))
	assert.False(t, isTerminalState(task.StateGated))
	assert.False(t, isTerminalState(task.StateQueued))
}

type fakeGithubRateLimit struct {
	rl  github.RateLimit
	err error
}

func (f *fakeGithubRateLimit) RateLimit(_ context.Context) (github.RateLimit, error) {
	return f.rl, f.err
}

func TestPRRateLimitProbeAdapter_ProjectsFields(t *testing.T) {
	resetAt := time.Date(2026, 4, 22, 12, 0, 0, 0, time.UTC)
	a := NewPRRateLimitProbeAdapter(&fakeGithubRateLimit{
		rl: github.RateLimit{
			Resource:  "core",
			Limit:     5000,
			Remaining: 4321,
			ResetAt:   resetAt,
		},
	})
	got, err := a.RateLimit(t.Context())
	require.NoError(t, err)
	assert.Equal(t, "core", got.Resource)
	assert.Equal(t, 5000, got.Limit)
	assert.Equal(t, 4321, got.Remaining)
	assert.True(t, resetAt.Equal(got.ResetAt))
}

func TestPRRateLimitProbeAdapter_PropagatesError(t *testing.T) {
	a := NewPRRateLimitProbeAdapter(&fakeGithubRateLimit{err: errors.New("forbidden")})
	_, err := a.RateLimit(t.Context())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "forbidden")
}
