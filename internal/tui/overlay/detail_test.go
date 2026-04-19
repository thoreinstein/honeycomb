package overlay

import (
	"context"
	"errors"
	"testing"
	"time"

	tea "charm.land/bubbletea/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/theappiary/honeycomb/internal/broker"
	"github.com/theappiary/honeycomb/internal/broker/task"
	"github.com/theappiary/honeycomb/internal/protocol"
)

// stubRunStore implements broker.RunStore for detail tests. Each field
// backs a single method; absent fields return the zero value or an
// error the test wants to exercise. The stub is deliberately minimal —
// tests that need richer behaviour can embed or extend it, but most
// diagnostic scenarios only exercise Get / StageHistory / GateVerdict.
type stubRunStore struct {
	run          broker.RunRecord
	getErr       error
	stages       []broker.StageRecord
	stagesErr    error
	verdicts     map[verdictKey]broker.Verdict
	verdictErrs  map[verdictKey]error
	activeResult []broker.RunRecord
	listResult   []broker.RunRecord
}

type verdictKey struct {
	stage protocol.Stage
	gate  int
}

func (s *stubRunStore) Upsert(context.Context, broker.RunRecord) error { return nil }
func (s *stubRunStore) Active(context.Context) ([]broker.RunRecord, error) {
	return s.activeResult, nil
}
func (s *stubRunStore) Get(_ context.Context, runID string) (broker.RunRecord, error) {
	if s.getErr != nil {
		return broker.RunRecord{}, s.getErr
	}
	if s.run.RunID == "" {
		return broker.RunRecord{}, broker.ErrRunNotFound
	}
	if s.run.RunID != runID {
		return broker.RunRecord{}, broker.ErrRunNotFound
	}
	return s.run, nil
}
func (s *stubRunStore) List(context.Context, broker.RunFilter) ([]broker.RunRecord, error) {
	return s.listResult, nil
}
func (s *stubRunStore) RecordStage(context.Context, broker.StageRecord) error { return nil }
func (s *stubRunStore) StageHistory(context.Context, string) ([]broker.StageRecord, error) {
	return s.stages, s.stagesErr
}
func (s *stubRunStore) RecordVerdict(context.Context, broker.Verdict) error { return nil }
func (s *stubRunStore) GateVerdict(_ context.Context, _ string, stage protocol.Stage, gate int) (broker.Verdict, error) {
	key := verdictKey{stage: stage, gate: gate}
	if err, ok := s.verdictErrs[key]; ok {
		return broker.Verdict{}, err
	}
	if v, ok := s.verdicts[key]; ok {
		return v, nil
	}
	return broker.Verdict{}, broker.ErrVerdictNotFound
}

// fakeStage builds a StageRecord for detail-view tests. StartedAt uses
// a deterministic offset so sort-order assertions don't depend on the
// wall clock.
func fakeStage(runID string, stage protocol.Stage, gate int, exit int, startedAgo time.Duration) broker.StageRecord {
	return broker.StageRecord{
		RunID:           runID,
		Stage:           stage,
		GateIndex:       gate,
		ResultMessageID: "<" + string(stage) + "-" + time.Now().Format("150405") + "@honeycomb.local>",
		ExitCode:        exit,
		StartedAt:       time.Now().Add(-startedAgo),
		EndedAt:         time.Now().Add(-startedAgo + time.Second),
	}
}

func TestDiagnosticModel_LoadingState(t *testing.T) {
	m := NewDiagnostic("run-abc", 100, 30)
	view := m.View()
	assert.Contains(t, view, "Run run-abc", "title should show the requested run id before data loads")
	assert.Contains(t, view, "Loading diagnostic view", "initial view should render the loading placeholder")
	assert.Contains(t, view, "Esc=close", "hint footer should be visible so operators know how to dismiss")
}

func TestDiagnosticModel_RunNotFound(t *testing.T) {
	m := NewDiagnostic("run-missing", 100, 30)
	m, _ = m.Update(DiagnosticFetchedMsg{Err: broker.ErrRunNotFound})

	view := m.View()
	assert.Contains(t, view, "no longer tracked", "missing runs should get a dedicated message, not a generic error")
}

func TestDiagnosticModel_GenericFetchError(t *testing.T) {
	m := NewDiagnostic("run-abc", 100, 30)
	m, _ = m.Update(DiagnosticFetchedMsg{Err: errors.New("dolt down")})

	view := m.View()
	assert.Contains(t, view, "Error:", "generic errors should render the Error body, not the not-found body")
	assert.Contains(t, view, "dolt down", "error detail should be visible")
}

func TestDiagnosticModel_EmptyChain(t *testing.T) {
	m := NewDiagnostic("run-abc", 100, 30)
	run := broker.RunRecord{
		RunID:    "run-abc",
		TicketID: "TKT-9",
		Stage:    protocol.StageRefine,
		State:    task.StateRunning,
	}
	m, _ = m.Update(DiagnosticFetchedMsg{Record: DiagnosticRun{Run: run}})

	view := m.View()
	assert.Contains(t, view, "TKT-9", "ticket should surface in the title line once loaded")
	assert.Contains(t, view, "No stage history recorded", "empty chain should get a placeholder")
}

func TestDiagnosticModel_StageRendered(t *testing.T) {
	m := NewDiagnostic("run-abc", 120, 30)
	run := broker.RunRecord{
		RunID:    "run-abc",
		TicketID: "TKT-42",
		Stage:    protocol.StageReview,
		State:    task.StateGated,
	}
	stages := []broker.StageRecord{
		fakeStage("run-abc", protocol.StageRefine, 0, 0, 10*time.Minute),
		fakeStage("run-abc", protocol.StageAnalyze, 0, 0, 5*time.Minute),
	}
	entries := make([]DiagnosticEntry, 0, len(stages))
	for _, s := range stages {
		entries = append(entries, DiagnosticEntry{Stage: s})
	}
	sortEntries(entries)

	m, _ = m.Update(DiagnosticFetchedMsg{Record: DiagnosticRun{Run: run, Entries: entries}})

	view := m.View()
	assert.Contains(t, view, "TKT-42", "run header should surface the ticket id")
	assert.Contains(t, view, "refine", "refine stage should render")
	assert.Contains(t, view, "analyze", "analyze stage should render")
}

// TestSortEntries_ChronologicalOrder pins the causal ordering
// invariant: StageHistory returns records newest-first, but the
// diagnostic view reads top-to-bottom in chronological order. A broken
// sort would invert the reading order and confuse retry interleaving.
func TestSortEntries_ChronologicalOrder(t *testing.T) {
	now := time.Now()
	entries := []DiagnosticEntry{
		{Stage: broker.StageRecord{Stage: protocol.StageAnalyze, StartedAt: now.Add(-1 * time.Minute)}},
		{Stage: broker.StageRecord{Stage: protocol.StageRefine, StartedAt: now.Add(-10 * time.Minute)}},
		{Stage: broker.StageRecord{Stage: protocol.StageImplement, StartedAt: now.Add(-30 * time.Second)}},
	}
	sortEntries(entries)

	assert.Equal(t, protocol.StageRefine, entries[0].Stage.Stage, "oldest stage should be first")
	assert.Equal(t, protocol.StageAnalyze, entries[1].Stage.Stage, "middle stage by time should be second")
	assert.Equal(t, protocol.StageImplement, entries[2].Stage.Stage, "newest stage should be last")
}

// TestSortEntries_StableOnTies asserts that ties on StartedAt fall
// back to (Stage, GateIndex) so the view is deterministic for tests
// (and for operators reviewing a run post-hoc). Without this, two
// stages stamped in the same second would shuffle between invocations.
func TestSortEntries_StableOnTies(t *testing.T) {
	sameTime := time.Date(2025, 1, 1, 12, 0, 0, 0, time.UTC)
	entries := []DiagnosticEntry{
		{Stage: broker.StageRecord{Stage: protocol.StageReview, GateIndex: 1, StartedAt: sameTime}},
		{Stage: broker.StageRecord{Stage: protocol.StageReview, GateIndex: 0, StartedAt: sameTime}},
		{Stage: broker.StageRecord{Stage: protocol.StageAnalyze, GateIndex: 0, StartedAt: sameTime}},
	}
	sortEntries(entries)

	// Alphabetical stage, then gate index ascending.
	assert.Equal(t, protocol.StageAnalyze, entries[0].Stage.Stage)
	assert.Equal(t, protocol.StageReview, entries[1].Stage.Stage)
	assert.Equal(t, 0, entries[1].Stage.GateIndex)
	assert.Equal(t, 1, entries[2].Stage.GateIndex)
}

func TestDiagnosticModel_EscDismisses(t *testing.T) {
	m := NewDiagnostic("run-abc", 100, 30)
	_, cmd := m.Update(tea.KeyPressMsg{Text: "esc"})

	require.NotNil(t, cmd, "Esc should emit a dismiss command")
	msg := cmd()
	_, ok := msg.(OverlayDismissMsg)
	assert.True(t, ok, "Esc command should produce OverlayDismissMsg, got %T", msg)
}

// TestDiagnosticModel_NavigationKeys walks n/p through a multi-stage
// record to confirm that focusIdx advances / retreats in bounds and
// re-rendering still produces valid output.
func TestDiagnosticModel_NavigationKeys(t *testing.T) {
	m := NewDiagnostic("run-abc", 120, 30)
	entries := []DiagnosticEntry{
		{Stage: fakeStage("run-abc", protocol.StageRefine, 0, 0, 10*time.Minute)},
		{Stage: fakeStage("run-abc", protocol.StageAnalyze, 0, 0, 5*time.Minute)},
		{Stage: fakeStage("run-abc", protocol.StageImplement, 0, 0, 1*time.Minute)},
	}
	m, _ = m.Update(DiagnosticFetchedMsg{Record: DiagnosticRun{
		Run:     broker.RunRecord{RunID: "run-abc", TicketID: "T"},
		Entries: entries,
	}})

	assert.Equal(t, 0, m.focusIdx, "focus should start on the first entry")

	m, _ = m.Update(tea.KeyPressMsg{Text: "n"})
	assert.Equal(t, 1, m.focusIdx, "n should advance focus")

	m, _ = m.Update(tea.KeyPressMsg{Text: "n"})
	assert.Equal(t, 2, m.focusIdx, "n should advance focus again")

	// Past the end: focus stays at the last entry — no wrap.
	m, _ = m.Update(tea.KeyPressMsg{Text: "n"})
	assert.Equal(t, 2, m.focusIdx, "n past end should stay clamped at the last entry")

	m, _ = m.Update(tea.KeyPressMsg{Text: "p"})
	assert.Equal(t, 1, m.focusIdx, "p should retreat focus")

	m, _ = m.Update(tea.KeyPressMsg{Text: "p"})
	assert.Equal(t, 0, m.focusIdx, "p should retreat focus again")

	// Before the start: focus clamps at 0.
	m, _ = m.Update(tea.KeyPressMsg{Text: "p"})
	assert.Equal(t, 0, m.focusIdx, "p at start should stay clamped")
}

func TestDiagnosticModel_VerboseToggle(t *testing.T) {
	m := NewDiagnostic("run-abc", 120, 30)
	entries := []DiagnosticEntry{
		{
			Stage:      fakeStage("run-abc", protocol.StageImplement, 0, 0, 1*time.Minute),
			VerboseIDs: []string{"<v1@honeycomb.local>", "<v2@honeycomb.local>"},
		},
	}
	m, _ = m.Update(DiagnosticFetchedMsg{Record: DiagnosticRun{
		Run:     broker.RunRecord{RunID: "run-abc", TicketID: "T"},
		Entries: entries,
	}})

	assert.False(t, m.verboseOn, "verbose toggle should start off")

	// Off: verbose ids don't appear.
	view := m.View()
	assert.NotContains(t, view, "<v1@honeycomb.local>", "verbose ids should be hidden before v is pressed")

	m, _ = m.Update(tea.KeyPressMsg{Text: "v"})
	assert.True(t, m.verboseOn, "v should flip verbose on")

	view = m.View()
	assert.Contains(t, view, "<v1@honeycomb.local>", "verbose ids should appear once toggled on")
	assert.Contains(t, view, "verbose(on)", "hint footer should reflect the toggle state")
}

func TestFetchDiagnostic_NilStore(t *testing.T) {
	msg := fetchDiagnostic(context.Background(), nil, "run-abc")
	require.Error(t, msg.Err, "nil store should produce an error")
	assert.Contains(t, msg.Err.Error(), "no run store configured")
}

func TestFetchDiagnostic_RunNotFound(t *testing.T) {
	store := &stubRunStore{} // empty — Get returns ErrRunNotFound
	msg := fetchDiagnostic(context.Background(), store, "run-missing")
	assert.True(t, errors.Is(msg.Err, broker.ErrRunNotFound),
		"ErrRunNotFound should propagate so the view can render the dedicated message")
}

func TestFetchDiagnostic_BuildsEntriesWithVerdicts(t *testing.T) {
	refine := fakeStage("run-abc", protocol.StageRefine, 0, 0, 10*time.Minute)
	review := fakeStage("run-abc", protocol.StageReview, 0, 0, 1*time.Minute)

	store := &stubRunStore{
		run: broker.RunRecord{
			RunID:    "run-abc",
			TicketID: "TKT-42",
			Stage:    protocol.StageReview,
			State:    task.StateGated,
		},
		// StageHistory contract: newest first. The fetcher reverses
		// into chronological order via sortEntries.
		stages: []broker.StageRecord{review, refine},
		verdicts: map[verdictKey]broker.Verdict{
			{stage: protocol.StageReview, gate: 0}: {
				Stage:     protocol.StageReview,
				GateIndex: 0,
				Result:    "PASS",
				Rationale: "ok",
			},
		},
	}
	msg := fetchDiagnostic(context.Background(), store, "run-abc")
	require.NoError(t, msg.Err)
	require.Len(t, msg.Record.Entries, 2)
	// Chronological order post-sort: refine first, review second.
	assert.Equal(t, protocol.StageRefine, msg.Record.Entries[0].Stage.Stage)
	assert.Equal(t, protocol.StageReview, msg.Record.Entries[1].Stage.Stage)
	assert.True(t, msg.Record.Entries[1].HasVerdict, "review gate should have a verdict attached")
	assert.Equal(t, "PASS", msg.Record.Entries[1].Verdict.Result)
	assert.False(t, msg.Record.Entries[0].HasVerdict, "refine without a verdict should stay HasVerdict=false")
}
