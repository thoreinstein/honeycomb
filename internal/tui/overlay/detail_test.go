package overlay

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	tea "charm.land/bubbletea/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/theappiary/honeycomb/internal/broker"
	"github.com/theappiary/honeycomb/internal/broker/task"
	"github.com/theappiary/honeycomb/internal/nntp"
	"github.com/theappiary/honeycomb/internal/protocol"
)

// stubNNTPClient is a scripted DiagnosticNNTPClient for the
// enrichment tests. It captures the sequence of operations and lets
// tests assert exact call order + arguments — important because the
// XHDR discovery flow issues two sweeps (Parent, then Message-ID) and
// a regression that skipped the second pass would silently produce
// empty VerboseIDs with no test failure otherwise.
type stubNNTPClient struct {
	articles    map[string]string           // message-id -> raw article
	articleErrs map[string]error            // message-id -> error to return
	groupErr    error                       // error returned from Group
	xhdrByHdr   map[string][]nntp.XHDREntry // header name -> entries
	xhdrErrs    map[string]error            // header name -> error
	calls       []string                    // accumulating call log for assertions
}

func (s *stubNNTPClient) Group(name string) (int, int, int, error) {
	s.calls = append(s.calls, "Group("+name+")")
	return 0, 0, 0, s.groupErr
}

func (s *stubNNTPClient) ArticleByID(messageID string) (string, error) {
	s.calls = append(s.calls, "ArticleByID("+messageID+")")
	if err, ok := s.articleErrs[messageID]; ok {
		return "", err
	}
	if raw, ok := s.articles[messageID]; ok {
		return raw, nil
	}
	return "", fmt.Errorf("no article %s", messageID)
}

func (s *stubNNTPClient) XHDR(header, rangeSpec string) ([]nntp.XHDREntry, error) {
	s.calls = append(s.calls, "XHDR("+header+","+rangeSpec+")")
	if err, ok := s.xhdrErrs[header]; ok {
		return nil, err
	}
	return s.xhdrByHdr[header], nil
}

func (s *stubNNTPClient) Close() error {
	s.calls = append(s.calls, "Close()")
	return nil
}

// buildArticle formats a minimal valid Article for NNTP parse tests.
// Keeps test bodies readable by encapsulating the required-field boilerplate.
func buildArticle(stage protocol.Stage, runID, ticketID, msgID, parent, repo, branch, body string) string {
	a := protocol.Article{
		From:       "agent@honeycomb.local",
		Newsgroups: protocol.Newsgroup(repo, stage),
		Subject:    "test",
		MessageID:  msgID,
		Date:       "Mon, 01 Jan 2024 00:00:00 GMT",
		Stage:      stage,
		RunID:      runID,
		TicketID:   ticketID,
		Status:     protocol.StatusComplete,
		Parent:     parent,
		Repo:       repo,
		Branch:     branch,
		Body:       body,
	}
	raw, err := protocol.FormatArticle(a)
	if err != nil {
		panic(fmt.Sprintf("buildArticle: %v", err))
	}
	return raw
}

// stubRunStore implements broker.RunStore for detail tests. Each field
// backs a single method; absent fields return the zero value or an
// error the test wants to exercise. The stub is deliberately minimal —
// tests that need richer behaviour can embed or extend it, but most
// diagnostic scenarios only exercise Get / StageHistory / GateVerdict /
// RunVerdicts.
//
// verdicts / verdictErrs drive GateVerdict (latest-per-tuple lookups);
// runVerdicts / runVerdictsErr drive RunVerdicts (chronological list
// used by the retry-binding path). Tests that exercise retry verdicts
// populate runVerdicts directly so the fetcher sees every dispatch's
// result rather than just the collapsed latest.
type stubRunStore struct {
	run            broker.RunRecord
	getErr         error
	stages         []broker.StageRecord
	stagesErr      error
	verdicts       map[verdictKey]broker.Verdict
	verdictErrs    map[verdictKey]error
	runVerdicts    []broker.Verdict
	runVerdictsErr error
	activeResult   []broker.RunRecord
	listResult     []broker.RunRecord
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
	// Fall back to runVerdicts — mirror DoltStore's "latest wins"
	// semantics by walking in order and keeping the most recent match.
	// This keeps tests that populate runVerdicts (the retry-binding
	// scenario) from having to also maintain the map-backed field.
	var (
		found  broker.Verdict
		haveIt bool
	)
	for _, v := range s.runVerdicts {
		if v.Stage == stage && v.GateIndex == gate {
			if !haveIt || v.RecordedAt.After(found.RecordedAt) {
				found = v
				haveIt = true
			}
		}
	}
	if haveIt {
		return found, nil
	}
	return broker.Verdict{}, broker.ErrVerdictNotFound
}
func (s *stubRunStore) RunVerdicts(_ context.Context, _ string) ([]broker.Verdict, error) {
	if s.runVerdictsErr != nil {
		return nil, s.runVerdictsErr
	}
	// When only the latest-per-tuple map is populated, synthesise a
	// chronological list from it so existing tests don't have to be
	// rewritten. Tests that care about retry ordering set
	// runVerdicts directly.
	if len(s.runVerdicts) > 0 {
		out := make([]broker.Verdict, len(s.runVerdicts))
		copy(out, s.runVerdicts)
		return out, nil
	}
	out := make([]broker.Verdict, 0, len(s.verdicts))
	for _, v := range s.verdicts {
		out = append(out, v)
	}
	return out, nil
}

func (s *stubRunStore) SetMergeCleanupState(_ context.Context, _ string, _ broker.CleanupState) error {
	return nil
}

func (s *stubRunStore) SetPRState(_ context.Context, _ string, _ int, _ string) error {
	return nil
}

func (s *stubRunStore) AppendSeenCommentIDs(_ context.Context, _ string, _ []string) error {
	return nil
}

func (s *stubRunStore) AppendSeenReviewIDs(_ context.Context, _ string, _ []string) error {
	return nil
}

func (s *stubRunStore) BumpCommentIteration(_ context.Context, _ string, _ string) error {
	return nil
}

func (s *stubRunStore) BumpCheckIteration(_ context.Context, _ string, _ string) error {
	return nil
}

func (s *stubRunStore) RunsNeedingCleanup(_ context.Context) ([]broker.RunRecord, error) {
	return nil, nil
}

func (s *stubRunStore) RunsWithOpenPR(_ context.Context) ([]broker.RunRecord, error) {
	return nil, nil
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

// TestDiagnosticModel_ScrollToFocus pins the Phase 4 navigation
// contract: pressing n doesn't just advance focusIdx, it moves the
// viewport's Y offset so the focused entry becomes visible. A
// regression that advanced focusIdx without scrolling would leave
// long chains with n/p silently doing nothing from the operator's
// point of view.
func TestDiagnosticModel_ScrollToFocus(t *testing.T) {
	// Use a deliberately small panel so the rendered content exceeds
	// the viewport height — otherwise SetYOffset clamps to zero and
	// the "did we scroll?" assertion is vacuously true.
	m := NewDiagnostic("run-abc", 60, 8)
	entries := []DiagnosticEntry{
		{Stage: fakeStage("run-abc", protocol.StageRefine, 0, 0, 10*time.Minute)},
		{Stage: fakeStage("run-abc", protocol.StageAnalyze, 0, 0, 5*time.Minute)},
		{Stage: fakeStage("run-abc", protocol.StageImplement, 0, 0, 1*time.Minute)},
	}
	m, _ = m.Update(DiagnosticFetchedMsg{Record: DiagnosticRun{
		Run:     broker.RunRecord{RunID: "run-abc", TicketID: "T"},
		Entries: entries,
	}})

	require.Len(t, m.entryOffsets, 3, "rebuildContent should record an offset per entry")
	assert.Equal(t, 0, m.entryOffsets[0], "first entry should start at line 0")
	assert.Greater(t, m.entryOffsets[1], 0, "second entry should be past the first")
	assert.Greater(t, m.entryOffsets[2], m.entryOffsets[1], "third entry must be past the second")

	// Initial Y offset is 0 (top). After n, it should move away from
	// the top.
	require.Equal(t, 0, m.viewport.YOffset(), "viewport should start at the top")

	m, _ = m.Update(tea.KeyPressMsg{Text: "n"})
	assert.Equal(t, 1, m.focusIdx, "n advances focus")
	assert.Greater(t, m.viewport.YOffset(), 0,
		"viewport should scroll past the top when focusing a later entry")
}

// TestDiagnosticModel_HalfPageScrolling verifies that ctrl+d and ctrl+u
// are correctly delegated to the viewport for half-page scrolling.
func TestDiagnosticModel_HalfPageScrolling(t *testing.T) {
	// Small viewport, large content.
	m := NewDiagnostic("run-abc", 60, 10)
	// Create enough entries to ensure content is taller than the viewport.
	entries := make([]DiagnosticEntry, 0, 20)
	for i := 0; i < 20; i++ {
		entries = append(entries, DiagnosticEntry{
			Stage: broker.StageRecord{
				Stage:     protocol.Stage("stage-" + fmt.Sprint(i)),
				StartedAt: time.Now().Add(time.Duration(i) * time.Minute),
			},
			Article:    protocol.Article{Body: "Line 1\nLine 2\nLine 3\nLine 4"},
			HasArticle: true,
		})
	}
	m, _ = m.Update(DiagnosticFetchedMsg{Record: DiagnosticRun{
		Run:     broker.RunRecord{RunID: "run-abc"},
		Entries: entries,
	}})

	initialOffset := m.viewport.YOffset()
	assert.Equal(t, 0, initialOffset, "should start at top")

	// ctrl+d: scroll down.
	m, _ = m.Update(tea.KeyPressMsg{Text: "ctrl+d"})
	downOffset := m.viewport.YOffset()
	assert.Greater(t, downOffset, initialOffset, "ctrl+d should scroll down")

	// ctrl+u: scroll back up.
	m, _ = m.Update(tea.KeyPressMsg{Text: "ctrl+u"})
	upOffset := m.viewport.YOffset()
	assert.Less(t, upOffset, downOffset, "ctrl+u should scroll up")
	assert.Equal(t, initialOffset, upOffset, "should be back at start")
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
	msg := fetchDiagnostic(context.Background(), nil, nil, "run-abc")
	require.Error(t, msg.Err, "nil store should produce an error")
	assert.Contains(t, msg.Err.Error(), "no run store configured")
}

func TestFetchDiagnostic_RunNotFound(t *testing.T) {
	store := &stubRunStore{} // empty — Get returns ErrRunNotFound
	msg := fetchDiagnostic(context.Background(), store, nil, "run-missing")
	assert.True(t, errors.Is(msg.Err, broker.ErrRunNotFound),
		"ErrRunNotFound should propagate so the view can render the dedicated message")
}

// TestFetchDiagnostic_EnrichesFromNNTP exercises the full Phase 3 data
// path: the fetcher pulls the run record + stages from the store, dials
// the scripted NNTP client, fetches each stage article, and discovers
// verbose-log children by parent header.
//
// The scenario models a two-stage run (refine + implement) where the
// implement stage has two verbose children posted under it. The test
// asserts:
//   - both entries have HasArticle=true with correctly parsed Repo/Branch
//   - the implement entry's VerboseIDs contains exactly the two expected
//     child message-ids, in insertion order
//   - Close() is called even on the success path
func TestFetchDiagnostic_EnrichesFromNNTP(t *testing.T) {
	runID := "run-abc"
	refineMsgID := "<refine-001@honeycomb.local>"
	implementMsgID := "<implement-001@honeycomb.local>"
	v1ID := "<verbose-1@honeycomb.local>"
	v2ID := "<verbose-2@honeycomb.local>"

	refineArticle := buildArticle(protocol.StageRefine, runID, "TKT-1", refineMsgID, "", "myrepo", "", "refine body")
	implementArticle := buildArticle(protocol.StageImplement, runID, "TKT-1", implementMsgID, refineMsgID, "myrepo", "hc/run-abc", "implement body")

	stub := &stubNNTPClient{
		articles: map[string]string{
			refineMsgID:    refineArticle,
			implementMsgID: implementArticle,
		},
		xhdrByHdr: map[string][]nntp.XHDREntry{
			// Parent sweep for the refine verbose group: nothing pointing at refine.
			// Parent sweep for the implement verbose group: two children.
			// We stub a single map keyed by header name — both stages read
			// X-Honeycomb-Parent — so list every verbose child here and
			// let the fetcher's value-filter do the work.
			protocol.HeaderParent: {
				{ArticleNum: 10, Value: implementMsgID},
				{ArticleNum: 11, Value: implementMsgID},
			},
			"Message-ID": {
				{ArticleNum: 10, Value: v1ID},
				{ArticleNum: 11, Value: v2ID},
			},
		},
	}

	store := &stubRunStore{
		run: broker.RunRecord{
			RunID:    runID,
			TicketID: "TKT-1",
			Stage:    protocol.StageImplement,
			State:    task.StateCompleted,
		},
		stages: []broker.StageRecord{
			{
				RunID:           runID,
				Stage:           protocol.StageRefine,
				GateIndex:       0,
				ResultMessageID: refineMsgID,
				StartedAt:       time.Now().Add(-10 * time.Minute),
			},
			{
				RunID:           runID,
				Stage:           protocol.StageImplement,
				GateIndex:       0,
				ResultMessageID: implementMsgID,
				StartedAt:       time.Now().Add(-2 * time.Minute),
			},
		},
	}

	dial := func(_ context.Context) (DiagnosticNNTPClient, error) {
		return stub, nil
	}

	msg := fetchDiagnostic(context.Background(), store, dial, runID)
	require.NoError(t, msg.Err)
	require.Len(t, msg.Record.Entries, 2, "refine + implement should both land in the chain")

	// Chronological order: refine (earlier) first, implement second.
	refine := msg.Record.Entries[0]
	implement := msg.Record.Entries[1]

	assert.Equal(t, protocol.StageRefine, refine.Stage.Stage)
	assert.True(t, refine.HasArticle, "refine article should have been fetched")
	assert.Equal(t, "myrepo", refine.Article.Repo)
	// Refine posted no verbose children, so the parent sweep yields
	// only implement-parented entries — VerboseIDs must stay empty.
	assert.Empty(t, refine.VerboseIDs, "refine should have no verbose children in this scenario")

	assert.Equal(t, protocol.StageImplement, implement.Stage.Stage)
	assert.True(t, implement.HasArticle, "implement article should have been fetched")
	assert.Equal(t, "hc/run-abc", implement.Article.Branch, "branch header should be parsed into the article")
	require.Len(t, implement.VerboseIDs, 2, "implement should have two verbose children")
	assert.Equal(t, v1ID, implement.VerboseIDs[0])
	assert.Equal(t, v2ID, implement.VerboseIDs[1])

	// Close must fire — a leaked connection would eventually exhaust
	// the leafnode socket budget.
	assert.Contains(t, stub.calls, "Close()", "NNTP client must be closed after fetch")
}

// TestFetchDiagnostic_ArticleFetchErrorDegrades exercises the "one
// missing article shouldn't wipe the chain" contract. The implement
// stage's article fetch fails, but the refine stage's does not; the
// view should still render both entries, with implement marked as
// HasArticle=false.
func TestFetchDiagnostic_ArticleFetchErrorDegrades(t *testing.T) {
	runID := "run-abc"
	refineMsgID := "<refine-001@honeycomb.local>"
	implementMsgID := "<implement-001@honeycomb.local>"

	refineArticle := buildArticle(protocol.StageRefine, runID, "TKT-1", refineMsgID, "", "myrepo", "", "refine body")

	stub := &stubNNTPClient{
		articles: map[string]string{refineMsgID: refineArticle},
		articleErrs: map[string]error{
			implementMsgID: errors.New("article vanished"),
		},
	}

	store := &stubRunStore{
		run: broker.RunRecord{RunID: runID, TicketID: "TKT-1"},
		stages: []broker.StageRecord{
			{RunID: runID, Stage: protocol.StageRefine, ResultMessageID: refineMsgID, StartedAt: time.Now().Add(-10 * time.Minute)},
			{RunID: runID, Stage: protocol.StageImplement, ResultMessageID: implementMsgID, StartedAt: time.Now().Add(-2 * time.Minute)},
		},
	}

	dial := func(_ context.Context) (DiagnosticNNTPClient, error) {
		return stub, nil
	}

	msg := fetchDiagnostic(context.Background(), store, dial, runID)
	require.NoError(t, msg.Err)
	require.Len(t, msg.Record.Entries, 2)
	assert.True(t, msg.Record.Entries[0].HasArticle, "refine article should be present")
	assert.False(t, msg.Record.Entries[1].HasArticle,
		"implement should render without an article when fetch fails — no hard error")
}

// TestFetchDiagnostic_DialFailureDegrades confirms that a failed NNTP
// dial doesn't propagate as a fatal error — the fetch still returns
// a store-only view.
func TestFetchDiagnostic_DialFailureDegrades(t *testing.T) {
	store := &stubRunStore{
		run: broker.RunRecord{RunID: "run-abc", TicketID: "TKT-1"},
		stages: []broker.StageRecord{
			{RunID: "run-abc", Stage: protocol.StageRefine, ResultMessageID: "<r@honeycomb.local>", StartedAt: time.Now()},
		},
	}
	dial := func(_ context.Context) (DiagnosticNNTPClient, error) {
		return nil, errors.New("connection refused")
	}

	msg := fetchDiagnostic(context.Background(), store, dial, "run-abc")
	require.NoError(t, msg.Err, "dial failures should degrade gracefully, not propagate")
	require.Len(t, msg.Record.Entries, 1)
	assert.False(t, msg.Record.Entries[0].HasArticle,
		"article enrichment must be skipped when dial fails")
}

// TestFetchDiagnostic_NilClientFromDialer locks in the defensive guard:
// the DiagnosticNNTPDialer contract requires a non-nil client when err
// is nil, but a misbehaving dialer must not crash the TUI. The fetcher
// degrades to a store-only view the same way it does for a dial error.
func TestFetchDiagnostic_NilClientFromDialer(t *testing.T) {
	store := &stubRunStore{
		run: broker.RunRecord{RunID: "run-abc", TicketID: "TKT-1"},
		stages: []broker.StageRecord{
			{RunID: "run-abc", Stage: protocol.StageRefine, ResultMessageID: "<r@honeycomb.local>", StartedAt: time.Now()},
		},
	}
	dial := func(_ context.Context) (DiagnosticNNTPClient, error) {
		return nil, nil
	}

	msg := fetchDiagnostic(context.Background(), store, dial, "run-abc")
	require.NoError(t, msg.Err, "nil-client dial must degrade gracefully, not panic or propagate")
	require.Len(t, msg.Record.Entries, 1)
	assert.False(t, msg.Record.Entries[0].HasArticle,
		"article enrichment must be skipped when the dialer returns a nil client")
}

// TestXHDRRangeFor pins the compaction logic that lets the XHDR
// discovery pass fetch Message-IDs in a single round trip. A broken
// range would either span too little (missing articles) or issue
// more commands than necessary.
func TestXHDRRangeFor(t *testing.T) {
	tests := []struct {
		name string
		nums []int
		want string
	}{
		{"single", []int{10}, "10"},
		{"contiguous", []int{10, 11, 12}, "10-12"},
		{"out of order", []int{20, 10, 15}, "10-20"},
		{"sparse still covered by one range", []int{5, 42}, "5-42"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, xhdrRangeFor(tc.nums))
		})
	}
}

// TestDiagnosticModel_BranchLinkRendered pins the Phase 5 contract
// that the stage's branch (from X-Honeycomb-Branch) is surfaced as a
// dedicated line in the rendered entry. Reviewers rely on the branch
// being obvious — burying it inside the markdown body would make
// cross-linking to a PR require copy-paste from the article headers.
func TestDiagnosticModel_BranchLinkRendered(t *testing.T) {
	m := NewDiagnostic("run-abc", 120, 30)
	art := protocol.Article{
		Stage:  protocol.StageImplement,
		Branch: "honeycomb/run-abc-xyz",
		Body:   "implementation complete",
	}
	entries := []DiagnosticEntry{
		{
			Stage:      fakeStage("run-abc", protocol.StageImplement, 0, 0, 1*time.Minute),
			Article:    art,
			HasArticle: true,
		},
	}
	m, _ = m.Update(DiagnosticFetchedMsg{Record: DiagnosticRun{
		Run:     broker.RunRecord{RunID: "run-abc", TicketID: "T"},
		Entries: entries,
	}})

	view := m.View()
	assert.Contains(t, view, "branch:", "branch line should be visible so reviewers can find the PR source")
	assert.Contains(t, view, "honeycomb/run-abc-xyz", "branch name should be rendered verbatim")
}

// TestDiagnosticModel_BranchOmittedWhenEmpty asserts the inverse: a
// stage whose article has no branch set must not render a "branch:"
// line. An empty branch line would lie about the stage's worktree
// status — compound/refine stages don't produce branches at all.
func TestDiagnosticModel_BranchOmittedWhenEmpty(t *testing.T) {
	m := NewDiagnostic("run-abc", 120, 30)
	art := protocol.Article{
		Stage: protocol.StageRefine,
		Body:  "specification ready",
	}
	entries := []DiagnosticEntry{
		{
			Stage:      fakeStage("run-abc", protocol.StageRefine, 0, 0, 1*time.Minute),
			Article:    art,
			HasArticle: true,
		},
	}
	m, _ = m.Update(DiagnosticFetchedMsg{Record: DiagnosticRun{
		Run:     broker.RunRecord{RunID: "run-abc", TicketID: "T"},
		Entries: entries,
	}})

	view := m.View()
	assert.NotContains(t, view, "branch:", "no branch header should render when the article lacks a Branch field")
}

// TestDiagnosticModel_RetryInterleaving models the retry path that
// motivated the diagnostic viewer: the same stage is dispatched
// twice, with a gate failure between them, and each retry has its
// own verdict. The view must preserve chronological order (first
// attempt, its failure, second attempt, its pass) so the operator
// can reconstruct the decision chain.
//
// Using explicit StartedAt stamps rather than StageHistory's
// newest-first contract so the test's setup mirrors a real record —
// the fetcher is what translates the store order into display order.
func TestDiagnosticModel_RetryInterleaving(t *testing.T) {
	runID := "run-abc"
	t0 := time.Date(2025, 1, 1, 10, 0, 0, 0, time.UTC)

	// Scenario: review stage runs twice. First run fails the gate
	// (rejected with feedback), broker retries with a fresh worktree,
	// second run passes.
	stages := []broker.StageRecord{
		// Retries get distinct ResultMessageIDs (the broker allocates
		// a fresh slot per dispatch) and distinct StartedAt values.
		{RunID: runID, Stage: protocol.StageReview, GateIndex: 0, ResultMessageID: "<review-1@honeycomb.local>", StartedAt: t0.Add(1 * time.Minute)},
		{RunID: runID, Stage: protocol.StageReview, GateIndex: 0, ResultMessageID: "<review-2@honeycomb.local>", StartedAt: t0.Add(5 * time.Minute)},
		{RunID: runID, Stage: protocol.StageImplement, GateIndex: 0, ResultMessageID: "<implement-1@honeycomb.local>", StartedAt: t0},
	}

	entries := make([]DiagnosticEntry, 0, len(stages))
	for _, s := range stages {
		entries = append(entries, DiagnosticEntry{Stage: s})
	}
	sortEntries(entries)

	// Chronological: implement first, then review attempts 1 and 2 in
	// order. Distinct ResultMessageIDs keep the two review attempts
	// from collapsing.
	require.Len(t, entries, 3)
	assert.Equal(t, protocol.StageImplement, entries[0].Stage.Stage)
	assert.Equal(t, protocol.StageReview, entries[1].Stage.Stage)
	assert.Equal(t, "<review-1@honeycomb.local>", entries[1].Stage.ResultMessageID)
	assert.Equal(t, protocol.StageReview, entries[2].Stage.Stage)
	assert.Equal(t, "<review-2@honeycomb.local>", entries[2].Stage.ResultMessageID)
}

// TestDiagnosticModel_MultiGateSameStage covers the parallel case:
// a single stage has multiple gates (serial sequence) — each gate
// dispatch is recorded with its own GateIndex. The viewer should
// render each as a distinct entry so the operator can see the gate
// sequence, not just a collapsed single row.
func TestDiagnosticModel_MultiGateSameStage(t *testing.T) {
	runID := "run-abc"
	t0 := time.Date(2025, 1, 1, 10, 0, 0, 0, time.UTC)

	stages := []broker.StageRecord{
		{RunID: runID, Stage: protocol.StageReview, GateIndex: 0, ResultMessageID: "<gate-0@honeycomb.local>", StartedAt: t0.Add(1 * time.Minute)},
		{RunID: runID, Stage: protocol.StageReview, GateIndex: 1, ResultMessageID: "<gate-1@honeycomb.local>", StartedAt: t0.Add(2 * time.Minute)},
		{RunID: runID, Stage: protocol.StageReview, GateIndex: 2, ResultMessageID: "<gate-2@honeycomb.local>", StartedAt: t0.Add(3 * time.Minute)},
	}

	entries := make([]DiagnosticEntry, 0, len(stages))
	for _, s := range stages {
		entries = append(entries, DiagnosticEntry{Stage: s})
	}
	sortEntries(entries)

	require.Len(t, entries, 3)
	for i, e := range entries {
		assert.Equal(t, i, e.Stage.GateIndex, "gate index should monotonically increase")
	}

	// The rendered view should show all three gate blocks — a single
	// collapsed row would hide the gate sequence, which is exactly
	// what the viewer exists to surface.
	m := NewDiagnostic(runID, 120, 40)
	m, _ = m.Update(DiagnosticFetchedMsg{Record: DiagnosticRun{
		Run:     broker.RunRecord{RunID: runID, TicketID: "T"},
		Entries: entries,
	}})

	view := m.View()
	assert.Contains(t, view, "gate=0")
	assert.Contains(t, view, "gate=1")
	assert.Contains(t, view, "gate=2")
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
	msg := fetchDiagnostic(context.Background(), store, nil, "run-abc")
	require.NoError(t, msg.Err)
	require.Len(t, msg.Record.Entries, 2)
	// Chronological order post-sort: refine first, review second.
	assert.Equal(t, protocol.StageRefine, msg.Record.Entries[0].Stage.Stage)
	assert.Equal(t, protocol.StageReview, msg.Record.Entries[1].Stage.Stage)
	assert.True(t, msg.Record.Entries[1].HasVerdict, "review gate should have a verdict attached")
	assert.Equal(t, "PASS", msg.Record.Entries[1].Verdict.Result)
	assert.False(t, msg.Record.Entries[0].HasVerdict, "refine without a verdict should stay HasVerdict=false")
}

// TestFetchDiagnostic_RetryVerdictsBindPerAttempt is the regression
// guard for the diagnostic viewer's central diagnostic promise: when
// the same (Stage, GateIndex) tuple re-dispatches with different
// verdicts — the classic "review failed, operator requested changes,
// next attempt passed" cycle — each dispatch row must surface the
// verdict that actually came from that dispatch, not the collapsed
// "latest" verdict for the tuple.
//
// The bug this test pins: RunStore.GateVerdict returns only the most
// recent verdict per (Run, Stage, GateIndex), so looking up the
// verdict once per tuple (the pre-fix behaviour) attached the final
// PASS to both attempts. The viewer then rendered "PASS" twice for a
// chain that should read "FAIL then PASS". Without this test a
// regression would slip through silently because the existing
// retry-ordering test only checks StageRecord positions, not
// verdicts.
//
// Scenario modelled:
//   - implement stage runs once and posts its result (no verdict).
//   - review stage gate 0 runs, verdict recorded as FAIL with a
//     "needs more tests" rationale.
//   - review stage gate 0 re-dispatches, verdict recorded as PASS
//     with an "approved" rationale.
//
// The chronological output must therefore be:
//  1. implement — HasVerdict=false
//  2. review (1st attempt) — HasVerdict=true, FAIL, "needs more tests"
//  3. review (2nd attempt) — HasVerdict=true, PASS, "approved"
func TestFetchDiagnostic_RetryVerdictsBindPerAttempt(t *testing.T) {
	runID := "run-abc"
	t0 := time.Date(2025, 1, 1, 10, 0, 0, 0, time.UTC)

	implementStage := broker.StageRecord{
		RunID:           runID,
		Stage:           protocol.StageImplement,
		GateIndex:       0,
		ResultMessageID: "<implement-1@honeycomb.local>",
		StartedAt:       t0,
		EndedAt:         t0.Add(30 * time.Second),
	}
	reviewAttempt1 := broker.StageRecord{
		RunID:           runID,
		Stage:           protocol.StageReview,
		GateIndex:       0,
		ResultMessageID: "<review-1@honeycomb.local>",
		ExitCode:        1,
		StartedAt:       t0.Add(1 * time.Minute),
		EndedAt:         t0.Add(1*time.Minute + 20*time.Second),
	}
	reviewAttempt2 := broker.StageRecord{
		RunID:           runID,
		Stage:           protocol.StageReview,
		GateIndex:       0,
		ResultMessageID: "<review-2@honeycomb.local>",
		ExitCode:        0,
		StartedAt:       t0.Add(5 * time.Minute),
		EndedAt:         t0.Add(5*time.Minute + 20*time.Second),
	}

	// Two verdicts for the same (review, 0) tuple. The binder must
	// attach FAIL to the first attempt and PASS to the second.
	//
	// NB: the verdict's ResultMessageID is the gate article's ID, not
	// the stage's result ID — they're independent slots — so the binder
	// cannot match by ResultMessageID and must rely on chronological
	// ordering instead.
	verdictFail := broker.Verdict{
		RunID:           runID,
		Stage:           protocol.StageReview,
		GateIndex:       0,
		ResultMessageID: "<gate-1@honeycomb.local>",
		Result:          "FAIL",
		Rationale:       "needs more tests",
		RecordedAt:      t0.Add(1*time.Minute + 25*time.Second),
	}
	verdictPass := broker.Verdict{
		RunID:           runID,
		Stage:           protocol.StageReview,
		GateIndex:       0,
		ResultMessageID: "<gate-2@honeycomb.local>",
		Result:          "PASS",
		Rationale:       "approved",
		RecordedAt:      t0.Add(5*time.Minute + 25*time.Second),
	}

	store := &stubRunStore{
		run: broker.RunRecord{
			RunID:    runID,
			TicketID: "TKT-42",
			Stage:    protocol.StageReview,
			State:    task.StateCompleted,
		},
		// StageHistory is newest-first per contract. The fetcher is
		// responsible for reversing into chronological display order.
		stages: []broker.StageRecord{reviewAttempt2, reviewAttempt1, implementStage},
		// Populate runVerdicts directly so the binder sees every row.
		// Using the map-backed `verdicts` field would collapse both
		// attempts to a single entry per tuple, which is exactly what
		// the pre-fix lookup did — and is the silent failure this test
		// must make loud.
		runVerdicts: []broker.Verdict{verdictFail, verdictPass},
	}

	msg := fetchDiagnostic(context.Background(), store, nil, runID)
	require.NoError(t, msg.Err)
	require.Len(t, msg.Record.Entries, 3,
		"expected one entry per stage dispatch: implement, review-1, review-2")

	// Chronological order: implement, review attempt 1, review attempt 2.
	assert.Equal(t, protocol.StageImplement, msg.Record.Entries[0].Stage.Stage)
	assert.Equal(t, "<implement-1@honeycomb.local>", msg.Record.Entries[0].Stage.ResultMessageID)
	assert.False(t, msg.Record.Entries[0].HasVerdict,
		"implement is not a gate stage — no verdict should attach")

	assert.Equal(t, protocol.StageReview, msg.Record.Entries[1].Stage.Stage)
	assert.Equal(t, "<review-1@honeycomb.local>", msg.Record.Entries[1].Stage.ResultMessageID,
		"second entry must be the first review attempt")
	require.True(t, msg.Record.Entries[1].HasVerdict,
		"first review attempt must have a verdict — the FAIL from gate 0's first resolution")
	assert.Equal(t, "FAIL", msg.Record.Entries[1].Verdict.Result,
		"first attempt must surface the original FAIL, not the later PASS")
	assert.Equal(t, "needs more tests", msg.Record.Entries[1].Verdict.Rationale,
		"rationale must track with the verdict — mixing them would defeat the viewer's purpose")

	assert.Equal(t, protocol.StageReview, msg.Record.Entries[2].Stage.Stage)
	assert.Equal(t, "<review-2@honeycomb.local>", msg.Record.Entries[2].Stage.ResultMessageID,
		"third entry must be the retry")
	require.True(t, msg.Record.Entries[2].HasVerdict,
		"second review attempt must have a verdict — the PASS from gate 0's second resolution")
	assert.Equal(t, "PASS", msg.Record.Entries[2].Verdict.Result,
		"retry must surface the PASS verdict that actually resolved the gate")
	assert.Equal(t, "approved", msg.Record.Entries[2].Verdict.Rationale,
		"rationale must track with the PASS verdict, not inherit the first attempt's text")
}

// TestFetchDiagnostic_RetryVerdictsRenderInView is the end-to-end
// counterpart to TestFetchDiagnostic_RetryVerdictsBindPerAttempt: it
// pushes the fetched record through the DiagnosticModel and asserts
// the rendered view shows both rationales. A purely data-layer test
// would pass even if the render path dropped one of the verdicts on
// the way to the viewport, so we exercise View() here too.
func TestFetchDiagnostic_RetryVerdictsRenderInView(t *testing.T) {
	runID := "run-abc"
	t0 := time.Date(2025, 1, 1, 10, 0, 0, 0, time.UTC)

	stages := []broker.StageRecord{
		{RunID: runID, Stage: protocol.StageReview, GateIndex: 0,
			ResultMessageID: "<review-2@honeycomb.local>", ExitCode: 0,
			StartedAt: t0.Add(5 * time.Minute)},
		{RunID: runID, Stage: protocol.StageReview, GateIndex: 0,
			ResultMessageID: "<review-1@honeycomb.local>", ExitCode: 1,
			StartedAt: t0.Add(1 * time.Minute)},
	}
	store := &stubRunStore{
		run: broker.RunRecord{
			RunID: runID, TicketID: "TKT-42",
			Stage: protocol.StageReview, State: task.StateCompleted,
		},
		stages: stages,
		runVerdicts: []broker.Verdict{
			{Stage: protocol.StageReview, GateIndex: 0,
				Result: "FAIL", Rationale: "needs more tests",
				RecordedAt: t0.Add(1*time.Minute + 25*time.Second)},
			{Stage: protocol.StageReview, GateIndex: 0,
				Result: "PASS", Rationale: "approved",
				RecordedAt: t0.Add(5*time.Minute + 25*time.Second)},
		},
	}

	msg := fetchDiagnostic(context.Background(), store, nil, runID)
	require.NoError(t, msg.Err)

	// Render through the real model. Generous panel dimensions so
	// both entries fit without clipping — a clipped FAIL line could
	// masquerade as a render bug and give us a false positive.
	m := NewDiagnostic(runID, 140, 60)
	m, _ = m.Update(DiagnosticFetchedMsg{Record: msg.Record})
	view := m.View()

	assert.Contains(t, view, "FAIL",
		"the first attempt's FAIL verdict must be visible — that's the whole point of the retry view")
	assert.Contains(t, view, "needs more tests",
		"the rationale from the FAIL attempt must render, not be replaced by the later attempt's text")
	assert.Contains(t, view, "PASS",
		"the second attempt's PASS verdict must also render")
	assert.Contains(t, view, "approved",
		"the PASS rationale must render alongside its verdict")
}

// TestBindVerdictsToStages_EmptyInputs exercises the obvious-but-easy-
// to-break edges: if either stages or verdicts is empty, we must
// return an empty map rather than a nil that callers would have to
// guard against. The production fetchDiagnostic relies on this — a
// nil map would panic on lookup.
func TestBindVerdictsToStages_EmptyInputs(t *testing.T) {
	t.Run("no stages", func(t *testing.T) {
		out := bindVerdictsToStages(nil, []broker.Verdict{
			{Stage: protocol.StageReview, GateIndex: 0, Result: "PASS"},
		})
		assert.NotNil(t, out, "empty stages must return a non-nil empty map so lookups don't panic")
		assert.Len(t, out, 0)
	})
	t.Run("no verdicts", func(t *testing.T) {
		out := bindVerdictsToStages(
			[]broker.StageRecord{{Stage: protocol.StageReview, GateIndex: 0}},
			nil,
		)
		assert.NotNil(t, out, "empty verdicts must return a non-nil empty map")
		assert.Len(t, out, 0)
	})
}

// TestBindVerdictsToStages_MoreVerdictsThanStages covers the scenario
// where a gate auto-approves (verdict recorded without a stage
// dispatch — see broker.recordGateVerdict's auto-approval call path).
// The extra verdicts should simply drop on the floor; stage records
// get their one-per-attempt verdict in chronological order and no
// entry should accidentally inherit an orphan verdict.
func TestBindVerdictsToStages_MoreVerdictsThanStages(t *testing.T) {
	t0 := time.Date(2025, 1, 1, 10, 0, 0, 0, time.UTC)
	stages := []broker.StageRecord{
		{Stage: protocol.StageReview, GateIndex: 0,
			ResultMessageID: "<s1@honeycomb.local>", StartedAt: t0},
	}
	verdicts := []broker.Verdict{
		{Stage: protocol.StageReview, GateIndex: 0, Result: "PASS",
			Rationale: "first", RecordedAt: t0.Add(1 * time.Minute)},
		// Orphan: no second dispatch exists in stages.
		{Stage: protocol.StageReview, GateIndex: 0, Result: "FAIL",
			Rationale: "orphan", RecordedAt: t0.Add(2 * time.Minute)},
	}

	out := bindVerdictsToStages(stages, verdicts)
	require.Len(t, out, 1, "only the dispatched stage should bind a verdict")
	v := out["<s1@honeycomb.local>"]
	assert.Equal(t, "PASS", v.Result, "the first verdict chronologically must bind to the sole dispatch")
	assert.Equal(t, "first", v.Rationale, "orphan verdict must not overwrite the bound one")
}

// TestBindVerdictsToStages_SameStartedAtTie covers the precision-loss
// edge reported during code review: two retries in the same
// (Stage, GateIndex) bucket whose StartedAt values collapse to the
// same instant (second-granular persistence, fast retries). Without a
// stable tiebreaker the binder would inherit StageHistory's
// newest-first order and attach the first verdict to the second
// retry, which is the exact class of misbinding the retry-aware
// binder exists to prevent.
//
// EndedAt is the natural tiebreaker: same-bucket dispatches are
// strictly serial, so the earlier-ended dispatch came first.
func TestBindVerdictsToStages_SameStartedAtTie(t *testing.T) {
	t0 := time.Date(2025, 1, 1, 10, 0, 0, 0, time.UTC)

	// Both retries share StartedAt (precision-loss scenario). The
	// first retry ends at t0+5s; the second ends at t0+15s. Emulate
	// the StageHistory newest-first contract by putting the second
	// retry first in the slice — that's what a real caller hands us.
	first := broker.StageRecord{
		Stage: protocol.StageReview, GateIndex: 0,
		ResultMessageID: "<review-1@honeycomb.local>",
		StartedAt:       t0,
		EndedAt:         t0.Add(5 * time.Second),
	}
	second := broker.StageRecord{
		Stage: protocol.StageReview, GateIndex: 0,
		ResultMessageID: "<review-2@honeycomb.local>",
		StartedAt:       t0,
		EndedAt:         t0.Add(15 * time.Second),
	}
	stages := []broker.StageRecord{second, first} // newest-first, per StageHistory

	verdicts := []broker.Verdict{
		{Stage: protocol.StageReview, GateIndex: 0, Result: "FAIL",
			Rationale: "first-fail", RecordedAt: t0.Add(6 * time.Second)},
		{Stage: protocol.StageReview, GateIndex: 0, Result: "PASS",
			Rationale: "second-pass", RecordedAt: t0.Add(16 * time.Second)},
	}

	out := bindVerdictsToStages(stages, verdicts)
	require.Len(t, out, 2, "each retry should bind its own verdict")

	v1, ok := out["<review-1@honeycomb.local>"]
	require.True(t, ok, "first retry must appear in the binding map")
	assert.Equal(t, "FAIL", v1.Result,
		"the first verdict (chronological) must bind to the first retry — "+
			"binder must not inherit StageHistory's newest-first order on StartedAt ties")
	assert.Equal(t, "first-fail", v1.Rationale)

	v2, ok := out["<review-2@honeycomb.local>"]
	require.True(t, ok, "second retry must appear in the binding map")
	assert.Equal(t, "PASS", v2.Result, "the second verdict must bind to the second retry")
	assert.Equal(t, "second-pass", v2.Rationale)
}

// TestBindVerdictsToStages_SameStartedAt_InFlightRetry covers the
// related case where the later retry is still running (EndedAt zero)
// while the earlier retry has completed. The completed dispatch must
// sort before the in-flight one so its verdict (the only one
// recorded so far) binds to the right attempt.
func TestBindVerdictsToStages_SameStartedAt_InFlightRetry(t *testing.T) {
	t0 := time.Date(2025, 1, 1, 10, 0, 0, 0, time.UTC)

	completed := broker.StageRecord{
		Stage: protocol.StageReview, GateIndex: 0,
		ResultMessageID: "<review-1@honeycomb.local>",
		StartedAt:       t0,
		EndedAt:         t0.Add(5 * time.Second),
	}
	inFlight := broker.StageRecord{
		Stage: protocol.StageReview, GateIndex: 0,
		ResultMessageID: "<review-2@honeycomb.local>",
		StartedAt:       t0,
		// EndedAt zero — dispatch is still running.
	}
	// StageHistory newest-first: in-flight row came in after the
	// completed one, so it sorts first in the raw slice.
	stages := []broker.StageRecord{inFlight, completed}

	verdicts := []broker.Verdict{
		{Stage: protocol.StageReview, GateIndex: 0, Result: "FAIL",
			Rationale: "first-fail", RecordedAt: t0.Add(6 * time.Second)},
	}

	out := bindVerdictsToStages(stages, verdicts)
	require.Len(t, out, 1, "only the completed retry should have bound a verdict")

	v1, ok := out["<review-1@honeycomb.local>"]
	require.True(t, ok,
		"the completed retry (not the in-flight one) must be the verdict holder")
	assert.Equal(t, "FAIL", v1.Result)
	assert.Equal(t, "first-fail", v1.Rationale)

	_, inFlightBound := out["<review-2@honeycomb.local>"]
	assert.False(t, inFlightBound,
		"in-flight retry must not receive the earlier retry's verdict")
}

// TestSortEntries_SameStartedAtRetry mirrors the binder test for the
// display-ordering path. Two retries that collapse on StartedAt must
// render in dispatch order (earlier EndedAt first) so the operator
// sees attempts top-to-bottom in the same order the verdict binder
// walks them — otherwise verdicts would appear "out of order" in the
// viewer even though they are correctly bound.
func TestSortEntries_SameStartedAtRetry(t *testing.T) {
	t0 := time.Date(2025, 1, 1, 10, 0, 0, 0, time.UTC)

	first := DiagnosticEntry{Stage: broker.StageRecord{
		Stage: protocol.StageReview, GateIndex: 0,
		ResultMessageID: "<review-1@honeycomb.local>",
		StartedAt:       t0,
		EndedAt:         t0.Add(5 * time.Second),
	}}
	second := DiagnosticEntry{Stage: broker.StageRecord{
		Stage: protocol.StageReview, GateIndex: 0,
		ResultMessageID: "<review-2@honeycomb.local>",
		StartedAt:       t0,
		EndedAt:         t0.Add(15 * time.Second),
	}}
	// Newest-first input, per StageHistory.
	entries := []DiagnosticEntry{second, first}
	sortEntries(entries)

	require.Len(t, entries, 2)
	assert.Equal(t, "<review-1@honeycomb.local>", entries[0].Stage.ResultMessageID,
		"earlier-ended retry should render first")
	assert.Equal(t, "<review-2@honeycomb.local>", entries[1].Stage.ResultMessageID,
		"later-ended retry should render second")
}
