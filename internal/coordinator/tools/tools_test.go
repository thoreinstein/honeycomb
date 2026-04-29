package tools

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/firebase/genkit/go/genkit"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/theappiary/honeycomb/internal/broker"
	"github.com/theappiary/honeycomb/internal/broker/task"
	"github.com/theappiary/honeycomb/internal/log"
	"github.com/theappiary/honeycomb/internal/protocol"
	"github.com/theappiary/honeycomb/internal/worktree"
)

// envelope captures the standard tool response shape: exactly one of
// `result` or `error` is populated. Tests use this to verify the contract
// promised to the coordinator regardless of success or failure.
type envelope struct {
	Result json.RawMessage `json:"result,omitempty"`
	Error  string          `json:"error,omitempty"`
}

// assertResultEnvelope decodes res into an envelope and asserts it carries a
// `result` (no `error`). Returns the raw result JSON for further decoding.
func assertResultEnvelope(t *testing.T, res any) json.RawMessage {
	t.Helper()
	var env envelope
	mustConvert(res, &env)
	require.Empty(t, env.Error, "expected no error in envelope, got %q", env.Error)
	require.NotNil(t, env.Result, "expected result payload in envelope")
	return env.Result
}

// assertErrorEnvelope decodes res into an envelope and asserts it carries an
// `error` (no `result`). Returns the error message for substring assertions.
func assertErrorEnvelope(t *testing.T, res any) string {
	t.Helper()
	var env envelope
	mustConvert(res, &env)
	require.Empty(t, env.Result, "expected no result in envelope, got %s", env.Result)
	require.NotEmpty(t, env.Error, "expected error message in envelope")
	return env.Error
}

// MockRunStore is a mock implementation of broker.RunStore.
type MockRunStore struct {
	mock.Mock
}

func (m *MockRunStore) Upsert(ctx context.Context, record broker.RunRecord) error {
	args := m.Called(ctx, record)
	return args.Error(0)
}

func (m *MockRunStore) Active(ctx context.Context) ([]broker.RunRecord, error) {
	args := m.Called(ctx)
	return args.Get(0).([]broker.RunRecord), args.Error(1)
}

func (m *MockRunStore) Get(ctx context.Context, runID string) (broker.RunRecord, error) {
	args := m.Called(ctx, runID)
	return args.Get(0).(broker.RunRecord), args.Error(1)
}

func (m *MockRunStore) List(ctx context.Context, filter broker.RunFilter) ([]broker.RunRecord, error) {
	args := m.Called(ctx, filter)
	return args.Get(0).([]broker.RunRecord), args.Error(1)
}

func (m *MockRunStore) RecordStage(ctx context.Context, record broker.StageRecord) error {
	args := m.Called(ctx, record)
	return args.Error(0)
}

func (m *MockRunStore) StageHistory(ctx context.Context, runID string) ([]broker.StageRecord, error) {
	args := m.Called(ctx, runID)
	return args.Get(0).([]broker.StageRecord), args.Error(1)
}

func (m *MockRunStore) RecordVerdict(ctx context.Context, verdict broker.Verdict) error {
	args := m.Called(ctx, verdict)
	return args.Error(0)
}

func (m *MockRunStore) GateVerdict(ctx context.Context, runID string, stage protocol.Stage, gateIndex int) (broker.Verdict, error) {
	args := m.Called(ctx, runID, stage, gateIndex)
	return args.Get(0).(broker.Verdict), args.Error(1)
}

func (m *MockRunStore) RunVerdicts(ctx context.Context, runID string) ([]broker.Verdict, error) {
	args := m.Called(ctx, runID)
	return args.Get(0).([]broker.Verdict), args.Error(1)
}

func (m *MockRunStore) SetMergeCleanupState(ctx context.Context, runID string, state broker.CleanupState) error {
	args := m.Called(ctx, runID, state)
	return args.Error(0)
}

func (m *MockRunStore) SetPRState(ctx context.Context, runID string, number int, state string) error {
	args := m.Called(ctx, runID, number, state)
	return args.Error(0)
}

func (m *MockRunStore) AppendSeenCommentIDs(ctx context.Context, runID string, ids []string) error {
	args := m.Called(ctx, runID, ids)
	return args.Error(0)
}

func (m *MockRunStore) AppendSeenReviewIDs(ctx context.Context, runID string, ids []string) error {
	args := m.Called(ctx, runID, ids)
	return args.Error(0)
}

func (m *MockRunStore) BumpCommentIteration(ctx context.Context, runID, threadRoot string) error {
	args := m.Called(ctx, runID, threadRoot)
	return args.Error(0)
}

func (m *MockRunStore) BumpCheckIteration(ctx context.Context, runID, checkName string) error {
	args := m.Called(ctx, runID, checkName)
	return args.Error(0)
}

func (m *MockRunStore) RunsNeedingCleanup(ctx context.Context) ([]broker.RunRecord, error) {
	args := m.Called(ctx)
	if v := args.Get(0); v != nil {
		return v.([]broker.RunRecord), args.Error(1)
	}
	return nil, args.Error(1)
}

func (m *MockRunStore) RunsWithOpenPR(ctx context.Context) ([]broker.RunRecord, error) {
	args := m.Called(ctx)
	if v := args.Get(0); v != nil {
		return v.([]broker.RunRecord), args.Error(1)
	}
	return nil, args.Error(1)
}

// MockNNTPFetcher is a mock implementation of broker.NNTPFetcher.
type MockNNTPFetcher struct {
	mock.Mock
}

func (m *MockNNTPFetcher) Fetch(ctx context.Context, msgID string) (protocol.Article, error) {
	args := m.Called(ctx, msgID)
	return args.Get(0).(protocol.Article), args.Error(1)
}

func (m *MockNNTPFetcher) FetchRecentKnowledge(ctx context.Context, repo string, limit int, typeFilters []string) ([]protocol.Article, error) {
	args := m.Called(ctx, repo, limit, typeFilters)
	// Nil-safe: callers that don't set up expectations for this method
	// (all existing tools tests) still get a sane zero-value result.
	if v := args.Get(0); v != nil {
		return v.([]protocol.Article), args.Error(1)
	}
	return nil, args.Error(1)
}

func TestListRuns(t *testing.T) {
	ctx := context.Background()
	g := genkit.Init(ctx)
	store := new(MockRunStore)
	tool := defineListRuns(g, store)

	filter := broker.RunFilter{TicketID: "T1", States: []task.State{task.StateRunning}, Limit: 10}
	store.On("List", mock.Anything, filter).Return([]broker.RunRecord{{RunID: "R1"}}, nil)

	in := listRunsInput{TicketID: "T1", State: "running"}
	res, err := tool.RunRaw(ctx, in)
	assert.NoError(t, err)

	raw := assertResultEnvelope(t, res)
	var records []broker.RunRecord
	require.NoError(t, json.Unmarshal(raw, &records))
	assert.Len(t, records, 1)
	assert.Equal(t, "R1", records[0].RunID)
}

func TestListRuns_StoreError(t *testing.T) {
	ctx := context.Background()
	g := genkit.Init(ctx)
	store := new(MockRunStore)
	tool := defineListRuns(g, store)

	store.On("List", mock.Anything, mock.Anything).
		Return([]broker.RunRecord(nil), errors.New("dolt down"))

	// Tool handler must translate store errors into the envelope, never
	// return a bare Go error. The chatter relies on this contract.
	res, err := tool.RunRaw(ctx, listRunsInput{})
	assert.NoError(t, err)

	msg := assertErrorEnvelope(t, res)
	assert.Contains(t, msg, "list runs")
	assert.Contains(t, msg, "dolt down")
}

func TestGetRun(t *testing.T) {
	ctx := context.Background()
	g := genkit.Init(ctx)
	store := new(MockRunStore)
	tool := defineGetRun(g, store, nil, nil)

	// Terminal run so elapsed is deterministic off UpdatedAt, not wall time.
	started := time.Date(2026, 4, 19, 12, 0, 0, 0, time.UTC)
	ended := started.Add(90 * time.Second)
	store.On("Get", mock.Anything, "R1").Return(broker.RunRecord{
		RunID:     "R1",
		State:     task.StateCompleted,
		Stage:     protocol.StageAnalyze,
		CreatedAt: started,
		UpdatedAt: ended,
	}, nil)
	store.On("StageHistory", mock.Anything, "R1").Return([]broker.StageRecord{
		{RunID: "R1", Stage: protocol.StageRefine},
	}, nil)

	in := getRunInput{RunID: "R1"}
	res, err := tool.RunRaw(ctx, in)
	assert.NoError(t, err)

	// The coordinator contract (hc-2uj.3) is
	//   get_run(run_id) -> {state, stage, elapsed, started, stage_history}
	// Decode into the contract shape and assert every field so we catch
	// any regression that reintroduces a nested {record, history} envelope.
	raw := assertResultEnvelope(t, res)
	var details struct {
		State        string               `json:"state"`
		Stage        string               `json:"stage"`
		Started      time.Time            `json:"started"`
		Elapsed      string               `json:"elapsed"`
		StageHistory []broker.StageRecord `json:"stage_history"`
	}
	require.NoError(t, json.Unmarshal(raw, &details))
	assert.Equal(t, string(task.StateCompleted), details.State)
	assert.Equal(t, string(protocol.StageAnalyze), details.Stage)
	assert.True(t, details.Started.Equal(started), "started should match CreatedAt")
	assert.Equal(t, "1m30s", details.Elapsed)
	assert.Len(t, details.StageHistory, 1)
	assert.Equal(t, protocol.StageRefine, details.StageHistory[0].Stage)
}

// TestGetRun_ElapsedForActiveRun verifies that elapsed is computed against
// the current time (not UpdatedAt) while the run is still in flight, so
// the coordinator sees a live clock rather than a frozen snapshot.
func TestGetRun_ElapsedForActiveRun(t *testing.T) {
	ctx := context.Background()
	g := genkit.Init(ctx)
	store := new(MockRunStore)
	tool := defineGetRun(g, store, nil, nil)

	started := time.Now().Add(-2 * time.Minute)
	store.On("Get", mock.Anything, "R1").Return(broker.RunRecord{
		RunID:     "R1",
		State:     task.StateRunning,
		Stage:     protocol.StageImplement,
		CreatedAt: started,
		// UpdatedAt intentionally stale to force use of time.Now().
		UpdatedAt: started,
	}, nil)
	store.On("StageHistory", mock.Anything, "R1").Return([]broker.StageRecord(nil), nil)

	res, err := tool.RunRaw(ctx, getRunInput{RunID: "R1"})
	assert.NoError(t, err)

	raw := assertResultEnvelope(t, res)
	var details struct {
		State   string `json:"state"`
		Elapsed string `json:"elapsed"`
	}
	require.NoError(t, json.Unmarshal(raw, &details))
	assert.Equal(t, string(task.StateRunning), details.State)
	// Should be around 2m — not 0s (that would indicate UpdatedAt was used).
	parsed, err := time.ParseDuration(details.Elapsed)
	require.NoError(t, err)
	assert.GreaterOrEqual(t, parsed, 90*time.Second, "elapsed should tick for live runs")
}

func TestGetRun_NotFound(t *testing.T) {
	ctx := context.Background()
	g := genkit.Init(ctx)
	store := new(MockRunStore)
	tool := defineGetRun(g, store, nil, nil)

	store.On("Get", mock.Anything, "R1").Return(broker.RunRecord{}, broker.ErrRunNotFound)

	in := getRunInput{RunID: "R1"}
	res, err := tool.RunRaw(ctx, in)
	// Failure path must return an envelope, not a bare Go error.
	assert.NoError(t, err)

	msg := assertErrorEnvelope(t, res)
	assert.Contains(t, msg, "not found")
	assert.Contains(t, msg, "R1")
}

func TestGetRun_StageHistoryError(t *testing.T) {
	ctx := context.Background()
	g := genkit.Init(ctx)
	store := new(MockRunStore)
	tool := defineGetRun(g, store, nil, nil)

	store.On("Get", mock.Anything, "R1").Return(broker.RunRecord{RunID: "R1"}, nil)
	store.On("StageHistory", mock.Anything, "R1").
		Return([]broker.StageRecord(nil), errors.New("boom"))

	res, err := tool.RunRaw(ctx, getRunInput{RunID: "R1"})
	assert.NoError(t, err)

	msg := assertErrorEnvelope(t, res)
	assert.Contains(t, msg, "stage history")
	assert.Contains(t, msg, "boom")
}

// TestGetRun_Resurrectable pins the proposal-gating contract: get_run
// returns a resurrectable=true ONLY for failed runs whose worktree
// (when the stage requires one) actually exists on disk. The
// coordinator's chat prompt keys retry/reroute proposals on this flag,
// so a regression here either lets the model propose a doomed retry
// against a reaped worktree or — worse — refuses to propose retry on
// a perfectly-resurrectable failed run on a non-worktree stage.
func TestGetRun_Resurrectable(t *testing.T) {
	cases := []struct {
		name           string
		state          task.State
		stage          protocol.Stage
		worktreeStages map[protocol.Stage]bool
		// preCreate, when true, materialises the conventional worktree
		// dir before the tool is invoked, so the on-disk check succeeds.
		preCreate bool
		want      bool
	}{
		{
			name:           "failed worktree-stage with worktree on disk → resurrectable",
			state:          task.StateFailed,
			stage:          protocol.StageImplement,
			worktreeStages: map[protocol.Stage]bool{protocol.StageImplement: true},
			preCreate:      true,
			want:           true,
		},
		{
			name:           "failed worktree-stage with worktree missing → not resurrectable",
			state:          task.StateFailed,
			stage:          protocol.StageImplement,
			worktreeStages: map[protocol.Stage]bool{protocol.StageImplement: true},
			preCreate:      false,
			want:           false,
		},
		{
			name:           "failed non-worktree stage → resurrectable regardless of disk",
			state:          task.StateFailed,
			stage:          protocol.StageRefine,
			worktreeStages: map[protocol.Stage]bool{protocol.StageImplement: true},
			preCreate:      false,
			want:           true,
		},
		{
			name:           "completed run is never resurrectable",
			state:          task.StateCompleted,
			stage:          protocol.StageImplement,
			worktreeStages: map[protocol.Stage]bool{protocol.StageImplement: true},
			preCreate:      true,
			want:           false,
		},
		{
			name:           "running run is never resurrectable",
			state:          task.StateRunning,
			stage:          protocol.StageImplement,
			worktreeStages: map[protocol.Stage]bool{protocol.StageImplement: true},
			preCreate:      true,
			want:           false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			g := genkit.Init(ctx)
			store := new(MockRunStore)

			repoRoot := t.TempDir()
			mgr := worktree.NewManager(repoRoot, worktree.WithRunner(
				func(_ context.Context, _ string, _ ...string) ([]byte, error) {
					return nil, nil
				},
			))
			runID := "R-resurrect"
			if tc.preCreate {
				require.NoError(t, os.MkdirAll(mgr.Path("honeycomb/"+runID), 0o755))
			}

			tool := defineGetRun(g, store, mgr, tc.worktreeStages)

			created := time.Now().Add(-time.Minute)
			store.On("Get", mock.Anything, runID).Return(broker.RunRecord{
				RunID:     runID,
				State:     tc.state,
				Stage:     tc.stage,
				CreatedAt: created,
				UpdatedAt: created,
			}, nil)
			store.On("StageHistory", mock.Anything, runID).Return([]broker.StageRecord(nil), nil)

			res, err := tool.RunRaw(ctx, getRunInput{RunID: runID})
			require.NoError(t, err)

			raw := assertResultEnvelope(t, res)
			var details struct {
				Resurrectable bool `json:"resurrectable"`
			}
			require.NoError(t, json.Unmarshal(raw, &details))
			assert.Equal(t, tc.want, details.Resurrectable)
		})
	}
}

// TestGetRun_Resurrectable_NilDeps documents the conservative
// short-circuit: when the worktree manager or stage map is unwired,
// every failed run is reported as resurrectable. The broker's
// AdoptRunByID short-circuits the same way (no manager → no on-disk
// check), so the coordinator's hint stays consistent with what the
// broker will actually accept.
func TestGetRun_Resurrectable_NilDeps(t *testing.T) {
	ctx := context.Background()
	g := genkit.Init(ctx)
	store := new(MockRunStore)
	tool := defineGetRun(g, store, nil, nil)

	store.On("Get", mock.Anything, "R-nil").Return(broker.RunRecord{
		RunID: "R-nil",
		State: task.StateFailed,
		Stage: protocol.StageImplement,
	}, nil)
	store.On("StageHistory", mock.Anything, "R-nil").Return([]broker.StageRecord(nil), nil)

	res, err := tool.RunRaw(ctx, getRunInput{RunID: "R-nil"})
	require.NoError(t, err)

	raw := assertResultEnvelope(t, res)
	var details struct {
		Resurrectable bool `json:"resurrectable"`
	}
	require.NoError(t, json.Unmarshal(raw, &details))
	assert.True(t, details.Resurrectable,
		"with no worktree manager wired, failed runs must be reported as resurrectable so the prompt's gate stays consistent with the broker's nil-manager short-circuit")
}

func TestGetStageOutput(t *testing.T) {
	ctx := context.Background()
	g := genkit.Init(ctx)
	store := new(MockRunStore)
	fetcher := new(MockNNTPFetcher)
	tool := defineGetStageOutput(g, store, fetcher)

	store.On("StageHistory", mock.Anything, "R1").Return([]broker.StageRecord{
		{Stage: protocol.StageAnalyze, ResultMessageID: "<msg1>"},
	}, nil)
	fetcher.On("Fetch", mock.Anything, "<msg1>").Return(protocol.Article{Body: "output body"}, nil)

	in := getStageOutputInput{RunID: "R1", Stage: "analyze"}
	res, err := tool.RunRaw(ctx, in)
	assert.NoError(t, err)

	raw := assertResultEnvelope(t, res)
	var body string
	require.NoError(t, json.Unmarshal(raw, &body))
	assert.Equal(t, "output body", body)
}

func TestGetStageOutput_Truncation(t *testing.T) {
	ctx := context.Background()
	g := genkit.Init(ctx)
	store := new(MockRunStore)
	fetcher := new(MockNNTPFetcher)
	tool := defineGetStageOutput(g, store, fetcher)

	longBody := strings.Repeat("a", 11000)

	store.On("StageHistory", mock.Anything, "R1").Return([]broker.StageRecord{
		{Stage: protocol.StageAnalyze, ResultMessageID: "<msg1>"},
	}, nil)
	fetcher.On("Fetch", mock.Anything, "<msg1>").Return(protocol.Article{Body: longBody}, nil)

	in := getStageOutputInput{RunID: "R1", Stage: "analyze"}
	res, err := tool.RunRaw(ctx, in)
	assert.NoError(t, err)

	raw := assertResultEnvelope(t, res)
	var body string
	require.NoError(t, json.Unmarshal(raw, &body))
	assert.Len(t, body, 10000+len("\n\n[... TRUNCATED ...]"))
	assert.Contains(t, body, "[... TRUNCATED ...]")
}

func TestGetStageOutput_NoFetcher(t *testing.T) {
	ctx := context.Background()
	g := genkit.Init(ctx)
	store := new(MockRunStore)
	tool := defineGetStageOutput(g, store, nil)

	res, err := tool.RunRaw(ctx, getStageOutputInput{RunID: "R1", Stage: "analyze"})
	assert.NoError(t, err)

	msg := assertErrorEnvelope(t, res)
	assert.Contains(t, msg, "NNTP fetcher not configured")
}

func TestGetStageOutput_MissingArticle(t *testing.T) {
	ctx := context.Background()
	g := genkit.Init(ctx)
	store := new(MockRunStore)
	fetcher := new(MockNNTPFetcher)
	tool := defineGetStageOutput(g, store, fetcher)

	// Stage ran but posted no article.
	store.On("StageHistory", mock.Anything, "R1").Return([]broker.StageRecord{
		{Stage: protocol.StageAnalyze, ResultMessageID: ""},
	}, nil)

	res, err := tool.RunRaw(ctx, getStageOutputInput{RunID: "R1", Stage: "analyze"})
	assert.NoError(t, err)

	msg := assertErrorEnvelope(t, res)
	assert.Contains(t, msg, "no output found")
}

func TestGetStageOutput_FetchError(t *testing.T) {
	ctx := context.Background()
	g := genkit.Init(ctx)
	store := new(MockRunStore)
	fetcher := new(MockNNTPFetcher)
	tool := defineGetStageOutput(g, store, fetcher)

	store.On("StageHistory", mock.Anything, "R1").Return([]broker.StageRecord{
		{Stage: protocol.StageAnalyze, ResultMessageID: "<msg1>"},
	}, nil)
	fetcher.On("Fetch", mock.Anything, "<msg1>").
		Return(protocol.Article{}, errors.New("connection refused"))

	res, err := tool.RunRaw(ctx, getStageOutputInput{RunID: "R1", Stage: "analyze"})
	assert.NoError(t, err)

	msg := assertErrorEnvelope(t, res)
	assert.Contains(t, msg, "fetch article")
	assert.Contains(t, msg, "<msg1>")
	assert.Contains(t, msg, "connection refused")
}

// verdictResult mirrors the hc-2uj.3 contract shape:
//
//	get_gate_verdict(run_id, stage) -> {verdict, categories, findings, raw}
//
// Tests decode into this so a regression that drops a field (or reverts to
// returning the raw broker.Verdict directly) shows up as a decode/assertion
// failure, not as a silent shape drift.
type verdictResult struct {
	Verdict    string         `json:"verdict"`
	Categories []string       `json:"categories"`
	Findings   []string       `json:"findings"`
	Raw        broker.Verdict `json:"raw"`
}

func TestGetGateVerdict(t *testing.T) {
	ctx := context.Background()
	g := genkit.Init(ctx)
	store := new(MockRunStore)
	tool := defineGetGateVerdict(g, store)

	// Reviewer rationale contains both a CATEGORIES footer and bullet
	// findings, so the parser exercises both code paths on a PASS and a FAIL.
	rationale := "#### Correctness\n" +
		"- handler swallows error in doThing\n" +
		"- wraps with wrong sentinel\n" +
		"\n" +
		"CATEGORIES: spec_issues, test_issues\n"
	store.On("Get", mock.Anything, "R1").Return(broker.RunRecord{RunID: "R1", Stage: "review", GateIndex: 1}, nil)
	store.On("GateVerdict", mock.Anything, "R1", protocol.Stage("review"), 1).
		Return(broker.Verdict{
			RunID:     "R1",
			Stage:     protocol.Stage("review"),
			GateIndex: 1,
			Result:    "FAIL",
			Rationale: rationale,
		}, nil)

	in := getGateVerdictInput{RunID: "R1", Stage: "review"}
	res, err := tool.RunRaw(ctx, in)
	assert.NoError(t, err)

	raw := assertResultEnvelope(t, res)
	var out verdictResult
	require.NoError(t, json.Unmarshal(raw, &out))

	// Contract fields — all four are required to be present and populated.
	assert.Equal(t, "FAIL", out.Verdict)
	assert.Equal(t, []string{"spec_issues", "test_issues"}, out.Categories)
	assert.Equal(t, []string{
		"handler swallows error in doThing",
		"wraps with wrong sentinel",
	}, out.Findings)
	assert.Equal(t, "FAIL", out.Raw.Result)
	assert.Equal(t, rationale, out.Raw.Rationale)
	assert.Equal(t, 1, out.Raw.GateIndex)
}

// TestGetGateVerdict_PassNoCategoriesOrFindings asserts the contract stays
// quiet on a clean review: no CATEGORIES line means nil/empty categories,
// no bullet findings means nil/empty findings.
func TestGetGateVerdict_PassNoCategoriesOrFindings(t *testing.T) {
	ctx := context.Background()
	g := genkit.Init(ctx)
	store := new(MockRunStore)
	tool := defineGetGateVerdict(g, store)

	store.On("Get", mock.Anything, "R1").Return(broker.RunRecord{RunID: "R1", Stage: "review", GateIndex: 0}, nil)
	store.On("GateVerdict", mock.Anything, "R1", protocol.Stage("review"), 0).
		Return(broker.Verdict{Result: "PASS", Rationale: "All dimensions pass. Ship it."}, nil)

	res, err := tool.RunRaw(ctx, getGateVerdictInput{RunID: "R1", Stage: "review"})
	assert.NoError(t, err)

	raw := assertResultEnvelope(t, res)
	var out verdictResult
	require.NoError(t, json.Unmarshal(raw, &out))
	assert.Equal(t, "PASS", out.Verdict)
	assert.Empty(t, out.Categories, "no CATEGORIES line → categories should be empty/nil")
	assert.Empty(t, out.Findings, "no bullets → findings should be empty/nil")
}

func TestGetGateVerdict_FromHistory(t *testing.T) {
	ctx := context.Background()
	g := genkit.Init(ctx)
	store := new(MockRunStore)
	tool := defineGetGateVerdict(g, store)

	// Currently on 'compound', but asking for 'review'
	store.On("Get", mock.Anything, "R1").Return(broker.RunRecord{RunID: "R1", Stage: "compound", GateIndex: 0}, nil)
	store.On("StageHistory", mock.Anything, "R1").Return([]broker.StageRecord{
		{Stage: "compound", StartedAt: time.Now()},
		{Stage: "review", GateIndex: 2, StartedAt: time.Now().Add(-time.Hour)},
	}, nil)
	store.On("GateVerdict", mock.Anything, "R1", protocol.Stage("review"), 2).
		Return(broker.Verdict{
			Stage:     protocol.Stage("review"),
			GateIndex: 2,
			Result:    "FAIL",
			Rationale: "CATEGORIES: style_issues\n",
		}, nil)

	in := getGateVerdictInput{RunID: "R1", Stage: "review"}
	res, err := tool.RunRaw(ctx, in)
	assert.NoError(t, err)

	raw := assertResultEnvelope(t, res)
	var out verdictResult
	require.NoError(t, json.Unmarshal(raw, &out))
	assert.Equal(t, "FAIL", out.Verdict)
	assert.Equal(t, []string{"style_issues"}, out.Categories)
	assert.Equal(t, 2, out.Raw.GateIndex, "raw should carry the history-resolved gate index")
}

func TestGetGateVerdict_StageNotInHistory(t *testing.T) {
	ctx := context.Background()
	g := genkit.Init(ctx)
	store := new(MockRunStore)
	tool := defineGetGateVerdict(g, store)

	// Run is on compound; user asks for analyze which never ran.
	store.On("Get", mock.Anything, "R1").Return(broker.RunRecord{RunID: "R1", Stage: "compound", GateIndex: 0}, nil)
	store.On("StageHistory", mock.Anything, "R1").Return([]broker.StageRecord{
		{Stage: "compound"},
	}, nil)

	res, err := tool.RunRaw(ctx, getGateVerdictInput{RunID: "R1", Stage: "analyze"})
	assert.NoError(t, err)

	msg := assertErrorEnvelope(t, res)
	assert.Contains(t, msg, "analyze")
	assert.Contains(t, msg, "not found")
}

func TestGetGateVerdict_VerdictNotFound(t *testing.T) {
	ctx := context.Background()
	g := genkit.Init(ctx)
	store := new(MockRunStore)
	tool := defineGetGateVerdict(g, store)

	store.On("Get", mock.Anything, "R1").Return(broker.RunRecord{RunID: "R1", Stage: "review", GateIndex: 1}, nil)
	store.On("GateVerdict", mock.Anything, "R1", protocol.Stage("review"), 1).
		Return(broker.Verdict{}, broker.ErrVerdictNotFound)

	res, err := tool.RunRaw(ctx, getGateVerdictInput{RunID: "R1", Stage: "review"})
	assert.NoError(t, err)

	msg := assertErrorEnvelope(t, res)
	assert.Contains(t, msg, "gate verdict")
	assert.Contains(t, msg, "verdict not found")
}

func TestTailLogs(t *testing.T) {
	ctx := context.Background()
	g := genkit.Init(ctx)
	ring := log.NewRingHandler(slog.Default().Handler(), 10)
	tool := defineTailLogs(g, ring)

	// Inject a log with run_id.
	logger := slog.New(ring)
	logger.Info("test message", "run_id", "R1")
	logger.Info("other message", "run_id", "R2")

	// Filter by run_id.
	in := tailLogsInput{RunID: "R1"}
	res, err := tool.RunRaw(ctx, in)
	assert.NoError(t, err)

	raw := assertResultEnvelope(t, res)
	var records []log.RenderedRecord
	require.NoError(t, json.Unmarshal(raw, &records))
	assert.Len(t, records, 1)
	assert.Contains(t, records[0].Message, "test message")
	assert.Contains(t, records[0].Message, "run_id=R1")
}

// TestTailLogs_RunIDPrefixCollision pins the fix for the hc-2uj.3 review
// finding: the previous substring filter would let `R1` match `R10` or
// `R100` because the rendered record contains `run_id=R10`, which includes
// `run_id=R1` as a substring. The regex filter must anchor on whitespace
// or end-of-string so only the exact run_id survives.
func TestTailLogs_RunIDPrefixCollision(t *testing.T) {
	ctx := context.Background()
	g := genkit.Init(ctx)
	ring := log.NewRingHandler(slog.Default().Handler(), 10)
	tool := defineTailLogs(g, ring)

	logger := slog.New(ring)
	logger.Info("short run entry", "run_id", "R1")
	logger.Info("longer run entry", "run_id", "R10")
	logger.Info("even longer", "run_id", "R100")

	res, err := tool.RunRaw(ctx, tailLogsInput{RunID: "R1"})
	assert.NoError(t, err)

	raw := assertResultEnvelope(t, res)
	var records []log.RenderedRecord
	require.NoError(t, json.Unmarshal(raw, &records))
	require.Len(t, records, 1, "R1 must not match R10 or R100")
	assert.Contains(t, records[0].Message, "short run entry")
	assert.Contains(t, records[0].Message, "run_id=R1")
	assert.NotContains(t, records[0].Message, "run_id=R10")
}

// TestTailLogs_Since exercises the `since` parameter from the hc-2uj.3
// contract: records with Time strictly before the cutoff are dropped,
// records at or after it are kept.
func TestTailLogs_Since(t *testing.T) {
	ctx := context.Background()
	g := genkit.Init(ctx)
	ring := log.NewRingHandler(slog.Default().Handler(), 10)
	tool := defineTailLogs(g, ring)

	logger := slog.New(ring)
	// Older record, then a newer record. Log them in order so the ring's
	// timestamps put the "new" one's Time after the "old" one's Time.
	logger.Info("old message", "idx", 1)
	time.Sleep(10 * time.Millisecond)
	cutoff := time.Now()
	time.Sleep(10 * time.Millisecond)
	logger.Info("new message", "idx", 2)

	res, err := tool.RunRaw(ctx, tailLogsInput{Since: cutoff.Format(time.RFC3339Nano)})
	assert.NoError(t, err)

	raw := assertResultEnvelope(t, res)
	var records []log.RenderedRecord
	require.NoError(t, json.Unmarshal(raw, &records))
	require.Len(t, records, 1, "only the post-cutoff record should survive `since` filter")
	assert.Contains(t, records[0].Message, "new message")
}

// TestTailLogs_SinceInvalid verifies that a malformed `since` timestamp
// lands in the error envelope rather than silently being ignored.
func TestTailLogs_SinceInvalid(t *testing.T) {
	ctx := context.Background()
	g := genkit.Init(ctx)
	ring := log.NewRingHandler(slog.Default().Handler(), 10)
	tool := defineTailLogs(g, ring)

	res, err := tool.RunRaw(ctx, tailLogsInput{Since: "not-a-timestamp"})
	assert.NoError(t, err)

	msg := assertErrorEnvelope(t, res)
	assert.Contains(t, msg, "parse since")
}

// TestTailLogs_DefaultLimit pins the default limit to 50 per the
// hc-2uj.3 contract. Overfills the ring to force the handler to apply
// its own cap, then asserts the observed cap matches the contract.
func TestTailLogs_DefaultLimit(t *testing.T) {
	ctx := context.Background()
	g := genkit.Init(ctx)
	// Ring large enough that the handler (not the ring) is the limiter.
	ring := log.NewRingHandler(slog.Default().Handler(), 200)
	tool := defineTailLogs(g, ring)

	logger := slog.New(ring)
	const emitted = 120
	for i := range emitted {
		logger.Info("burst message", "seq", i)
	}

	// No Limit supplied → must default to 50.
	res, err := tool.RunRaw(ctx, tailLogsInput{})
	assert.NoError(t, err)

	raw := assertResultEnvelope(t, res)
	var records []log.RenderedRecord
	require.NoError(t, json.Unmarshal(raw, &records))
	assert.Len(t, records, 50, "unspecified limit must default to 50 per contract")
}

func TestTailLogs_NoRing(t *testing.T) {
	ctx := context.Background()
	g := genkit.Init(ctx)
	tool := defineTailLogs(g, nil)

	res, err := tool.RunRaw(ctx, tailLogsInput{})
	assert.NoError(t, err)

	msg := assertErrorEnvelope(t, res)
	assert.Contains(t, msg, "log ring handler not configured")
}

func mustConvert(src any, dst any) {
	bytes, err := json.Marshal(src)
	if err != nil {
		panic(err)
	}
	if err := json.Unmarshal(bytes, dst); err != nil {
		panic(err)
	}
}

// proposalPayload mirrors the action-tool contract:
//
//	{action, params, description}
//
// Tests decode into this so regressions in the shape — a missing field,
// a renamed key, a nested envelope — surface as an assertion failure
// rather than silent drift that the chatter and TUI have to tolerate.
type proposalPayload struct {
	Action      string            `json:"action"`
	Params      map[string]string `json:"params"`
	Description string            `json:"description"`
}

// assertProposalPayload decodes an action-tool result and asserts it
// carries the three proposal fields — action/params/description — with
// the expected action name. Returns the decoded payload so callers can
// assert on params/description specifics.
func assertProposalPayload(t *testing.T, res any, wantAction string) proposalPayload {
	t.Helper()
	var got proposalPayload
	mustConvert(res, &got)
	assert.Equal(t, wantAction, got.Action, "action name mismatch")
	assert.NotEmpty(t, got.Description, "description must be populated")
	// Params may be empty (for no-param actions) but must always be a map,
	// never missing/null — the TUI indexes into it without nil-checking.
	assert.NotNil(t, got.Params, "params must be present (even if empty)")
	return got
}

func TestRetryStage_Proposal(t *testing.T) {
	ctx := context.Background()
	g := genkit.Init(ctx)
	tool := defineRetryStage(g)

	res, err := tool.RunRaw(ctx, retryStageInput{Stage: "implement"})
	assert.NoError(t, err)

	got := assertProposalPayload(t, res, "retry_stage")
	assert.Equal(t, "implement", got.Params["stage"])
	assert.Contains(t, got.Description, "implement")
}

func TestReroute_Proposal(t *testing.T) {
	ctx := context.Background()
	g := genkit.Init(ctx)
	tool := defineReroute(g)

	res, err := tool.RunRaw(ctx, rerouteInput{Stage: "analyze"})
	assert.NoError(t, err)

	got := assertProposalPayload(t, res, "reroute")
	assert.Equal(t, "analyze", got.Params["stage"])
	assert.Contains(t, got.Description, "analyze")
}

func TestApproveGate_Proposal(t *testing.T) {
	ctx := context.Background()
	g := genkit.Init(ctx)
	tool := defineApproveGate(g)

	res, err := tool.RunRaw(ctx, actionNoParams{})
	assert.NoError(t, err)

	got := assertProposalPayload(t, res, "approve_gate")
	assert.Empty(t, got.Params, "approve_gate takes no params")
}

func TestRejectGate_Proposal(t *testing.T) {
	ctx := context.Background()
	g := genkit.Init(ctx)
	tool := defineRejectGate(g)

	res, err := tool.RunRaw(ctx, actionNoParams{})
	assert.NoError(t, err)

	got := assertProposalPayload(t, res, "reject_gate")
	assert.Empty(t, got.Params, "reject_gate takes no params")
}

func TestCancelPipeline_Proposal(t *testing.T) {
	ctx := context.Background()
	g := genkit.Init(ctx)
	tool := defineCancelPipeline(g)

	res, err := tool.RunRaw(ctx, actionNoParams{})
	assert.NoError(t, err)

	got := assertProposalPayload(t, res, "cancel_pipeline")
	assert.Empty(t, got.Params, "cancel_pipeline takes no params")
}

func TestStartPipeline_Proposal(t *testing.T) {
	ctx := context.Background()
	g := genkit.Init(ctx)
	tool := defineStartPipeline(g)

	res, err := tool.RunRaw(ctx, startPipelineInput{TicketID: "TICKET-123"})
	assert.NoError(t, err)

	got := assertProposalPayload(t, res, "start_pipeline")
	assert.Equal(t, "TICKET-123", got.Params["ticket_id"])
	assert.Contains(t, got.Description, "TICKET-123")
}

// TestActionTools_RejectEmptyRequiredArgs pins input validation for the
// three action tools that carry required arguments. Without this guard
// the coordinator could emit a proposal with an empty stage / ticket,
// the user would see a meaningless confirmation ("Retry the  stage"),
// and the TUI would fail on execution — better UX is to fail fast here
// via the standard error envelope so the model can apologise or re-ask.
//
// Each sub-test initialises its own genkit instance because Genkit's
// registry panics when the same tool name is registered twice against
// the same instance.
func TestActionTools_RejectEmptyRequiredArgs(t *testing.T) {
	cases := []struct {
		name    string
		run     func(g *genkit.Genkit, ctx context.Context) (any, error)
		wantMsg string
	}{
		{
			name: "retry_stage empty",
			run: func(g *genkit.Genkit, ctx context.Context) (any, error) {
				return defineRetryStage(g).RunRaw(ctx, retryStageInput{Stage: ""})
			},
			wantMsg: "retry_stage: stage is required",
		},
		{
			name: "retry_stage whitespace",
			run: func(g *genkit.Genkit, ctx context.Context) (any, error) {
				return defineRetryStage(g).RunRaw(ctx, retryStageInput{Stage: "   "})
			},
			wantMsg: "retry_stage: stage is required",
		},
		{
			name: "reroute empty",
			run: func(g *genkit.Genkit, ctx context.Context) (any, error) {
				return defineReroute(g).RunRaw(ctx, rerouteInput{Stage: ""})
			},
			wantMsg: "reroute: stage is required",
		},
		{
			name: "start_pipeline empty",
			run: func(g *genkit.Genkit, ctx context.Context) (any, error) {
				return defineStartPipeline(g).RunRaw(ctx, startPipelineInput{TicketID: ""})
			},
			wantMsg: "start_pipeline: ticket_id is required",
		},
		{
			name: "start_pipeline whitespace",
			run: func(g *genkit.Genkit, ctx context.Context) (any, error) {
				return defineStartPipeline(g).RunRaw(ctx, startPipelineInput{TicketID: "\t "})
			},
			wantMsg: "start_pipeline: ticket_id is required",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			g := genkit.Init(ctx)
			res, err := tc.run(g, ctx)
			require.NoError(t, err)
			assert.Equal(t, tc.wantMsg, assertErrorEnvelope(t, res))
		})
	}
}

// TestRegister_ActionToolsPresent locks in that the Register factory
// wires every action tool into the returned ToolSet by name. A missing
// action would silently strip the coordinator's ability to propose that
// action without any compile-time error, so we explicitly enumerate the
// contract.
func TestRegister_ActionToolsPresent(t *testing.T) {
	ctx := context.Background()
	g := genkit.Init(ctx)
	ts := Register(g, new(MockRunStore), new(MockNNTPFetcher), log.NewRingHandler(slog.Default().Handler(), 10), nil, nil)

	got := map[string]bool{}
	for _, tool := range ts.Tools {
		got[tool.Name()] = true
	}
	for _, want := range []string{
		"retry_stage",
		"reroute",
		"approve_gate",
		"reject_gate",
		"cancel_pipeline",
		"start_pipeline",
	} {
		assert.True(t, got[want], "action tool %q must be registered", want)
	}
}
