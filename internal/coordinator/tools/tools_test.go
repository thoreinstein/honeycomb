package tools

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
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

// MockNNTPFetcher is a mock implementation of broker.NNTPFetcher.
type MockNNTPFetcher struct {
	mock.Mock
}

func (m *MockNNTPFetcher) Fetch(ctx context.Context, msgID string) (protocol.Article, error) {
	args := m.Called(ctx, msgID)
	return args.Get(0).(protocol.Article), args.Error(1)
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
	tool := defineGetRun(g, store)

	store.On("Get", mock.Anything, "R1").Return(broker.RunRecord{RunID: "R1"}, nil)
	store.On("StageHistory", mock.Anything, "R1").Return([]broker.StageRecord{{RunID: "R1", Stage: protocol.StageRefine}}, nil)

	in := getRunInput{RunID: "R1"}
	res, err := tool.RunRaw(ctx, in)
	assert.NoError(t, err)

	raw := assertResultEnvelope(t, res)
	var details runDetails
	require.NoError(t, json.Unmarshal(raw, &details))
	assert.Equal(t, "R1", details.Record.RunID)
	assert.Len(t, details.History, 1)
}

func TestGetRun_NotFound(t *testing.T) {
	ctx := context.Background()
	g := genkit.Init(ctx)
	store := new(MockRunStore)
	tool := defineGetRun(g, store)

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
	tool := defineGetRun(g, store)

	store.On("Get", mock.Anything, "R1").Return(broker.RunRecord{RunID: "R1"}, nil)
	store.On("StageHistory", mock.Anything, "R1").
		Return([]broker.StageRecord(nil), errors.New("boom"))

	res, err := tool.RunRaw(ctx, getRunInput{RunID: "R1"})
	assert.NoError(t, err)

	msg := assertErrorEnvelope(t, res)
	assert.Contains(t, msg, "stage history")
	assert.Contains(t, msg, "boom")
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

	longBody := ""
	for i := 0; i < 11000; i++ {
		longBody += "a"
	}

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

func TestGetGateVerdict(t *testing.T) {
	ctx := context.Background()
	g := genkit.Init(ctx)
	store := new(MockRunStore)
	tool := defineGetGateVerdict(g, store)

	store.On("Get", mock.Anything, "R1").Return(broker.RunRecord{RunID: "R1", Stage: "review", GateIndex: 1}, nil)
	store.On("GateVerdict", mock.Anything, "R1", protocol.Stage("review"), 1).Return(broker.Verdict{Result: "PASS"}, nil)

	in := getGateVerdictInput{RunID: "R1", Stage: "review"}
	res, err := tool.RunRaw(ctx, in)
	assert.NoError(t, err)

	raw := assertResultEnvelope(t, res)
	var verdict broker.Verdict
	require.NoError(t, json.Unmarshal(raw, &verdict))
	assert.Equal(t, "PASS", verdict.Result)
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
	store.On("GateVerdict", mock.Anything, "R1", protocol.Stage("review"), 2).Return(broker.Verdict{Result: "FAIL"}, nil)

	in := getGateVerdictInput{RunID: "R1", Stage: "review"}
	res, err := tool.RunRaw(ctx, in)
	assert.NoError(t, err)

	raw := assertResultEnvelope(t, res)
	var verdict broker.Verdict
	require.NoError(t, json.Unmarshal(raw, &verdict))
	assert.Equal(t, "FAIL", verdict.Result)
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
