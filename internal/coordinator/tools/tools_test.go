package tools

import (
	"context"
	"encoding/json"
	"log/slog"
	"testing"
	"time"

	"github.com/firebase/genkit/go/genkit"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/theappiary/honeycomb/internal/broker"
	"github.com/theappiary/honeycomb/internal/broker/task"
	"github.com/theappiary/honeycomb/internal/log"
	"github.com/theappiary/honeycomb/internal/protocol"
)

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

	var output struct {
		Result []broker.RunRecord `json:"result"`
	}
	mustConvert(res, &output)
	assert.Len(t, output.Result, 1)
	assert.Equal(t, "R1", output.Result[0].RunID)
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

	var output struct {
		Result runDetails `json:"result"`
	}
	mustConvert(res, &output)
	assert.Equal(t, "R1", output.Result.Record.RunID)
	assert.Len(t, output.Result.History, 1)
}

func TestGetRun_NotFound(t *testing.T) {
	ctx := context.Background()
	g := genkit.Init(ctx)
	store := new(MockRunStore)
	tool := defineGetRun(g, store)

	store.On("Get", mock.Anything, "R1").Return(broker.RunRecord{}, broker.ErrRunNotFound)

	in := getRunInput{RunID: "R1"}
	_, err := tool.RunRaw(ctx, in)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "not found")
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
	assert.Equal(t, "output body", res.(map[string]any)["result"].(string))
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
	output := res.(map[string]any)["result"].(string)
	assert.Len(t, output, 10000+len("\n\n[... TRUNCATED ...]"))
	assert.Contains(t, output, "[... TRUNCATED ...]")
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

	var output struct {
		Result broker.Verdict `json:"result"`
	}
	mustConvert(res, &output)
	assert.Equal(t, "PASS", output.Result.Result)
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

	var output struct {
		Result broker.Verdict `json:"result"`
	}
	mustConvert(res, &output)
	assert.Equal(t, "FAIL", output.Result.Result)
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

	var output struct {
		Result []log.RenderedRecord `json:"result"`
	}
	mustConvert(res, &output)
	assert.Len(t, output.Result, 1)
	assert.Contains(t, output.Result[0].Message, "test message")
	assert.Contains(t, output.Result[0].Message, "run_id=R1")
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
