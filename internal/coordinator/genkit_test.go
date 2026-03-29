package coordinator

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/theappiary/honeycomb/internal/protocol"
)

var validStages = []protocol.Stage{
	protocol.StageRefine,
	protocol.StageAnalyze,
	protocol.StageImplement,
	protocol.StageReview,
	protocol.StageCompound,
}

func TestParseRoutingResponse_Valid(t *testing.T) {
	text := `{"target_stage": "refine", "reasoning": "spec was unclear"}`
	decision, err := parseRoutingResponse(text, validStages)
	require.NoError(t, err)
	assert.Equal(t, protocol.StageRefine, decision.TargetStage)
	assert.Equal(t, "spec was unclear", decision.Reasoning)
}

func TestParseRoutingResponse_InvalidJSON(t *testing.T) {
	_, err := parseRoutingResponse("not json", validStages)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "parse")
}

func TestParseRoutingResponse_InvalidStage(t *testing.T) {
	text := `{"target_stage": "nonexistent", "reasoning": "oops"}`
	_, err := parseRoutingResponse(text, validStages)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "invalid stage")
}

func TestParseRoutingResponse_EmptyTargetStage(t *testing.T) {
	text := `{"target_stage": "", "reasoning": "empty"}`
	_, err := parseRoutingResponse(text, validStages)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "invalid stage")
}

func TestParseRoutingResponse_ExtraWhitespace(t *testing.T) {
	text := `  {"target_stage": "analyze", "reasoning": "needs replanning"}  `
	decision, err := parseRoutingResponse(text, validStages)
	require.NoError(t, err)
	assert.Equal(t, protocol.StageAnalyze, decision.TargetStage)
}
