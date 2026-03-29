package engine

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/theappiary/honeycomb/internal/protocol"
)

func linearStages() map[protocol.Stage]StageConfig {
	return map[protocol.Stage]StageConfig{
		"refine":    {OnSuccess: []protocol.Stage{"analyze"}},
		"analyze":   {OnSuccess: []protocol.Stage{"implement"}},
		"implement": {OnSuccess: []protocol.Stage{"review"}},
		"review":    {OnSuccess: []protocol.Stage{"compound"}},
		"compound":  {},
	}
}

func TestValidateDAG_LinearValid(t *testing.T) {
	err := validateDAG("refine", linearStages())
	assert.NoError(t, err)
}

func TestValidateDAG_FanOutRejected(t *testing.T) {
	stages := map[protocol.Stage]StageConfig{
		"start": {OnSuccess: []protocol.Stage{"left", "right"}},
		"left":  {OnSuccess: []protocol.Stage{"merge"}},
		"right": {OnSuccess: []protocol.Stage{"merge"}},
		"merge": {},
	}
	err := validateDAG("start", stages)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "fan-out")
}

func TestValidateDAG_WithFailureEdges(t *testing.T) {
	stages := map[protocol.Stage]StageConfig{
		"refine":    {OnSuccess: []protocol.Stage{"analyze"}, OnFailure: []protocol.Stage{"refine"}},
		"analyze":   {OnSuccess: []protocol.Stage{"implement"}},
		"implement": {},
	}
	err := validateDAG("refine", stages)
	assert.NoError(t, err)
}

func TestValidateDAG_WithRoutingEdges(t *testing.T) {
	stages := map[protocol.Stage]StageConfig{
		"refine": {
			OnSuccess: []protocol.Stage{"analyze"},
			Routing: []RoutingRule{
				{Condition: "needs-rework", Target: "refine", Reason: "rework"},
			},
		},
		"analyze": {},
	}
	err := validateDAG("refine", stages)
	assert.NoError(t, err)
}

func TestValidateDAG_CycleDetected(t *testing.T) {
	stages := map[protocol.Stage]StageConfig{
		"a": {OnSuccess: []protocol.Stage{"b"}},
		"b": {OnSuccess: []protocol.Stage{"c"}},
		"c": {OnSuccess: []protocol.Stage{"a"}},
	}
	err := validateDAG("a", stages)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "cycle")
}

func TestValidateDAG_SelfCycle(t *testing.T) {
	stages := map[protocol.Stage]StageConfig{
		"a": {OnSuccess: []protocol.Stage{"a"}},
	}
	err := validateDAG("a", stages)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "cycle")
}

func TestValidateDAG_UnreachableStages(t *testing.T) {
	stages := map[protocol.Stage]StageConfig{
		"a":      {OnSuccess: []protocol.Stage{"b"}},
		"b":      {},
		"orphan": {},
	}
	err := validateDAG("a", stages)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "unreachable")
}

func TestValidateDAG_MissingEntry(t *testing.T) {
	stages := map[protocol.Stage]StageConfig{
		"a": {},
	}
	err := validateDAG("missing", stages)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "entry stage")
}

func TestValidateDAG_DanglingOnSuccess(t *testing.T) {
	stages := map[protocol.Stage]StageConfig{
		"a": {OnSuccess: []protocol.Stage{"nonexistent"}},
	}
	err := validateDAG("a", stages)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "undefined stage")
}

func TestValidateDAG_DanglingOnFailure(t *testing.T) {
	stages := map[protocol.Stage]StageConfig{
		"a": {OnFailure: []protocol.Stage{"nonexistent"}},
	}
	err := validateDAG("a", stages)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "undefined stage")
}

func TestValidateDAG_DanglingRouting(t *testing.T) {
	stages := map[protocol.Stage]StageConfig{
		"a": {
			Routing: []RoutingRule{
				{Condition: "x", Target: "nonexistent"},
			},
		},
	}
	err := validateDAG("a", stages)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "undefined stage")
}

func TestValidateDAG_NoTerminalStage(t *testing.T) {
	stages := map[protocol.Stage]StageConfig{
		"a": {OnSuccess: []protocol.Stage{"b"}},
		"b": {OnSuccess: []protocol.Stage{"a"}},
	}
	err := validateDAG("a", stages)
	require.Error(t, err)
	// Could be cycle or no terminal — both are valid errors for this input.
}

func TestValidateStageName(t *testing.T) {
	tests := []struct {
		name  string
		input string
		valid bool
	}{
		{"single char", "a", true},
		{"refine", "refine", true},
		{"hyphenated", "my-stage", true},
		{"with digit", "stage1", true},
		{"max length 50", strings.Repeat("a", 50), true},
		{"empty", "", false},
		{"uppercase", "Refine", false},
		{"starts with digit", "1stage", false},
		{"underscore", "my_stage", false},
		{"space", "my stage", false},
		{"too long 51", strings.Repeat("a", 51), false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateStageName(tt.input)
			if tt.valid {
				assert.NoError(t, err, "expected %q to be valid", tt.input)
			} else {
				assert.Error(t, err, "expected %q to be invalid", tt.input)
			}
		})
	}
}

func TestTopoSort_Linear(t *testing.T) {
	order, err := topoSort("refine", linearStages())
	require.NoError(t, err)
	assert.Equal(t, []protocol.Stage{"refine", "analyze", "implement", "review", "compound"}, order)
}

func TestTopoSort_Branching(t *testing.T) {
	stages := map[protocol.Stage]StageConfig{
		"start": {OnSuccess: []protocol.Stage{"left", "right"}},
		"left":  {OnSuccess: []protocol.Stage{"merge"}},
		"right": {OnSuccess: []protocol.Stage{"merge"}},
		"merge": {},
	}
	order, err := topoSort("start", stages)
	require.NoError(t, err)
	// start must be first, merge must be last, left and right in alpha order between.
	assert.Equal(t, protocol.Stage("start"), order[0])
	assert.Equal(t, protocol.Stage("merge"), order[len(order)-1])
	assert.Equal(t, []protocol.Stage{"start", "left", "right", "merge"}, order)
}

func TestTopoSort_IncludesFailureOnlyStages(t *testing.T) {
	stages := map[protocol.Stage]StageConfig{
		"build":   {OnSuccess: []protocol.Stage{"test"}},
		"test":    {OnFailure: []protocol.Stage{"recover"}},
		"recover": {}, // only reachable via on_failure
	}
	order, err := topoSort("build", stages)
	require.NoError(t, err)
	// build, test from happy path; recover appended as failure-only stage.
	assert.Equal(t, []protocol.Stage{"build", "test", "recover"}, order)
}

func TestTopoSort_SingleStage(t *testing.T) {
	stages := map[protocol.Stage]StageConfig{
		"only": {},
	}
	order, err := topoSort("only", stages)
	require.NoError(t, err)
	assert.Equal(t, []protocol.Stage{"only"}, order)
}

func TestTopoSort_Cycle(t *testing.T) {
	stages := map[protocol.Stage]StageConfig{
		"a": {OnSuccess: []protocol.Stage{"b"}},
		"b": {OnSuccess: []protocol.Stage{"a"}},
	}
	_, err := topoSort("a", stages)
	require.Error(t, err)
}
