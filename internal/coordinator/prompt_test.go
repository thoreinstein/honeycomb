package coordinator

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/theappiary/honeycomb/internal/protocol"
)

func TestDefaultPromptTemplate_NotEmpty(t *testing.T) {
	tmpl := DefaultPromptTemplate()
	assert.NotEmpty(t, tmpl)
	assert.Contains(t, tmpl, "target_stage")
}

func TestRenderPrompt(t *testing.T) {
	tmpl := DefaultPromptTemplate()
	data := PromptData{
		TaskID:      "run-abc",
		TicketID:    "ticket-42",
		FailedStage: protocol.StageImplement,
		ExitCode:    1,
		Stages:      []protocol.Stage{protocol.StageRefine, protocol.StageAnalyze, protocol.StageImplement},
		RetryCount:  0,
	}

	rendered, err := RenderPrompt(tmpl, data)
	require.NoError(t, err)
	assert.Contains(t, rendered, "implement")
	assert.Contains(t, rendered, "refine")
	assert.Contains(t, rendered, "analyze")
	assert.Contains(t, rendered, "run-abc")
	assert.Contains(t, rendered, "ticket-42")
}

func TestRenderPrompt_InvalidTemplate(t *testing.T) {
	_, err := RenderPrompt("{{.Invalid", PromptData{})
	assert.Error(t, err)
}

func TestLoadPrompt_EmptyPath(t *testing.T) {
	tmpl, err := LoadPrompt("")
	require.NoError(t, err)
	assert.NotEmpty(t, tmpl)
}

func TestLoadPrompt_CustomPath(t *testing.T) {
	custom := "Custom prompt: {{.FailedStage}}"
	path := filepath.Join(t.TempDir(), "custom.prompt")
	require.NoError(t, os.WriteFile(path, []byte(custom), 0600))

	tmpl, err := LoadPrompt(path)
	require.NoError(t, err)
	assert.Equal(t, custom, tmpl)
}

func TestLoadPrompt_MissingFile(t *testing.T) {
	_, err := LoadPrompt("/nonexistent/path.prompt")
	assert.Error(t, err)
}
