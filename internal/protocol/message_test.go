package protocol

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestSignalConstants(t *testing.T) {
	signals := []Signal{
		SignalStageStarted,
		SignalStageComplete,
		SignalStageFailed,
		SignalStageRetry,
		SignalRouteDecision,
	}
	for _, s := range signals {
		assert.NotEmpty(t, string(s))
	}
}

func TestStageConstants(t *testing.T) {
	stages := []Stage{
		StageRefine,
		StageAnalyze,
		StageImplement,
		StageReview,
		StageCompound,
	}
	for _, s := range stages {
		assert.NotEmpty(t, string(s))
	}
}

func TestStatusConstants(t *testing.T) {
	assert.Equal(t, Status("complete"), StatusComplete)
	assert.Equal(t, Status("failed"), StatusFailed)
}

func TestNewsgroup(t *testing.T) {
	tests := []struct {
		name  string
		repo  string
		stage Stage
		want  string
	}{
		{"refine", "myapp", StageRefine, "honeycomb.myapp.pipeline.refine"},
		{"compound", "myapp", StageCompound, "honeycomb.myapp.pipeline.compound"},
		{"different repo", "api-server", StageReview, "honeycomb.api-server.pipeline.review"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, Newsgroup(tt.repo, tt.stage))
		})
	}
}

func TestKnowledgeNewsgroup(t *testing.T) {
	assert.Equal(t, "honeycomb.myapp.knowledge", KnowledgeNewsgroup("myapp"))
}

func TestNewMessageID(t *testing.T) {
	id := NewMessageID()
	assert.True(t, strings.HasPrefix(id, "<"))
	assert.True(t, strings.HasSuffix(id, "@honeycomb.local>"))
	id2 := NewMessageID()
	assert.NotEqual(t, id, id2)
}

func TestSanitize(t *testing.T) {
	tests := []struct {
		name  string
		input string
		want  string
	}{
		{"clean string", "hello", "hello"},
		{"strips CR", "hel\rlo", "hello"},
		{"strips LF", "hel\nlo", "hello"},
		{"strips CRLF", "hel\r\nlo", "hello"},
		{"empty string", "", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, sanitize(tt.input))
		})
	}
}
