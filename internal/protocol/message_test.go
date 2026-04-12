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

func TestArticleVerdict(t *testing.T) {
	tests := []struct {
		name string
		body string
		want string
	}{
		{"pass verdict", "VERDICT: PASS\n", "PASS"},
		{"fail verdict", "VERDICT: FAIL\n", "FAIL"},
		{"failed verdict", "VERDICT: FAILED", "FAIL"},
		{"reject verdict", "VERDICT: REJECT", "FAIL"},
		{"rejected verdict", "VERDICT: REJECTED", "FAIL"},
		{"approved verdict", "VERDICT: APPROVED", "PASS"},
		{"case insensitive pass", "verdict: pass", "PASS"},
		{"case insensitive fail", "verdict: fail", "FAIL"},
		{"mixed case", "Verdict: Pass", "PASS"},
		{"empty output", "", ""},
		{"no verdict line", "Just some commentary.", ""},
		{"empty verdict after colon", "VERDICT: ", "FAIL"},
		{"unrecognized verdict", "VERDICT: MAYBE", "FAIL"},
		{"pass with surrounding text", "Some review.\nVERDICT: PASS\nMore text.", "PASS"},
		{"fail with surrounding text", "Some review.\nVERDICT: FAIL\nMore text.", "FAIL"},
		{"conflicting fail then pass", "VERDICT: FAIL\nVERDICT: PASS", "FAIL"},
		{"conflicting pass then fail", "VERDICT: PASS\nVERDICT: FAIL", "FAIL"},
		{"multiple passes", "VERDICT: PASS\nVERDICT: APPROVED", "PASS"},
		{"pass with whitespace", "  VERDICT: PASS  \n", "PASS"},
		{"verdict mid-line ignored", "the VERDICT: FAIL was found", ""},
		{"not a verdict prefix", "NOTAVERDICT: PASS", ""},
		{"malformed markdown bold", "**VERDICT:** FAIL", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a := Article{Body: tt.body}
			assert.Equal(t, tt.want, a.Verdict())
		})
	}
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
