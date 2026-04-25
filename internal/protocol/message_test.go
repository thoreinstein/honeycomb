package protocol

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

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

func TestControlNewsgroup(t *testing.T) {
	assert.Equal(t, "honeycomb.myapp.control", ControlNewsgroup("myapp"))
}

func TestStageControl_IsValid(t *testing.T) {
	// StageControl must round-trip through the validation table so
	// FormatArticle / ParseArticle can emit and parse daemon-control
	// articles without tripping the unknown-stage guard.
	_, ok := validStages[string(StageControl)]
	assert.True(t, ok, "StageControl must be a recognised stage")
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

func TestParseCategoriesFromBody(t *testing.T) {
	tests := []struct {
		name string
		body string
		want []string
	}{
		{"no line", "just text", nil},
		{"empty body", "", nil},
		{"verdict only", "VERDICT: FAIL", nil},
		{"empty categories value", "VERDICT: FAIL\nCATEGORIES: ", nil},
		{"single token", "VERDICT: FAIL\nCATEGORIES: verdict_inconsistent", []string{"verdict_inconsistent"}},
		{"multiple tokens", "VERDICT: FAIL\nCATEGORIES: dimensions_missing, lacks_specificity, superficial_review", []string{"dimensions_missing", "lacks_specificity", "superficial_review"}},
		{"extra whitespace", "CATEGORIES:   dimensions_missing ,  superficial_review  ", []string{"dimensions_missing", "superficial_review"}},
		{"case insensitive prefix", "categories: verdict_inconsistent", []string{"verdict_inconsistent"}},
		{"mixed-case prefix", "Categories: Verdict_Inconsistent", []string{"verdict_inconsistent"}},
		{"mid-line is not a prefix", "see CATEGORIES: not a real line", nil},
		{"first CATEGORIES wins", "CATEGORIES: a\nCATEGORIES: b", []string{"a"}},
		{"only commas", "CATEGORIES: , , ,", nil},
		{"surrounded by preamble and body", "## Deficiencies\nVERDICT: FAIL\nCATEGORIES: flags_unaddressed\n\nmore text", []string{"flags_unaddressed"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, ParseCategoriesFromBody(tt.body))
		})
	}
}

func TestParseKnowledgeTypeFromBody(t *testing.T) {
	tests := []struct {
		name string
		body string
		want string
	}{
		{"no line", "just text", ""},
		{"empty body", "", ""},
		{"empty value", "KNOWLEDGE_TYPE: ", ""},
		{"pattern canonical", "KNOWLEDGE_TYPE: Pattern", KnowledgeTypePattern},
		{"trap canonical", "KNOWLEDGE_TYPE: Trap", KnowledgeTypeTrap},
		{"architectural truth canonical", "KNOWLEDGE_TYPE: ArchitecturalTruth", KnowledgeTypeArchitecturalTruth},
		{"pattern lowercase canonicalizes", "KNOWLEDGE_TYPE: pattern", KnowledgeTypePattern},
		{"pattern upper canonicalizes", "KNOWLEDGE_TYPE: PATTERN", KnowledgeTypePattern},
		{"architectural truth any case canonicalizes", "KNOWLEDGE_TYPE: architecturaltruth", KnowledgeTypeArchitecturalTruth},
		{"case insensitive prefix", "knowledge_type: Pattern", KnowledgeTypePattern},
		{"mixed-case prefix", "Knowledge_Type: Trap", KnowledgeTypeTrap},
		{"leading whitespace on line", "   KNOWLEDGE_TYPE: Pattern", KnowledgeTypePattern},
		{"trailing whitespace on value", "KNOWLEDGE_TYPE: Pattern   ", KnowledgeTypePattern},
		{"mid-line is not a prefix", "see KNOWLEDGE_TYPE: Pattern in context", ""},
		{"first KNOWLEDGE_TYPE wins on multi-article body", "KNOWLEDGE_TYPE: Pattern\n...\n---\nKNOWLEDGE_TYPE: Trap", KnowledgeTypePattern},
		{"unknown value rejected", "KNOWLEDGE_TYPE: Insight", ""},
		{"surrounded by preamble and body", "## Compound output\nKNOWLEDGE_TYPE: Trap\n\n### Trap: Resolver Starvation\nbody text", KnowledgeTypeTrap},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, ParseKnowledgeTypeFromBody(tt.body))
		})
	}
}

func TestParseStageKind(t *testing.T) {
	tests := []struct {
		name    string
		input   string
		want    StageKind
		wantErr bool
	}{
		{"empty defaults to agent", "", StageKindAgent, false},
		{"agent literal", "agent", StageKindAgent, false},
		{"observation literal", "observation", StageKindObservation, false},
		{"upper case", "OBSERVATION", StageKindObservation, false},
		{"surrounding whitespace", "  agent  ", StageKindAgent, false},
		{"unknown value rejected", "observe", "", true},
		{"typo rejected", "agnet", "", true},
		{"whitespace only treated as empty (defaults to agent)", "   ", StageKindAgent, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ParseStageKind(tt.input)
			if tt.wantErr {
				assert.Error(t, err)
				return
			}
			assert.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestStageKind_IsObservation(t *testing.T) {
	assert.False(t, StageKindAgent.IsObservation())
	assert.True(t, StageKindObservation.IsObservation())
	// An unset / unknown value must not be treated as observation — the
	// broker uses IsObservation to decide whether to skip the dispatch
	// process, and a fall-through has to mean "treat as agent".
	assert.False(t, StageKind("").IsObservation())
	assert.False(t, StageKind("garbage").IsObservation())
}

func TestParseObservationEvent(t *testing.T) {
	tests := []struct {
		name    string
		input   string
		want    ObservationEvent
		wantErr bool
	}{
		{"empty stays empty", "", "", false},
		{"whitespace only stays empty", "  \t  ", "", false},
		{"pr_opened literal", "pr_opened", ObservationEventPROpened, false},
		{"pr_merged literal", "pr_merged", ObservationEventPRMerged, false},
		{"pr_closed literal", "pr_closed", ObservationEventPRClosed, false},
		{"pr_reopened literal", "pr_reopened", ObservationEventPRReopened, false},
		{"pr_commented literal", "pr_commented", ObservationEventPRCommented, false},
		{"pr_reviewed literal", "pr_reviewed", ObservationEventPRReviewed, false},
		{"pr_status_check literal", "pr_status_check", ObservationEventPRStatusCheck, false},
		{"run_complete literal", "run_complete", ObservationEventRunComplete, false},
		{"upper-case allowed", "PR_MERGED", ObservationEventPRMerged, false},
		{"surrounding whitespace allowed", "  pr_opened  ", ObservationEventPROpened, false},
		// Common typos / paraphrases must NOT silently fall through —
		// the broker's advancement path keys on the exact event name,
		// so a wrong spelling would mean the stage waits forever.
		{"pr_open is rejected", "pr_open", "", true},
		{"merged is rejected", "merged", "", true},
		{"runs_complete is rejected", "runs_complete", "", true},
		{"empty stage_started is rejected", "stage_started", "", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ParseObservationEvent(tt.input)
			if tt.wantErr {
				assert.Error(t, err)
				return
			}
			assert.NoError(t, err)
			assert.Equal(t, tt.want, got)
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
