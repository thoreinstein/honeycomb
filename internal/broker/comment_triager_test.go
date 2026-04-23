package broker

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDeferTriager_AlwaysDefers(t *testing.T) {
	tr := &DeferTriager{Labels: []string{"followup"}}
	got, err := tr.Triage(t.Context(), TriageRequest{
		PRNumber:    42,
		CommentPath: "pkg/foo.go",
		CommentLine: 10,
	})
	require.NoError(t, err)
	assert.Equal(t, TriageDefer, got.Action)
	assert.Contains(t, got.DeferTitle, "PR #42")
	assert.Contains(t, got.DeferTitle, "pkg/foo.go:10")
	assert.ElementsMatch(t, []string{"followup"}, got.DeferLabels)
	assert.NotEmpty(t, got.ReplyBody)
}

func TestDeferTriager_NoAnchor(t *testing.T) {
	tr := &DeferTriager{}
	got, err := tr.Triage(t.Context(), TriageRequest{PRNumber: 7})
	require.NoError(t, err)
	assert.Contains(t, got.DeferTitle, "PR #7")
}

// TestDeferTriager_PathWithoutLine pins the Copilot nit on the title
// format: file-level review comments carry a CommentPath but no line
// number (CommentLine == 0). Rendering "pkg/foo.go:0" reads as a bug
// in the follow-up ticket title; the format must drop the suffix
// entirely when line is zero so the title stays clean.
func TestDeferTriager_PathWithoutLine(t *testing.T) {
	tr := &DeferTriager{}
	got, err := tr.Triage(t.Context(), TriageRequest{
		PRNumber:    42,
		CommentPath: "pkg/foo.go",
		// CommentLine intentionally zero — the file-level review case.
	})
	require.NoError(t, err)
	assert.Contains(t, got.DeferTitle, "pkg/foo.go",
		"file-level comments must still include the path in the title")
	assert.NotContains(t, got.DeferTitle, ":0",
		"zero line number must not leak into the title as `path:0`")
}

// TestDeferTriager_WhitespaceCommentPath pins the Copilot nit on the
// whitespace normalisation: a CommentPath that's just spaces or tabs
// must be treated as no anchor at all, not as an anchor with
// invisible content. Pre-fix the switch keyed on `!= ""` so a
// whitespace-only path slipped through and produced a title ending
// in stray spaces.
func TestDeferTriager_WhitespaceCommentPath(t *testing.T) {
	tr := &DeferTriager{}
	got, err := tr.Triage(t.Context(), TriageRequest{
		PRNumber:    42,
		CommentPath: "   ",
		CommentLine: 0,
	})
	require.NoError(t, err)
	assert.Contains(t, got.DeferTitle, "PR #42 review feedback",
		"whitespace-only CommentPath must fall through to the no-anchor title shape")
	assert.NotContains(t, got.DeferTitle, "comment at",
		"whitespace-only path must not produce a dangling `comment at   ` anchor")
}

func TestTriageJSONParser_Apply(t *testing.T) {
	raw := `{
		"action": "APPLY",
		"reason": "fix typo",
		"fix_prompt": "Rename Configurtion to Configuration",
		"reply_body": ""
	}`
	got, err := TriageJSONParser(raw)
	require.NoError(t, err)
	assert.Equal(t, TriageApply, got.Action)
	assert.Contains(t, got.FixPrompt, "Rename")
}

func TestTriageJSONParser_ReplyRequiresBody(t *testing.T) {
	raw := `{"action":"REPLY","reply_body":""}`
	_, err := TriageJSONParser(raw)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "REPLY")
}

func TestTriageJSONParser_DeferRequiresTitleAndBody(t *testing.T) {
	_, err := TriageJSONParser(`{"action":"DEFER","defer_title":"x"}`)
	require.Error(t, err)

	_, err = TriageJSONParser(`{"action":"DEFER","reply_body":"hi"}`)
	require.Error(t, err)

	got, err := TriageJSONParser(`{"action":"DEFER","defer_title":"x","reply_body":"hi"}`)
	require.NoError(t, err)
	assert.Equal(t, TriageDefer, got.Action)
}

func TestTriageJSONParser_StripsFences(t *testing.T) {
	raw := "```json\n{\"action\":\"REPLY\",\"reply_body\":\"ok\"}\n```"
	got, err := TriageJSONParser(raw)
	require.NoError(t, err)
	assert.Equal(t, TriageReply, got.Action)
}

func TestTriageJSONParser_HandlesTrailingCommentary(t *testing.T) {
	raw := `{"action":"REPLY","reply_body":"ok"}

Note: some trailing commentary the LLM decided to add.`
	got, err := TriageJSONParser(raw)
	require.NoError(t, err)
	assert.Equal(t, TriageReply, got.Action)
}

func TestTriageJSONParser_UnknownAction(t *testing.T) {
	_, err := TriageJSONParser(`{"action":"bogus","reply_body":"x"}`)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "unknown action")
}

func TestTriageJSONParser_EmptyResponse(t *testing.T) {
	_, err := TriageJSONParser("  ")
	require.Error(t, err)
}

func TestTriageJSONParser_IgnoresBracesInsideStrings(t *testing.T) {
	// The reply body legitimately contains a `}` character. The
	// brace-matching logic must not cut the JSON off early.
	raw := `{"action":"REPLY","reply_body":"template: func() { return 1 }"}`
	got, err := TriageJSONParser(raw)
	require.NoError(t, err)
	assert.Equal(t, TriageReply, got.Action)
	assert.Contains(t, got.ReplyBody, "return 1")
}
