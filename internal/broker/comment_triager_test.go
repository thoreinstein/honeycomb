package broker

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/firebase/genkit/go/ai"
	"github.com/firebase/genkit/go/genkit"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/theappiary/honeycomb/internal/protocol"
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

func TestTriageJSONParser_Drop(t *testing.T) {
	// DROP is the no-op verdict for non-actionable / informational
	// comments. The parser must accept a payload-free shape — only
	// `action` and `reason` are required. Any other fields the LLM
	// happens to emit (reply_body, fix_prompt, defer_title) must
	// neither be required nor cause a parse error; the dispatch
	// path discards them.
	got, err := TriageJSONParser(`{"action":"DROP","reason":"bot overview comment, no action needed"}`)
	require.NoError(t, err)
	assert.Equal(t, TriageDrop, got.Action)
	assert.Contains(t, got.Reason, "bot overview")
}

func TestTriageJSONParser_DropAllowsButIgnoresExtraFields(t *testing.T) {
	// An LLM that drafts a reply body / fix prompt / defer title on
	// a DROP verdict must not fail the parse — the dispatch path is
	// a no-op that simply ignores the extra fields. Verifying the
	// fields round-trip onto TriageVerdict (rather than being
	// stripped) keeps the parser symmetrical with the other actions
	// and lets a future change route the payload somewhere if needed.
	raw := `{
		"action": "DROP",
		"reason": "LGTM ack",
		"reply_body": "ignored body",
		"fix_prompt": "ignored fix",
		"defer_title": "ignored title"
	}`
	got, err := TriageJSONParser(raw)
	require.NoError(t, err)
	assert.Equal(t, TriageDrop, got.Action)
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

// recordingFallback is a fake Triager that captures each Triage call
// and returns a deterministic verdict. Used in the GenkitTriager tests
// to observe exactly when and why the fallback path fires — a pure
// counter would not tell us which request it was handed, and asserting
// on the underlying DeferTriager's output would conflate the Genkit
// failure mode with DeferTriager behaviour already covered above.
type recordingFallback struct {
	mu       sync.Mutex
	calls    int
	lastReq  TriageRequest
	verdict  TriageVerdict
	errValue error
}

func (r *recordingFallback) Triage(_ context.Context, req TriageRequest) (TriageVerdict, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.triageLocked(req)
}

// triageLocked is the lock-holding decision function shared by
// Triage and TriageBatch. Counts each request as a call so
// assertions on `Calls()` reflect every comment the fallback saw,
// not just the number of batches.
func (r *recordingFallback) triageLocked(req TriageRequest) (TriageVerdict, error) {
	r.calls++
	r.lastReq = req
	if r.errValue != nil {
		return TriageVerdict{}, r.errValue
	}
	if r.verdict.Action == "" {
		return TriageVerdict{
			Action:     TriageDefer,
			Reason:     "recorded fallback",
			DeferTitle: "fallback",
			ReplyBody:  "fallback body",
		}, nil
	}
	return r.verdict, nil
}

// TriageBatch satisfies the Triager interface by routing each
// request through the same per-request fixture as Triage. A non-nil
// errValue on any entry returns immediately so tests modeling LLM
// errors still see the inner triager's batch-level fallback.
func (r *recordingFallback) TriageBatch(_ context.Context, reqs []TriageRequest) ([]TriageVerdict, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]TriageVerdict, 0, len(reqs))
	for _, req := range reqs {
		v, err := r.triageLocked(req)
		if err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, nil
}

func (r *recordingFallback) Calls() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls
}

func (r *recordingFallback) LastRequest() TriageRequest {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.lastReq
}

// newTestTriager wires a GenkitTriager against an in-memory Genkit
// model whose callback is the supplied responder. Mirrors the pattern
// in internal/coordinator/genkit_chatter_test.go — each test declares
// exactly the LLM response (or error) it needs. The triager points at
// `promptPath` so tests can exercise both the on-disk override and
// the embedded fallback by passing "" for the latter.
func newTestTriager(t *testing.T, promptPath string, fallback Triager, responder func(*ai.ModelRequest) (*ai.ModelResponse, error)) *GenkitTriager {
	t.Helper()
	const modelName = "test/triager"
	g := genkit.Init(context.Background())
	genkit.DefineModel(g, modelName, &ai.ModelOptions{
		Label:    "test triager",
		Supports: &ai.ModelSupports{SystemRole: true},
	}, func(_ context.Context, req *ai.ModelRequest, _ ai.ModelStreamCallback) (*ai.ModelResponse, error) {
		resp, err := responder(req)
		if err != nil {
			return nil, err
		}
		if resp.FinishReason == "" {
			resp.FinishReason = ai.FinishReasonStop
		}
		resp.Request = req
		return resp, nil
	})
	return &GenkitTriager{
		Genkit:     g,
		Model:      modelName,
		Timeout:    2 * time.Second,
		PromptPath: promptPath,
		Fallback:   fallback,
	}
}

// triagerTextResponse is a convenience for tests that want the model
// to return a single text part. Mirrors textResponse() in the
// coordinator tests but is local to the broker package so the two
// test suites stay independent.
func triagerTextResponse(text string) *ai.ModelResponse {
	return &ai.ModelResponse{
		Message: &ai.Message{
			Role:    ai.RoleModel,
			Content: []*ai.Part{ai.NewTextPart(text)},
		},
	}
}

func TestGenkitTriager_Apply_VerdictFromLLM(t *testing.T) {
	fallback := &recordingFallback{}
	tr := newTestTriager(t, "", fallback, func(_ *ai.ModelRequest) (*ai.ModelResponse, error) {
		return triagerTextResponse(`{
			"action": "APPLY",
			"reason": "typo",
			"fix_prompt": "Rename Configurtion to Configuration in foo.go"
		}`), nil
	})
	got, err := tr.Triage(t.Context(), TriageRequest{
		RunID:       "run-1",
		TicketID:    "t-42",
		PRNumber:    7,
		CommentBody: "Fix the typo `Configurtion`.",
	})
	require.NoError(t, err)
	assert.Equal(t, TriageApply, got.Action)
	assert.Contains(t, got.FixPrompt, "Configuration")
	assert.Equal(t, 0, fallback.Calls(), "fallback must not fire when LLM returns valid JSON")
}

func TestGenkitTriager_Reply_VerdictFromLLM(t *testing.T) {
	fallback := &recordingFallback{}
	tr := newTestTriager(t, "", fallback, func(_ *ai.ModelRequest) (*ai.ModelResponse, error) {
		return triagerTextResponse(`{"action":"REPLY","reply_body":"The design uses X because of Y.","reason":"context question"}`), nil
	})
	got, err := tr.Triage(t.Context(), TriageRequest{PRNumber: 1, CommentBody: "Why X?"})
	require.NoError(t, err)
	assert.Equal(t, TriageReply, got.Action)
	assert.Contains(t, got.ReplyBody, "design uses X")
	assert.Equal(t, 0, fallback.Calls())
}

func TestGenkitTriager_Defer_VerdictFromLLM(t *testing.T) {
	fallback := &recordingFallback{}
	tr := newTestTriager(t, "", fallback, func(_ *ai.ModelRequest) (*ai.ModelResponse, error) {
		return triagerTextResponse(`{
			"action":"DEFER",
			"defer_title":"Revisit cache invalidation",
			"defer_labels":["followup","performance"],
			"reply_body":"Tracking this as a follow-up.",
			"reason":"out of scope"
		}`), nil
	})
	got, err := tr.Triage(t.Context(), TriageRequest{PRNumber: 2})
	require.NoError(t, err)
	assert.Equal(t, TriageDefer, got.Action)
	assert.Equal(t, "Revisit cache invalidation", got.DeferTitle)
	assert.ElementsMatch(t, []string{"followup", "performance"}, got.DeferLabels)
	assert.Equal(t, 0, fallback.Calls())
}

func TestGenkitTriager_FallsBackOnLLMError(t *testing.T) {
	fallback := &recordingFallback{}
	tr := newTestTriager(t, "", fallback, func(_ *ai.ModelRequest) (*ai.ModelResponse, error) {
		return nil, errors.New("upstream 503")
	})
	got, err := tr.Triage(t.Context(), TriageRequest{
		RunID:    "run-x",
		TicketID: "t-1",
		PRNumber: 9,
	})
	require.NoError(t, err, "fallback wrapper swallows the LLM error")
	assert.Equal(t, TriageDefer, got.Action, "recordingFallback default is DEFER")
	require.Equal(t, 1, fallback.Calls(), "LLM failure must delegate to the fallback exactly once")
	assert.Equal(t, "run-x", fallback.LastRequest().RunID,
		"fallback must receive the same TriageRequest so downstream dedup still applies")
}

func TestGenkitTriager_FallsBackOnInvalidJSON(t *testing.T) {
	fallback := &recordingFallback{}
	tr := newTestTriager(t, "", fallback, func(_ *ai.ModelRequest) (*ai.ModelResponse, error) {
		return triagerTextResponse("this is not json at all"), nil
	})
	got, err := tr.Triage(t.Context(), TriageRequest{PRNumber: 3})
	require.NoError(t, err, "parse failure must not bubble — fallback handles it")
	assert.Equal(t, TriageDefer, got.Action)
	assert.Equal(t, 1, fallback.Calls())
}

func TestGenkitTriager_FallsBackOnMalformedVerdict(t *testing.T) {
	// APPLY with no fix_prompt is rejected by TriageJSONParser because
	// the executor would have nothing to do — the fallback must fire
	// so the comment is at least deferred rather than silently dropped.
	fallback := &recordingFallback{}
	tr := newTestTriager(t, "", fallback, func(_ *ai.ModelRequest) (*ai.ModelResponse, error) {
		return triagerTextResponse(`{"action":"APPLY","reason":"missing prompt"}`), nil
	})
	got, err := tr.Triage(t.Context(), TriageRequest{PRNumber: 4})
	require.NoError(t, err)
	assert.Equal(t, TriageDefer, got.Action)
	assert.Equal(t, 1, fallback.Calls())
}

func TestGenkitTriager_FallsBackOnTemplateError(t *testing.T) {
	// A syntactically invalid template on disk must not kill the
	// triager — the fallback has to pick it up so the pipeline keeps
	// draining events until the operator fixes their prompt file.
	dir := t.TempDir()
	promptPath := filepath.Join(dir, "pr-comment.md")
	require.NoError(t, os.WriteFile(promptPath, []byte("broken {{ template"), 0o600))

	fallback := &recordingFallback{}
	tr := newTestTriager(t, promptPath, fallback, func(_ *ai.ModelRequest) (*ai.ModelResponse, error) {
		t.Fatal("model must not be called when prompt parsing fails")
		return nil, nil
	})
	got, err := tr.Triage(t.Context(), TriageRequest{PRNumber: 5})
	require.NoError(t, err)
	assert.Equal(t, TriageDefer, got.Action)
	assert.Equal(t, 1, fallback.Calls())
}

func TestGenkitTriager_PromptOverrideOnDiskUsed(t *testing.T) {
	dir := t.TempDir()
	promptPath := filepath.Join(dir, "pr-comment.md")
	const sentinel = "## Overridden prompt content — SENTINEL_ABC_123"
	require.NoError(t, os.WriteFile(promptPath, []byte(sentinel+"\n"), 0o600))

	var captured atomic.Value
	fallback := &recordingFallback{}
	tr := newTestTriager(t, promptPath, fallback, func(req *ai.ModelRequest) (*ai.ModelResponse, error) {
		// Snapshot the rendered prompt so the assertion runs after Triage returns.
		var buf strings.Builder
		for _, m := range req.Messages {
			for _, p := range m.Content {
				if p.IsText() {
					buf.WriteString(p.Text)
				}
			}
		}
		captured.Store(buf.String())
		return triagerTextResponse(`{"action":"REPLY","reply_body":"ok"}`), nil
	})
	_, err := tr.Triage(t.Context(), TriageRequest{PRNumber: 6, CommentBody: "thoughts?"})
	require.NoError(t, err)
	got, _ := captured.Load().(string)
	assert.Contains(t, got, sentinel,
		"the override file content must be present in the rendered prompt")
}

func TestGenkitTriager_MissingOverrideFallsBackToEmbedded(t *testing.T) {
	// Pointing at a non-existent path must transparently fall back to
	// the embedded default — the same posture as engine.resolvePrompt,
	// so operators can delete their override file and keep running
	// without a reboot.
	nonExistent := filepath.Join(t.TempDir(), "does-not-exist.md")
	fallback := &recordingFallback{}
	var captured atomic.Value
	tr := newTestTriager(t, nonExistent, fallback, func(req *ai.ModelRequest) (*ai.ModelResponse, error) {
		var buf strings.Builder
		for _, m := range req.Messages {
			for _, p := range m.Content {
				if p.IsText() {
					buf.WriteString(p.Text)
				}
			}
		}
		captured.Store(buf.String())
		return triagerTextResponse(`{"action":"REPLY","reply_body":"ok"}`), nil
	})
	_, err := tr.Triage(t.Context(), TriageRequest{PRNumber: 7})
	require.NoError(t, err)
	got, _ := captured.Load().(string)
	// The embedded default starts with "# PR Comment Triage" — anchor
	// on that marker to detect the embedded content without coupling
	// the test to the exact wording of the guidelines below it.
	assert.Contains(t, got, "# PR Comment Triage",
		"missing override must fall back to the embedded default prompt")
	assert.Equal(t, 0, fallback.Calls())
}

func TestGenkitTriager_AppendsRequestContext(t *testing.T) {
	// The deterministic context block is built in Go (not the prompt
	// template) so an operator override that forgets template
	// directives still gets the request data. This test pins that
	// invariant: every field the LLM needs must appear in the rendered
	// prompt for a fully-populated request.
	var captured atomic.Value
	tr := newTestTriager(t, "", nil, func(req *ai.ModelRequest) (*ai.ModelResponse, error) {
		var buf strings.Builder
		for _, m := range req.Messages {
			for _, p := range m.Content {
				if p.IsText() {
					buf.WriteString(p.Text)
				}
			}
		}
		captured.Store(buf.String())
		return triagerTextResponse(`{"action":"REPLY","reply_body":"ok"}`), nil
	})
	_, err := tr.Triage(t.Context(), TriageRequest{
		RunID:         "run-ctx",
		TicketID:      "t-ctx",
		PRNumber:      42,
		CommentAuthor: "daisy",
		CommentBody:   "look at `internal/foo.go` please",
		CommentPath:   "internal/foo.go",
		CommentLine:   10,
		Branch:        "feature/x",
		Articles: []protocol.Article{
			{
				Stage:   protocol.StageImplement,
				Subject: "Implement phase 2",
				From:    "implement@honeycomb.local",
				Body:    "The fix lives in parseFoo().",
			},
		},
	})
	require.NoError(t, err)
	got, _ := captured.Load().(string)
	assert.Contains(t, got, "run-ctx", "run id must reach the prompt")
	assert.Contains(t, got, "t-ctx", "ticket id must reach the prompt")
	assert.Contains(t, got, "PR #42", "PR number must reach the prompt")
	assert.Contains(t, got, "daisy", "comment author must reach the prompt")
	assert.Contains(t, got, "internal/foo.go:10", "anchor must include both path and line")
	assert.Contains(t, got, "feature/x", "branch name must reach the prompt")
	assert.Contains(t, got, "look at `internal/foo.go`",
		"comment body must be present verbatim so the LLM can quote it back")
	assert.Contains(t, got, "Implement phase 2",
		"pipeline article subject must appear so the LLM can ground the response")
	assert.Contains(t, got, "The fix lives in parseFoo",
		"pipeline article body must appear so the LLM sees implementation context")
}

func TestGenkitTriager_AppendsRequestContext_NoAnchor(t *testing.T) {
	// A file-level review comment has a path but no line. The context
	// block must drop the `:0` suffix so the prompt reads cleanly —
	// matches the DeferTriager title and deferBodyFromVerdict shapes
	// already covered in the agent tests. Whitespace-only paths must
	// be treated as no anchor at all.
	cases := []struct {
		name         string
		path         string
		line         int
		wantAnchor   bool
		wantContains string
	}{
		{"file-level", "pkg/bar.go", 0, true, "Anchor: `pkg/bar.go`"},
		{"inline", "pkg/bar.go", 17, true, "Anchor: `pkg/bar.go:17`"},
		{"whitespace-only path", "   ", 0, false, ""},
		{"empty path", "", 5, false, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var captured atomic.Value
			tr := newTestTriager(t, "", nil, func(req *ai.ModelRequest) (*ai.ModelResponse, error) {
				var buf strings.Builder
				for _, m := range req.Messages {
					for _, p := range m.Content {
						if p.IsText() {
							buf.WriteString(p.Text)
						}
					}
				}
				captured.Store(buf.String())
				return triagerTextResponse(`{"action":"REPLY","reply_body":"ok"}`), nil
			})
			_, err := tr.Triage(t.Context(), TriageRequest{
				PRNumber:    1,
				CommentPath: tc.path,
				CommentLine: tc.line,
			})
			require.NoError(t, err)
			got, _ := captured.Load().(string)
			if tc.wantAnchor {
				assert.Contains(t, got, tc.wantContains)
				assert.NotContains(t, got, ":0`",
					"zero line number must not render as `path:0`")
			} else {
				assert.NotContains(t, got, "Anchor:",
					"no-anchor requests must not render an Anchor line")
			}
		})
	}
}

func TestGenkitTriager_FallsBackWhenGenkitNil(t *testing.T) {
	// A misconfigured triager (no Genkit instance) must still produce
	// a verdict via the fallback rather than erroring out the agent.
	fallback := &recordingFallback{}
	tr := &GenkitTriager{
		Genkit:   nil,
		Model:    "irrelevant",
		Fallback: fallback,
	}
	got, err := tr.Triage(t.Context(), TriageRequest{PRNumber: 99})
	require.NoError(t, err)
	assert.Equal(t, TriageDefer, got.Action)
	assert.Equal(t, 1, fallback.Calls())
}

func TestGenkitTriager_FallsBackWhenModelEmpty(t *testing.T) {
	// Same posture for a missing model name — the triager should not
	// crash the dispatch loop, just delegate to the conservative
	// fallback and let the operator fix the config.
	fallback := &recordingFallback{}
	tr := &GenkitTriager{
		Genkit:   genkit.Init(context.Background()),
		Model:    "   ",
		Fallback: fallback,
	}
	got, err := tr.Triage(t.Context(), TriageRequest{PRNumber: 100})
	require.NoError(t, err)
	assert.Equal(t, TriageDefer, got.Action)
	assert.Equal(t, 1, fallback.Calls())
}

// stubTriager is a minimal Triager test double used by the
// DisableApplyTriager suite. It returns a preconfigured verdict and
// error so each test can exercise a specific APPLY/REPLY/DEFER/
// error path without pulling in the full Genkit fake model.
type stubTriager struct {
	verdict TriageVerdict
	err     error
	calls   int
}

func (s *stubTriager) Triage(_ context.Context, _ TriageRequest) (TriageVerdict, error) {
	s.calls++
	if s.err != nil {
		return TriageVerdict{}, s.err
	}
	return s.verdict, nil
}

// TriageBatch satisfies the Triager interface by returning the
// configured verdict for every request in the batch. Increments
// calls once per request so the existing single-comment assertions
// (asserting calls==1) keep their meaning when the surrounding
// agent issues a one-element batch.
func (s *stubTriager) TriageBatch(_ context.Context, reqs []TriageRequest) ([]TriageVerdict, error) {
	if s.err != nil {
		s.calls += len(reqs)
		return nil, s.err
	}
	out := make([]TriageVerdict, 0, len(reqs))
	for range reqs {
		s.calls++
		out = append(out, s.verdict)
	}
	return out, nil
}

func TestDisableApplyTriager_ClampsApplyToDeferWithDefaults(t *testing.T) {
	// This is the core regression fix: an LLM-proposed APPLY must
	// never reach the agent's dispatch path while the code-fixer is
	// a placeholder, because a failed Fix() leaves the event un-
	// processed and the same comment retries on every poller tick.
	// A demoted DEFER verdict must (a) satisfy handleDefer's
	// non-empty title/body invariant and (b) preserve the inner
	// Triager's reason so the audit trail survives the demotion.
	inner := &stubTriager{
		verdict: TriageVerdict{
			Action:    TriageApply,
			Reason:    "LLM thinks this is a safe rename",
			FixPrompt: "Rename Configurtion to Configuration",
		},
	}
	tr := &DisableApplyTriager{Inner: inner}
	got, err := tr.Triage(t.Context(), TriageRequest{
		PRNumber:    42,
		CommentPath: "pkg/foo.go",
		CommentLine: 7,
	})
	require.NoError(t, err)
	assert.Equal(t, TriageDefer, got.Action,
		"APPLY must be clamped to DEFER while the code-fixer is a placeholder")
	assert.NotEmpty(t, got.DeferTitle,
		"DEFER invariant: handleDefer errors on empty title, which would re-trigger the retry storm the clamp is preventing")
	assert.NotEmpty(t, got.ReplyBody,
		"DEFER invariant: handleDefer errors on empty reply body")
	assert.Contains(t, got.Reason, "LLM thinks this is a safe rename",
		"inner verdict's reason must survive the demotion so operators can trace the original judgement")
	assert.Contains(t, got.DeferTitle, "PR #42",
		"default anchored title must reference the PR number")
	assert.Contains(t, got.DeferTitle, "pkg/foo.go:7",
		"default anchored title must render the comment anchor cleanly")
	assert.Equal(t, 1, inner.calls, "inner Triager must be called exactly once")
}

func TestDisableApplyTriager_PassesThroughReply(t *testing.T) {
	// REPLY verdicts are safe with the placeholder fixer (the agent
	// only invokes the fixer on APPLY), so the clamp must pass them
	// through unchanged. Any rewrite here would silently suppress
	// legitimate explanatory replies.
	inner := &stubTriager{
		verdict: TriageVerdict{
			Action:    TriageReply,
			Reason:    "explanation requested",
			ReplyBody: "The design uses X because of Y.",
		},
	}
	tr := &DisableApplyTriager{Inner: inner}
	got, err := tr.Triage(t.Context(), TriageRequest{PRNumber: 7})
	require.NoError(t, err)
	assert.Equal(t, TriageReply, got.Action)
	assert.Equal(t, "The design uses X because of Y.", got.ReplyBody)
	assert.Equal(t, "explanation requested", got.Reason,
		"REPLY verdicts must pass through with reason intact — no hidden rewrites")
}

func TestDisableApplyTriager_PassesThroughDefer(t *testing.T) {
	// Similar to REPLY — DEFER verdicts from the inner Triager must
	// pass through untouched, because they're already the shape the
	// clamp produces. Rewriting a valid DEFER would discard the
	// inner Triager's DeferTitle / DeferLabels work.
	inner := &stubTriager{
		verdict: TriageVerdict{
			Action:      TriageDefer,
			DeferTitle:  "Revisit cache invalidation",
			DeferLabels: []string{"performance"},
			ReplyBody:   "Tracking this as a follow-up.",
			Reason:      "out of scope",
		},
	}
	tr := &DisableApplyTriager{Inner: inner}
	got, err := tr.Triage(t.Context(), TriageRequest{PRNumber: 7})
	require.NoError(t, err)
	assert.Equal(t, TriageDefer, got.Action)
	assert.Equal(t, "Revisit cache invalidation", got.DeferTitle,
		"DEFER title from inner Triager must survive unchanged")
	assert.ElementsMatch(t, []string{"performance"}, got.DeferLabels,
		"DEFER labels from inner Triager must survive unchanged")
}

func TestDisableApplyTriager_PreservesInnerReplyBody(t *testing.T) {
	// When the LLM drafts an APPLY verdict with an explanatory
	// ReplyBody, the clamp should preserve it rather than clobbering
	// with the default "automated code-fixer is not enabled" prose.
	// The reviewer still gets to see the LLM's reasoning; the
	// difference is the agent opens a follow-up ticket instead of
	// shelling out to the placeholder fixer.
	inner := &stubTriager{
		verdict: TriageVerdict{
			Action:    TriageApply,
			FixPrompt: "Rename Configurtion to Configuration",
			ReplyBody: "Good catch — I've noted the rename.",
		},
	}
	tr := &DisableApplyTriager{Inner: inner}
	got, err := tr.Triage(t.Context(), TriageRequest{PRNumber: 7})
	require.NoError(t, err)
	assert.Equal(t, TriageDefer, got.Action)
	assert.Equal(t, "Good catch — I've noted the rename.", got.ReplyBody,
		"inner verdict's ReplyBody must be preserved so the reviewer still sees the LLM's response")
}

func TestDisableApplyTriager_UsesCustomDefaults(t *testing.T) {
	// Operators can override the default reply and labels used for
	// demoted verdicts. The custom values must flow through when the
	// inner verdict doesn't provide its own.
	inner := &stubTriager{
		verdict: TriageVerdict{
			Action:    TriageApply,
			FixPrompt: "Rename X",
		},
	}
	tr := &DisableApplyTriager{
		Inner:         inner,
		Reason:        "code-fixer disabled in production config",
		DefaultReply:  "Custom demoted reply text.",
		DefaultLabels: []string{"followup", "apply-demoted"},
	}
	got, err := tr.Triage(t.Context(), TriageRequest{PRNumber: 42})
	require.NoError(t, err)
	assert.Equal(t, TriageDefer, got.Action)
	assert.Equal(t, "Custom demoted reply text.", got.ReplyBody)
	assert.ElementsMatch(t, []string{"followup", "apply-demoted"}, got.DeferLabels)
	assert.Contains(t, got.Reason, "code-fixer disabled in production config")
}

func TestDisableApplyTriager_PropagatesInnerError(t *testing.T) {
	// An error from the inner Triager must propagate so the outer
	// wiring (e.g. GenkitTriager's fallback) can handle it. The
	// clamp is a verdict-rewriter, not an error-swallower.
	inner := &stubTriager{err: errors.New("upstream 503")}
	tr := &DisableApplyTriager{Inner: inner}
	_, err := tr.Triage(t.Context(), TriageRequest{PRNumber: 1})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "upstream 503")
}

func TestDisableApplyTriager_NilInnerErrors(t *testing.T) {
	// Construction with a nil Inner must not silently drop comments.
	// A nil-guard returns an error here so the failure surfaces at
	// the first event rather than producing zero-valued verdicts the
	// agent would dispatch as "unknown action" forever.
	tr := &DisableApplyTriager{Inner: nil}
	_, err := tr.Triage(t.Context(), TriageRequest{PRNumber: 1})
	require.Error(t, err)
}

func TestDisableApplyTriager_AnchorlessDefaultTitle(t *testing.T) {
	// A request without a file anchor (issue-style PR comment, formal
	// review) must still produce a DEFER verdict with a non-empty
	// title — DEFER's invariant holds regardless of the comment
	// anchor shape.
	inner := &stubTriager{
		verdict: TriageVerdict{
			Action:    TriageApply,
			FixPrompt: "Do the thing",
		},
	}
	tr := &DisableApplyTriager{Inner: inner}
	got, err := tr.Triage(t.Context(), TriageRequest{PRNumber: 99})
	require.NoError(t, err)
	assert.Equal(t, TriageDefer, got.Action)
	assert.NotEmpty(t, got.DeferTitle)
	assert.Contains(t, got.DeferTitle, "PR #99")
	assert.NotContains(t, got.DeferTitle, ":0",
		"zero CommentLine must not leak as `:0` into the demoted title")
}

// TestDisableApplyTriager_WrapsGenkitAndDemotesLLMApply is the
// end-to-end path a real operator hits: Genkit returns a valid
// APPLY verdict, but the outer wrapper demotes it before the
// dispatch path sees it. This test anchors the composition pattern
// used in cmd/hc/pipeline.go's buildCommentTriager so a future
// refactor that separates the layers still has a working reference.
//
// The test exercises the production batch path: the agent calls
// DisableApplyTriager.TriageBatch which routes through
// GenkitTriager.TriageBatch — the LLM returns a `{verdicts: [...]}`
// envelope and the demotion happens per-entry on the way back out.
func TestDisableApplyTriager_WrapsGenkitAndDemotesLLMApply(t *testing.T) {
	fallback := &recordingFallback{}
	genkitTr := newTestTriager(t, "", fallback, func(_ *ai.ModelRequest) (*ai.ModelResponse, error) {
		return triagerTextResponse(`{"verdicts":[{
			"action": "APPLY",
			"reason": "typo",
			"fix_prompt": "Rename Configurtion to Configuration in foo.go"
		}]}`), nil
	})
	tr := &DisableApplyTriager{Inner: genkitTr}

	verdicts, err := tr.TriageBatch(t.Context(), []TriageRequest{{
		RunID:       "run-1",
		PRNumber:    7,
		CommentBody: "Fix the typo `Configurtion`.",
	}})
	require.NoError(t, err)
	require.Len(t, verdicts, 1, "TriageBatch must return one verdict per request")
	assert.Equal(t, TriageDefer, verdicts[0].Action,
		"APPLY from the LLM must be demoted to DEFER before the agent dispatches it")
	assert.Equal(t, 0, fallback.Calls(),
		"the Genkit fallback must not fire — the LLM succeeded; the demotion is a post-success rewrite")
}

func TestGenkitTriager_DefaultFallbackIsDeferTriager(t *testing.T) {
	// An unset Fallback must still produce a DEFER verdict so callers
	// who forget to wire one do not silently drop comments. Uses a
	// deliberately broken prompt path so buildPrompt errors early —
	// this also pins the "no Generate call when the build fails"
	// invariant (the fake model below fails the test if invoked).
	dir := t.TempDir()
	promptPath := filepath.Join(dir, "pr-comment.md")
	require.NoError(t, os.WriteFile(promptPath, []byte("{{"), 0o600))

	tr := newTestTriager(t, promptPath, nil, func(_ *ai.ModelRequest) (*ai.ModelResponse, error) {
		t.Fatal("model must not be called when prompt build fails")
		return nil, nil
	})
	got, err := tr.Triage(t.Context(), TriageRequest{
		PRNumber:    55,
		CommentPath: "pkg/z.go",
		CommentLine: 9,
	})
	require.NoError(t, err)
	assert.Equal(t, TriageDefer, got.Action,
		"nil Fallback must default to a conservative DeferTriager verdict")
	assert.Contains(t, got.DeferTitle, "PR #55",
		"default DeferTriager must still format the follow-up title for the anchor")
}

// TestGenkitTriager_EmitsEventOnFallback pins the new observability
// contract: when the LLM path fails and the wrapper delegates to the
// configured fallback, the triager fires exactly one
// EventTriagerFallback BrokerEvent carrying the truncated underlying
// error and the concrete fallback type. Without this, an operator
// running with a broken OLLAMA_MODEL would only see the WARN log;
// the Events Log/TUI panel would stay silent and the failure mode
// would be invisible at a glance.
func TestGenkitTriager_EmitsEventOnFallback(t *testing.T) {
	var captured []BrokerEvent
	fallback := &recordingFallback{}
	tr := newTestTriager(t, "", fallback, func(_ *ai.ModelRequest) (*ai.ModelResponse, error) {
		return nil, errors.New("upstream 503")
	})
	tr.Emit = func(e BrokerEvent) {
		captured = append(captured, e)
	}
	got, err := tr.Triage(t.Context(), TriageRequest{
		RunID:    "run-emit",
		TicketID: "t-emit",
		PRNumber: 17,
	})
	require.NoError(t, err)
	assert.Equal(t, TriageDefer, got.Action)

	require.Equal(t, 1, len(captured),
		"a single EventTriagerFallback must fire per fallback delegation")
	e := captured[0]
	assert.Equal(t, EventTriagerFallback, e.Type)
	assert.Equal(t, "run-emit", e.RunID,
		"event must carry the RunID so observers grouping by run can attribute the failure")
	assert.Equal(t, "t-emit", e.TicketID,
		"event must carry the ticket so observers can correlate the failure with the run")
	assert.Equal(t, 17, e.PRNumber,
		"event must carry the PR number so the Events Log can name the affected PR")
	assert.Equal(t, "llm error", e.FallbackReason)
	assert.Contains(t, e.FallbackError, "upstream 503",
		"truncated error must include the upstream diagnostic")
	assert.Contains(t, e.FallbackType, "recordingFallback",
		"event must name the concrete fallback delegate the wrapper chose")
	assert.False(t, e.Timestamp.IsZero(),
		"event must carry a non-zero timestamp so the Events Log can sort it correctly")
}

// TestGenkitTriager_EmitNilDoesNotPanic guards the partial-wiring
// path: tests and any future builder that omits Emit must still
// complete the fallback delegation cleanly. A nil-pointer panic here
// would take down the broker's event loop and surface as an
// agent-wide hang.
func TestGenkitTriager_EmitNilDoesNotPanic(t *testing.T) {
	fallback := &recordingFallback{}
	tr := newTestTriager(t, "", fallback, func(_ *ai.ModelRequest) (*ai.ModelResponse, error) {
		return nil, errors.New("upstream 503")
	})
	tr.Emit = nil
	got, err := tr.Triage(t.Context(), TriageRequest{PRNumber: 1})
	require.NoError(t, err, "nil Emit must not bubble or panic")
	assert.Equal(t, TriageDefer, got.Action)
	assert.Equal(t, 1, fallback.Calls(),
		"fallback must still fire when Emit is nil")
}

// TestTruncateFallbackError pins the truncation cap: short errors
// pass through verbatim, and long errors get capped with an ellipsis
// so the Events Log / status bar render predictably regardless of
// what the upstream wraps into the error string.
func TestTruncateFallbackError(t *testing.T) {
	short := "upstream 503: rate limited"
	assert.Equal(t, short, truncateFallbackError(short),
		"short errors must pass through unchanged")

	long := strings.Repeat("x", triagerFallbackErrorMax+50)
	got := truncateFallbackError(long)
	assert.Len(t, got, triagerFallbackErrorMax+3,
		"long errors must be capped at triagerFallbackErrorMax + len(ellipsis)")
	assert.True(t, strings.HasSuffix(got, "..."),
		"truncated errors must end in an ellipsis so the cap is visible")
}

// TestTruncateFallbackError_Multibyte pins the rune-boundary contract.
// Upstream LLM/proxy errors can include non-ASCII characters (UTF-8
// punctuation in genkit error wrappers, transliterated Ollama banners,
// localized error messages, etc.). A byte-based truncation would
// happily slice a 3-byte rune mid-byte and emit invalid UTF-8 into
// the broker event stream, so the truncation must operate on runes
// and the documented "200 characters" cap must be honoured even when
// byte length wildly exceeds it.
func TestTruncateFallbackError_Multibyte(t *testing.T) {
	// "★" is 3 bytes in UTF-8. Repeating it past the cap exercises
	// the multibyte path: byte length is well over the cap, but each
	// rune is a single character so the rune cap should govern.
	multibyte := strings.Repeat("★", triagerFallbackErrorMax+50)
	got := truncateFallbackError(multibyte)

	assert.True(t, utf8.ValidString(got),
		"truncated multibyte string must remain valid UTF-8 — slicing must not cut a rune")
	assert.True(t, strings.HasSuffix(got, "..."),
		"multibyte truncation must still terminate in the ellipsis")

	// Strip the ellipsis and count runes in the body — the contract
	// is "triagerFallbackErrorMax characters" not "triagerFallbackErrorMax bytes".
	body := strings.TrimSuffix(got, "...")
	assert.Equal(t, triagerFallbackErrorMax, utf8.RuneCountInString(body),
		"truncation cap must be enforced in runes (characters), not bytes")

	// A multibyte string whose rune count fits under the cap must
	// pass through unchanged even though its byte length exceeds it —
	// this is the case the byte-based fast path used to mishandle.
	fits := strings.Repeat("★", triagerFallbackErrorMax-10)
	assert.Equal(t, fits, truncateFallbackError(fits),
		"multibyte input within the rune cap must pass through verbatim, even when byte length exceeds the cap")
}

func TestBatchTriageJSONParser_Happy(t *testing.T) {
	raw := `{"verdicts":[
		{"action":"APPLY","reason":"typo","fix_prompt":"Rename Configurtion to Configuration"},
		{"action":"REPLY","reply_body":"The design uses X because of Y."},
		{"action":"DEFER","defer_title":"Revisit cache","reply_body":"Tracking as follow-up."}
	]}`
	got, err := BatchTriageJSONParser(raw)
	require.NoError(t, err)
	require.Len(t, got, 3, "every input verdict must round-trip")
	assert.Equal(t, TriageApply, got[0].Action)
	assert.Equal(t, TriageReply, got[1].Action)
	assert.Equal(t, TriageDefer, got[2].Action)
	assert.Contains(t, got[0].FixPrompt, "Configuration")
	assert.Equal(t, "The design uses X because of Y.", got[1].ReplyBody)
	assert.Equal(t, "Revisit cache", got[2].DeferTitle)
}

func TestBatchTriageJSONParser_StripsFences(t *testing.T) {
	// LLMs occasionally emit ```json fences despite the prompt's "no
	// fences" instruction. The parser must strip a single matching
	// pair so the response still parses.
	raw := "```json\n" + `{"verdicts":[{"action":"REPLY","reply_body":"ok"}]}` + "\n```"
	got, err := BatchTriageJSONParser(raw)
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, TriageReply, got[0].Action)
}

func TestBatchTriageJSONParser_HandlesTrailingCommentary(t *testing.T) {
	// Same posture as TriageJSONParser_HandlesTrailingCommentary —
	// trailing chatter after the JSON object must not break the parser.
	raw := `{"verdicts":[{"action":"REPLY","reply_body":"ok"}]}

Note: This was a single comment so I returned a single verdict.`
	got, err := BatchTriageJSONParser(raw)
	require.NoError(t, err)
	require.Len(t, got, 1)
}

func TestBatchTriageJSONParser_EmptyResponseErrors(t *testing.T) {
	_, err := BatchTriageJSONParser("  ")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "empty")
}

func TestBatchTriageJSONParser_MissingVerdictsArrayErrors(t *testing.T) {
	// A response without the `verdicts` key (e.g. the LLM regressed
	// to the single-comment shape) must be rejected so the agent's
	// fallback opens N tickets rather than silently dropping comments.
	_, err := BatchTriageJSONParser(`{"action":"REPLY","reply_body":"oops"}`)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "verdicts")
}

func TestBatchTriageJSONParser_OneMalformedVerdictRejectsBatch(t *testing.T) {
	// One APPLY without a fix_prompt is enough to fail the entire
	// batch — partial parsing would leave the agent dispatching some
	// verdicts and dropping others, which is harder to reason about
	// than "all or nothing → fall back to N DEFERs".
	raw := `{"verdicts":[
		{"action":"REPLY","reply_body":"ok"},
		{"action":"APPLY","reason":"missing prompt"}
	]}`
	_, err := BatchTriageJSONParser(raw)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "APPLY missing fix_prompt")
}

func TestBatchTriageJSONParser_UnknownActionRejectsBatch(t *testing.T) {
	raw := `{"verdicts":[{"action":"bogus","reply_body":"x"}]}`
	_, err := BatchTriageJSONParser(raw)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "unknown action")
}

func TestBatchTriageJSONParser_Drop(t *testing.T) {
	// DROP is a payload-free verdict in the batch shape too. Mixing
	// DROP entries alongside the other actions exercises the
	// per-verdict switch — a DROP that sneaks through validation
	// requiring fix_prompt / reply_body / defer_title would reject
	// the entire batch and force the agent's fallback to open N
	// tickets for what should have been silent acknowledgements.
	raw := `{"verdicts":[
		{"action":"DROP","reason":"bot overview"},
		{"action":"REPLY","reply_body":"explained"},
		{"action":"DROP","reason":"LGTM ack"}
	]}`
	got, err := BatchTriageJSONParser(raw)
	require.NoError(t, err)
	require.Len(t, got, 3)
	assert.Equal(t, TriageDrop, got[0].Action)
	assert.Equal(t, TriageReply, got[1].Action)
	assert.Equal(t, TriageDrop, got[2].Action)
	assert.Equal(t, "bot overview", got[0].Reason)
	assert.Equal(t, "LGTM ack", got[2].Reason)
}

func TestBatchTriageJSONParser_EmptyVerdictsArray(t *testing.T) {
	// An empty `verdicts: []` is a syntactically valid response. The
	// parser returns an empty slice so the caller (GenkitTriager
	// .triageBatch) can decide how to handle the count mismatch.
	got, err := BatchTriageJSONParser(`{"verdicts":[]}`)
	require.NoError(t, err)
	assert.Empty(t, got)
}

func TestGenkitTriager_TriageBatch_Happy(t *testing.T) {
	fallback := &recordingFallback{}
	tr := newTestTriager(t, "", fallback, func(_ *ai.ModelRequest) (*ai.ModelResponse, error) {
		return triagerTextResponse(`{"verdicts":[
			{"action":"REPLY","reply_body":"first"},
			{"action":"DEFER","defer_title":"second","reply_body":"tracking"}
		]}`), nil
	})
	got, err := tr.TriageBatch(t.Context(), []TriageRequest{
		{RunID: "r", PRNumber: 1, CommentBody: "first comment"},
		{RunID: "r", PRNumber: 1, CommentBody: "second comment"},
	})
	require.NoError(t, err)
	require.Len(t, got, 2)
	assert.Equal(t, TriageReply, got[0].Action)
	assert.Equal(t, "first", got[0].ReplyBody)
	assert.Equal(t, TriageDefer, got[1].Action)
	assert.Equal(t, "second", got[1].DeferTitle)
	assert.Equal(t, 0, fallback.Calls(),
		"fallback must not fire on a well-formed batch response")
}

func TestGenkitTriager_TriageBatch_FallsBackOnCountMismatch(t *testing.T) {
	// The plan calls this out explicitly: when the LLM returns the
	// wrong number of verdicts the entire batch is deferred (via
	// the fallback) so the agent opens follow-up tickets for every
	// comment rather than dispatching a partial result.
	fallback := &recordingFallback{}
	tr := newTestTriager(t, "", fallback, func(_ *ai.ModelRequest) (*ai.ModelResponse, error) {
		return triagerTextResponse(`{"verdicts":[
			{"action":"REPLY","reply_body":"only one verdict"}
		]}`), nil
	})
	got, err := tr.TriageBatch(t.Context(), []TriageRequest{
		{RunID: "r", PRNumber: 1, CommentBody: "first"},
		{RunID: "r", PRNumber: 1, CommentBody: "second"},
	})
	require.NoError(t, err, "fallback wrapper must swallow count-mismatch errors")
	require.Len(t, got, 2, "fallback returns one verdict per request")
	for _, v := range got {
		assert.Equal(t, TriageDefer, v.Action,
			"recordingFallback default is DEFER — every comment ends up tracked as a follow-up")
	}
	assert.Equal(t, 2, fallback.Calls(),
		"the fallback must see every request from the failed batch (one call per request)")
}

func TestGenkitTriager_TriageBatch_FallsBackOnLLMError(t *testing.T) {
	fallback := &recordingFallback{}
	tr := newTestTriager(t, "", fallback, func(_ *ai.ModelRequest) (*ai.ModelResponse, error) {
		return nil, errors.New("upstream 503")
	})
	got, err := tr.TriageBatch(t.Context(), []TriageRequest{
		{RunID: "r", PRNumber: 1},
		{RunID: "r", PRNumber: 1},
	})
	require.NoError(t, err)
	require.Len(t, got, 2)
	assert.Equal(t, 2, fallback.Calls())
}

func TestGenkitTriager_TriageBatch_FallsBackOnInvalidJSON(t *testing.T) {
	fallback := &recordingFallback{}
	tr := newTestTriager(t, "", fallback, func(_ *ai.ModelRequest) (*ai.ModelResponse, error) {
		return triagerTextResponse("this is not json at all"), nil
	})
	got, err := tr.TriageBatch(t.Context(), []TriageRequest{
		{RunID: "r", PRNumber: 1},
	})
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, TriageDefer, got[0].Action)
}

func TestGenkitTriager_TriageBatch_EmptyBatchShortCircuits(t *testing.T) {
	// Empty input short-circuits without invoking the LLM —
	// flushOneTriage holds an empty slot only briefly during the
	// flush split, and the wrapper must not bill the LLM for nothing.
	tr := newTestTriager(t, "", nil, func(_ *ai.ModelRequest) (*ai.ModelResponse, error) {
		t.Fatal("model must not be called on an empty batch")
		return nil, nil
	})
	got, err := tr.TriageBatch(t.Context(), nil)
	require.NoError(t, err)
	assert.Empty(t, got)
}

func TestGenkitTriager_TriageBatch_EmitsEventOnFallback(t *testing.T) {
	// Mirrors TestGenkitTriager_EmitsEventOnFallback for the batch
	// path: a failed batch must surface as a single
	// EventTriagerFallback so the Events Log can show the failure
	// alongside stage events.
	var captured []BrokerEvent
	fallback := &recordingFallback{}
	tr := newTestTriager(t, "", fallback, func(_ *ai.ModelRequest) (*ai.ModelResponse, error) {
		return nil, errors.New("upstream 503")
	})
	tr.Emit = func(e BrokerEvent) {
		captured = append(captured, e)
	}
	got, err := tr.TriageBatch(t.Context(), []TriageRequest{
		{RunID: "run-emit", TicketID: "t-emit", PRNumber: 17},
		{RunID: "run-emit", TicketID: "t-emit", PRNumber: 17},
	})
	require.NoError(t, err)
	require.Len(t, got, 2)

	require.Equal(t, 1, len(captured),
		"a single EventTriagerFallback must fire per failed batch (not one per request)")
	e := captured[0]
	assert.Equal(t, EventTriagerFallback, e.Type)
	assert.Equal(t, "run-emit", e.RunID,
		"event must carry the RunID so observers grouping by run can attribute the batch failure")
	assert.Equal(t, "t-emit", e.TicketID)
	assert.Equal(t, 17, e.PRNumber)
	assert.Equal(t, "llm error", e.FallbackReason,
		"upstream errors must surface as 'llm error' so operators can route the alert")
	assert.Equal(t, 2, e.BatchCount,
		"BatchCount must reflect the failed batch size for operator triage")
}

func TestGenkitTriager_TriageBatch_RendersAllCommentsInPrompt(t *testing.T) {
	// The batch prompt must enumerate every comment so the LLM has
	// the per-entry text it needs to triage. Without this the LLM
	// would be asked to return N verdicts with no idea what they
	// were about — equivalent to a silent "what do these comments
	// say?" with zero context.
	var captured atomic.Value
	tr := newTestTriager(t, "", nil, func(req *ai.ModelRequest) (*ai.ModelResponse, error) {
		var buf strings.Builder
		for _, m := range req.Messages {
			for _, p := range m.Content {
				if p.IsText() {
					buf.WriteString(p.Text)
				}
			}
		}
		captured.Store(buf.String())
		return triagerTextResponse(`{"verdicts":[
			{"action":"REPLY","reply_body":"a"},
			{"action":"REPLY","reply_body":"b"},
			{"action":"REPLY","reply_body":"c"}
		]}`), nil
	})
	_, err := tr.TriageBatch(t.Context(), []TriageRequest{
		{RunID: "r", PRNumber: 42, CommentAuthor: "alice", CommentBody: "first comment SENTINEL_A"},
		{RunID: "r", PRNumber: 42, CommentAuthor: "bob", CommentBody: "second comment SENTINEL_B"},
		{RunID: "r", PRNumber: 42, CommentAuthor: "carol", CommentBody: "third comment SENTINEL_C"},
	})
	require.NoError(t, err)
	got, _ := captured.Load().(string)
	assert.Contains(t, got, "SENTINEL_A", "first comment body must appear in the prompt")
	assert.Contains(t, got, "SENTINEL_B", "second comment body must appear in the prompt")
	assert.Contains(t, got, "SENTINEL_C", "third comment body must appear in the prompt")
	assert.Contains(t, got, "alice", "first comment author must appear in the prompt")
	assert.Contains(t, got, "Comment 1 of 3", "comments must be numbered for ordered verdict matching")
	assert.Contains(t, got, "Comment 3 of 3", "all comments must carry their position in the batch")
}

// withStubCLIRunner installs a stub for runClaudeCLITriager for the
// duration of the test, restoring the original on cleanup. The stub
// receives the rendered prompt and returns the (output, error) the
// test wants the CLI to have produced. Centralised so each
// ClaudeCLITriager test stays a one-liner around the behaviour it
// exercises rather than re-doing the save/restore dance.
func withStubCLIRunner(t *testing.T, stub func(ctx context.Context, prompt string) (string, error)) {
	t.Helper()
	orig := runClaudeCLITriager
	runClaudeCLITriager = stub
	t.Cleanup(func() { runClaudeCLITriager = orig })
}

func TestClaudeCLITriager_TriageBatch_Happy(t *testing.T) {
	// Happy path: stub returns a well-formed batch JSON and the
	// triager produces one verdict per request, in order, without
	// touching the fallback.
	withStubCLIRunner(t, func(_ context.Context, _ string) (string, error) {
		return `{"verdicts":[
			{"action":"REPLY","reply_body":"first"},
			{"action":"DEFER","defer_title":"second","reply_body":"tracking"}
		]}`, nil
	})
	fallback := &recordingFallback{}
	tr := &ClaudeCLITriager{Fallback: fallback}
	got, err := tr.TriageBatch(t.Context(), []TriageRequest{
		{RunID: "r", PRNumber: 1, CommentBody: "first comment"},
		{RunID: "r", PRNumber: 1, CommentBody: "second comment"},
	})
	require.NoError(t, err)
	require.Len(t, got, 2)
	assert.Equal(t, TriageReply, got[0].Action)
	assert.Equal(t, "first", got[0].ReplyBody)
	assert.Equal(t, TriageDefer, got[1].Action)
	assert.Equal(t, "second", got[1].DeferTitle)
	assert.Equal(t, 0, fallback.Calls(),
		"fallback must not fire on a well-formed CLI response")
}

func TestClaudeCLITriager_Triage_Happy(t *testing.T) {
	// Single-comment path goes through the same CLI invocation but
	// uses the single-comment prompt and TriageJSONParser. Pin it
	// independently so a regression on the one-element shape doesn't
	// hide behind the batch test.
	withStubCLIRunner(t, func(_ context.Context, _ string) (string, error) {
		return `{
			"action":"APPLY",
			"reason":"typo",
			"fix_prompt":"Rename Configurtion to Configuration in foo.go"
		}`, nil
	})
	fallback := &recordingFallback{}
	tr := &ClaudeCLITriager{Fallback: fallback}
	got, err := tr.Triage(t.Context(), TriageRequest{
		RunID:       "run-1",
		TicketID:    "t-42",
		PRNumber:    7,
		CommentBody: "Fix the typo `Configurtion`.",
	})
	require.NoError(t, err)
	assert.Equal(t, TriageApply, got.Action)
	assert.Contains(t, got.FixPrompt, "Configuration")
	assert.Equal(t, 0, fallback.Calls(),
		"fallback must not fire when the CLI returns valid JSON")
}

func TestClaudeCLITriager_TriageBatch_FallsBackOnExecError(t *testing.T) {
	// Exec failure (binary missing, non-zero exit, transport break)
	// must delegate to the fallback so every comment in the batch
	// gets a conservative DEFER verdict rather than silently
	// dropping. Mirrors the LLM-error coverage on GenkitTriager.
	withStubCLIRunner(t, func(_ context.Context, _ string) (string, error) {
		return "", errors.New("claude: exit status 1")
	})
	fallback := &recordingFallback{}
	tr := &ClaudeCLITriager{Fallback: fallback}
	got, err := tr.TriageBatch(t.Context(), []TriageRequest{
		{RunID: "r", PRNumber: 1},
		{RunID: "r", PRNumber: 1},
	})
	require.NoError(t, err, "fallback wrapper must swallow exec errors")
	require.Len(t, got, 2)
	for _, v := range got {
		assert.Equal(t, TriageDefer, v.Action,
			"recordingFallback default is DEFER — every comment ends up tracked as a follow-up")
	}
	assert.Equal(t, 2, fallback.Calls())
}

func TestClaudeCLITriager_TriageBatch_FallsBackOnInvalidJSON(t *testing.T) {
	// CLI sometimes prints a banner / progress text before crashing;
	// even when exec succeeds, an unparseable body must route through
	// the fallback rather than burying the failure.
	withStubCLIRunner(t, func(_ context.Context, _ string) (string, error) {
		return "this is not JSON at all", nil
	})
	fallback := &recordingFallback{}
	tr := &ClaudeCLITriager{Fallback: fallback}
	got, err := tr.TriageBatch(t.Context(), []TriageRequest{
		{RunID: "r", PRNumber: 1},
	})
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, TriageDefer, got[0].Action)
	assert.Equal(t, 1, fallback.Calls())
}

func TestClaudeCLITriager_TriageBatch_FallsBackOnCountMismatch(t *testing.T) {
	// CLI returned valid JSON but with the wrong number of verdicts.
	// The whole batch must be deferred via the fallback so the agent
	// opens follow-up tickets for every comment rather than
	// dispatching a partial result that doesn't line up index-for-
	// index with the request slice.
	withStubCLIRunner(t, func(_ context.Context, _ string) (string, error) {
		return `{"verdicts":[
			{"action":"REPLY","reply_body":"only one verdict"}
		]}`, nil
	})
	fallback := &recordingFallback{}
	tr := &ClaudeCLITriager{Fallback: fallback}
	got, err := tr.TriageBatch(t.Context(), []TriageRequest{
		{RunID: "r", PRNumber: 1, CommentBody: "first"},
		{RunID: "r", PRNumber: 1, CommentBody: "second"},
	})
	require.NoError(t, err, "fallback wrapper must swallow count-mismatch errors")
	require.Len(t, got, 2, "fallback returns one verdict per request")
	for _, v := range got {
		assert.Equal(t, TriageDefer, v.Action)
	}
	assert.Equal(t, 2, fallback.Calls())
}

func TestClaudeCLITriager_TriageBatch_EmptyBatchShortCircuits(t *testing.T) {
	// Empty input must not invoke the CLI — flushOneTriage holds an
	// empty slot only briefly during the flush split, and shelling
	// out for nothing would burn the operator's Claude quota on a
	// no-op.
	withStubCLIRunner(t, func(_ context.Context, _ string) (string, error) {
		t.Fatal("CLI must not be invoked on an empty batch")
		return "", nil
	})
	tr := &ClaudeCLITriager{}
	got, err := tr.TriageBatch(t.Context(), nil)
	require.NoError(t, err)
	assert.Empty(t, got)
}

func TestClaudeCLITriager_TriageBatch_EmitsEventOnFallback(t *testing.T) {
	// A single EventTriagerFallback must fire per failed batch (not
	// one per request), with FallbackReason classifying the failure
	// mode so operators can distinguish exec failures from parse
	// failures without grepping the truncated error string. Mirrors
	// the GenkitTriager batch-emit test so observers see consistent
	// shapes regardless of which triager produced the event.
	withStubCLIRunner(t, func(_ context.Context, _ string) (string, error) {
		return "", errors.New("claude: exit status 2")
	})
	var captured []BrokerEvent
	fallback := &recordingFallback{}
	tr := &ClaudeCLITriager{
		Fallback: fallback,
		Emit:     func(e BrokerEvent) { captured = append(captured, e) },
	}
	got, err := tr.TriageBatch(t.Context(), []TriageRequest{
		{RunID: "run-emit", TicketID: "t-emit", PRNumber: 17},
		{RunID: "run-emit", TicketID: "t-emit", PRNumber: 17},
	})
	require.NoError(t, err)
	require.Len(t, got, 2)

	require.Len(t, captured, 1,
		"a single EventTriagerFallback must fire per failed batch (not one per request)")
	e := captured[0]
	assert.Equal(t, EventTriagerFallback, e.Type)
	assert.Equal(t, "run-emit", e.RunID,
		"event must carry the RunID so observers grouping by run can attribute the CLI batch failure")
	assert.Equal(t, "t-emit", e.TicketID)
	assert.Equal(t, 17, e.PRNumber)
	assert.Equal(t, "cli error", e.FallbackReason,
		"CLI exec failures must surface as 'cli error' so operators can route the alert")
	assert.Equal(t, 2, e.BatchCount,
		"BatchCount must reflect the failed batch size for operator triage")
	assert.Contains(t, e.FallbackError, "exit status 2",
		"FallbackError must carry the underlying exec error tail")
}

func TestClaudeCLITriager_TriageBatch_EmitsParseErrorReason(t *testing.T) {
	// A successful exec but unparseable body must surface as
	// "parse error" — distinct from "cli error" — so the operator
	// can tell at a glance whether to look at infrastructure (exec
	// failure) or prompt drift (model returned malformed JSON). The
	// raw stdout must also flow into FallbackStdoutTail so the
	// operator can see what the model actually emitted without
	// re-running with capture instrumented; this is the exact
	// forensic gap PR #164 surfaced (timeline showed "parse error"
	// but the underlying claude output was lost).
	withStubCLIRunner(t, func(_ context.Context, _ string) (string, error) {
		return "definitely not json", nil
	})
	var captured []BrokerEvent
	fallback := &recordingFallback{}
	tr := &ClaudeCLITriager{
		Fallback: fallback,
		Emit:     func(e BrokerEvent) { captured = append(captured, e) },
	}
	got, err := tr.TriageBatch(t.Context(), []TriageRequest{
		{RunID: "r", PRNumber: 1},
	})
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Len(t, captured, 1)
	assert.Equal(t, "parse error", captured[0].FallbackReason)
	assert.Equal(t, "definitely not json", captured[0].FallbackStdoutTail,
		"FallbackStdoutTail must carry the raw model output so operators can diagnose parse failures without re-running")
}

func TestClaudeCLITriager_TriageBatch_TruncatesLongStdoutTail(t *testing.T) {
	// Verbose model output (multi-kB markdown wrapper, code fences,
	// chain-of-thought preamble) must not flood the BrokerEvent
	// stream — the tail is capped at triagerFallbackStdoutTailMax
	// runes with an ellipsis prefix so the Events Log line stays
	// bounded while preserving the trailing fragment where the
	// closing brace would have been.
	overshoot := triagerFallbackStdoutTailMax + 200
	long := strings.Repeat("x", overshoot) + "tail-anchor"
	withStubCLIRunner(t, func(_ context.Context, _ string) (string, error) {
		return long, nil
	})
	var captured []BrokerEvent
	tr := &ClaudeCLITriager{
		Fallback: &recordingFallback{},
		Emit:     func(e BrokerEvent) { captured = append(captured, e) },
	}
	_, err := tr.TriageBatch(t.Context(), []TriageRequest{{RunID: "r", PRNumber: 1}})
	require.NoError(t, err)
	require.Len(t, captured, 1)
	tail := captured[0].FallbackStdoutTail
	assert.True(t, strings.HasPrefix(tail, "..."),
		"truncated tails must be prefixed with '...' so log readers can tell the value is a trailing fragment")
	assert.LessOrEqual(t, utf8.RuneCountInString(tail), triagerFallbackStdoutTailMax+len("..."),
		"FallbackStdoutTail must respect the rune cap")
	assert.Contains(t, tail, "tail-anchor",
		"the trailing fragment of stdout must survive truncation — that's where the parse-error landmark lives")
}

func TestClaudeCLITriager_TriageBatch_NoStdoutOnCLIError(t *testing.T) {
	// CLI exec failures (non-zero exit, missing binary) populate
	// FallbackError but NOT FallbackStdoutTail — the error string
	// already carries everything the operator needs for that class
	// of failure, and capturing partial stdout from a crashed
	// process would be misleading.
	withStubCLIRunner(t, func(_ context.Context, _ string) (string, error) {
		return "", errors.New("exec: process killed")
	})
	var captured []BrokerEvent
	tr := &ClaudeCLITriager{
		Fallback: &recordingFallback{},
		Emit:     func(e BrokerEvent) { captured = append(captured, e) },
	}
	_, err := tr.TriageBatch(t.Context(), []TriageRequest{{RunID: "r", PRNumber: 1}})
	require.NoError(t, err)
	require.Len(t, captured, 1)
	assert.Equal(t, "cli error", captured[0].FallbackReason)
	assert.Empty(t, captured[0].FallbackStdoutTail,
		"FallbackStdoutTail must stay empty on cli-error: the failure didn't yield meaningful stdout")
}

func TestClaudeCLITriager_TriageBatch_PromptCarriesAllComments(t *testing.T) {
	// The CLI receives the rendered prompt on stdin (see
	// defaultRunClaudeCLITriager — argv-form transport would trip
	// ARG_MAX on busy batches); the wrapper must enumerate every
	// comment so the model has the per-entry text it needs to
	// triage. Without this the CLI would be asked to return N
	// verdicts with no idea what they were about. Capture the prompt
	// the stub receives so we can assert each comment's body and the
	// per-comment numbering.
	var captured atomic.Value
	withStubCLIRunner(t, func(_ context.Context, prompt string) (string, error) {
		captured.Store(prompt)
		return `{"verdicts":[
			{"action":"REPLY","reply_body":"a"},
			{"action":"REPLY","reply_body":"b"},
			{"action":"REPLY","reply_body":"c"}
		]}`, nil
	})
	tr := &ClaudeCLITriager{}
	_, err := tr.TriageBatch(t.Context(), []TriageRequest{
		{RunID: "r", PRNumber: 42, CommentAuthor: "alice", CommentBody: "first comment SENTINEL_A"},
		{RunID: "r", PRNumber: 42, CommentAuthor: "bob", CommentBody: "second comment SENTINEL_B"},
		{RunID: "r", PRNumber: 42, CommentAuthor: "carol", CommentBody: "third comment SENTINEL_C"},
	})
	require.NoError(t, err)
	got, _ := captured.Load().(string)
	assert.Contains(t, got, "SENTINEL_A")
	assert.Contains(t, got, "SENTINEL_B")
	assert.Contains(t, got, "SENTINEL_C")
	assert.Contains(t, got, "alice", "first comment author must appear in the prompt")
	assert.Contains(t, got, "Comment 1 of 3")
	assert.Contains(t, got, "Comment 3 of 3")
}

func TestClaudeCLITriager_PromptCarriesCLIDiscipline(t *testing.T) {
	// The CLI prompt template ships with an "Output discipline
	// (CLI-specific)" section that tells the model to emit one bare
	// JSON object — no fences, no preamble. If the embedded prompt
	// ever loses that section the parse-success rate craters because
	// a plain ` ``` ` fence still slips through fine but a leading
	// "Sure, here's the verdict:" preamble pushes the JSON past
	// matchingBraceEnd's anchor. Pin the marker so a well-meaning
	// edit notices it has to update both prompts (single + batch)
	// or risk silent regression.
	var captured atomic.Value
	withStubCLIRunner(t, func(_ context.Context, prompt string) (string, error) {
		captured.Store(prompt)
		return `{"action":"REPLY","reply_body":"ok"}`, nil
	})
	tr := &ClaudeCLITriager{}
	_, err := tr.Triage(t.Context(), TriageRequest{PRNumber: 1, CommentBody: "?"})
	require.NoError(t, err)
	got, _ := captured.Load().(string)
	assert.Contains(t, got, "Output discipline (CLI-specific)",
		"single-comment CLI prompt must lead with the discipline section so the model emits one bare JSON object")
}

func TestClaudeCLITriager_BatchPromptCarriesCLIDiscipline(t *testing.T) {
	// Batch counterpart to TestClaudeCLITriager_PromptCarriesCLIDiscipline.
	var captured atomic.Value
	withStubCLIRunner(t, func(_ context.Context, prompt string) (string, error) {
		captured.Store(prompt)
		return `{"verdicts":[{"action":"REPLY","reply_body":"a"}]}`, nil
	})
	tr := &ClaudeCLITriager{}
	_, err := tr.TriageBatch(t.Context(), []TriageRequest{
		{PRNumber: 1, CommentBody: "?"},
	})
	require.NoError(t, err)
	got, _ := captured.Load().(string)
	assert.Contains(t, got, "Output discipline (CLI-specific)",
		"batch CLI prompt must lead with the discipline section so the model emits one bare JSON object")
}

func TestClaudeCLITriager_PromptOverrideOnDiskUsed(t *testing.T) {
	// Operators drop a customised prompt into
	// `<repo_root>/.honeycomb/prompts/pr-comment-cli.md` and the
	// triager must discover it by PromptPath. The override path is
	// derived by swapping the filename, so PromptPath can point at
	// any file in that directory and both single + batch overrides
	// resolve consistently.
	dir := t.TempDir()
	promptPath := filepath.Join(dir, "pr-comment-cli.md")
	const sentinel = "## Overridden CLI prompt — SENTINEL_CLI_XYZ_789"
	require.NoError(t, os.WriteFile(promptPath, []byte(sentinel+"\n"), 0o600))

	var captured atomic.Value
	withStubCLIRunner(t, func(_ context.Context, prompt string) (string, error) {
		captured.Store(prompt)
		return `{"action":"REPLY","reply_body":"ok"}`, nil
	})
	tr := &ClaudeCLITriager{PromptPath: promptPath}
	_, err := tr.Triage(t.Context(), TriageRequest{PRNumber: 6, CommentBody: "thoughts?"})
	require.NoError(t, err)
	got, _ := captured.Load().(string)
	assert.Contains(t, got, sentinel,
		"the override file content must be present in the rendered CLI prompt")
}

func TestClaudeCLITriager_MissingOverrideFallsBackToEmbedded(t *testing.T) {
	// Pointing PromptPath at a non-existent file must transparently
	// fall back to the embedded default — same posture as
	// GenkitTriager / engine.resolvePrompt — so operators can delete
	// their override file and keep running without restarting.
	nonExistent := filepath.Join(t.TempDir(), "does-not-exist.md")
	var captured atomic.Value
	withStubCLIRunner(t, func(_ context.Context, prompt string) (string, error) {
		captured.Store(prompt)
		return `{"action":"REPLY","reply_body":"ok"}`, nil
	})
	fallback := &recordingFallback{}
	tr := &ClaudeCLITriager{PromptPath: nonExistent, Fallback: fallback}
	_, err := tr.Triage(t.Context(), TriageRequest{PRNumber: 7})
	require.NoError(t, err)
	got, _ := captured.Load().(string)
	assert.Contains(t, got, "# PR Comment Triage (CLI)",
		"missing override must fall back to the embedded CLI default prompt")
	assert.Equal(t, 0, fallback.Calls())
}

func TestClaudeCLITriager_BatchOverrideDerivedFromPromptPath(t *testing.T) {
	// PromptPath is the SINGLE-comment override path; the batch
	// override is derived by swapping the filename. An operator
	// configures one path and gets both overrides — pin that
	// derivation so a future refactor doesn't accidentally require
	// a separate batch knob.
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "pr-comment-cli.md"), []byte("single override"), 0o600))
	const batchSentinel = "BATCH_OVERRIDE_SENTINEL_42"
	require.NoError(t, os.WriteFile(filepath.Join(dir, "pr-comment-batch-cli.md"), []byte("batch "+batchSentinel), 0o600))

	var captured atomic.Value
	withStubCLIRunner(t, func(_ context.Context, prompt string) (string, error) {
		captured.Store(prompt)
		return `{"verdicts":[{"action":"REPLY","reply_body":"ok"}]}`, nil
	})
	tr := &ClaudeCLITriager{PromptPath: filepath.Join(dir, "pr-comment-cli.md")}
	_, err := tr.TriageBatch(t.Context(), []TriageRequest{
		{PRNumber: 1, CommentBody: "?"},
	})
	require.NoError(t, err)
	got, _ := captured.Load().(string)
	assert.Contains(t, got, batchSentinel,
		"batch override path must be derived from PromptPath by swapping the filename")
}

func TestClaudeCLITriager_NilFallbackResolvesToDeferTriager(t *testing.T) {
	// A misconfigured triager (nil Fallback) must still produce a
	// safe verdict by resolving to a zero-value DeferTriager — the
	// fallback() helper centralises that. Mirrors the GenkitTriager
	// posture.
	withStubCLIRunner(t, func(_ context.Context, _ string) (string, error) {
		return "", errors.New("synthetic exec failure")
	})
	tr := &ClaudeCLITriager{} // Fallback intentionally nil
	got, err := tr.TriageBatch(t.Context(), []TriageRequest{
		{RunID: "r", PRNumber: 1},
	})
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, TriageDefer, got[0].Action,
		"nil Fallback must still produce a conservative DEFER via the implicit DeferTriager")
}

func TestClaudeCLITriager_RespectsCustomTimeout(t *testing.T) {
	// The wrapper installs a context.WithTimeout around the runner
	// using either Timeout or defaultCLITriageTimeout. Pin that the
	// custom value flows through by verifying the deadline the stub
	// sees is shorter than the default. The exact deadline depends
	// on scheduling; a non-zero deadline shorter than 30s is enough
	// to prove the custom timeout was applied (default is 2 minutes).
	withStubCLIRunner(t, func(ctx context.Context, _ string) (string, error) {
		dl, ok := ctx.Deadline()
		if !ok {
			return "", errors.New("no deadline on runner ctx")
		}
		if remaining := time.Until(dl); remaining > 30*time.Second {
			return "", fmt.Errorf("deadline too far out: %s", remaining)
		}
		return `{"action":"REPLY","reply_body":"ok"}`, nil
	})
	tr := &ClaudeCLITriager{Timeout: 5 * time.Second}
	got, err := tr.Triage(t.Context(), TriageRequest{PRNumber: 1, CommentBody: "?"})
	require.NoError(t, err)
	assert.Equal(t, TriageReply, got.Action)
}

// TestDefaultRunClaudeCLITriager_PromptArrivesOnStdin pins the
// production transport: the rendered prompt MUST reach the CLI on
// stdin, not as a positional argv element. Batch triage prompts
// aggregate every queued comment body plus shared-article bodies,
// so on a busy PR the rendered string can run to many tens of
// kilobytes — large enough to trip the OS argv-size limit (ARG_MAX)
// and surface as an opaque exec failure that routes every comment
// to the fallback. A pure unit test against the runClaudeCLITriager
// seam can't catch that regression because the seam abstracts over
// the transport; this test stands a fake `claude` shell script on
// PATH that records its argv and stdin separately, so a future edit
// that re-introduces argv-form transport breaks here loudly.
//
// Skipped on Windows because the fake CLI uses /bin/sh shebang
// semantics; honeycomb's supported runtime is macOS/Linux per the
// nix flake.
func TestDefaultRunClaudeCLITriager_PromptArrivesOnStdin(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("fake claude script uses /bin/sh shebang; Windows test runners cannot execute it")
	}
	// Build a fake `claude` binary that writes its argv to argv.txt
	// and copies stdin verbatim to stdin.txt, then prints a canned
	// JSON verdict so the runner returns successfully. Using a
	// posix shell script keeps the test hermetic — no compilation
	// step, no tooling assumptions beyond /bin/sh which the dev
	// shell and CI both ship.
	fakeDir := t.TempDir()
	captureDir := t.TempDir()
	argvPath := filepath.Join(captureDir, "argv.txt")
	stdinPath := filepath.Join(captureDir, "stdin.txt")
	// Quote the capture paths so spaces in t.TempDir() (rare on
	// Linux, common on macOS under /var/folders/...) don't break
	// the redirection.
	script := fmt.Sprintf(`#!/bin/sh
printf '%%s\n' "$@" > %q
cat > %q
printf '%%s' '{"action":"REPLY","reply_body":"ok"}'
`, argvPath, stdinPath)
	fakeClaude := filepath.Join(fakeDir, "claude")
	require.NoError(t, os.WriteFile(fakeClaude, []byte(script), 0o755))

	// Prepend the fake binary's directory to PATH so exec.LookPath
	// inside defaultRunClaudeCLITriager resolves to it. t.Setenv
	// restores the original PATH when the test exits.
	t.Setenv("PATH", fakeDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	const sentinel = "STDIN_TRANSPORT_SENTINEL_4242"
	prompt := "rendered prompt body containing " + sentinel + "\nwith multiple lines\n"
	out, err := defaultRunClaudeCLITriager(t.Context(), prompt)
	require.NoError(t, err, "fake claude must exit zero so the transport assertions run")
	assert.Contains(t, out, "REPLY", "stdout from the fake claude must round-trip through the runner")

	gotStdin, err := os.ReadFile(stdinPath)
	require.NoError(t, err, "fake claude must have written its captured stdin")
	assert.Equal(t, prompt, string(gotStdin),
		"the rendered prompt must arrive on stdin verbatim — argv-form transport would trip ARG_MAX on busy batches")

	gotArgv, err := os.ReadFile(argvPath)
	require.NoError(t, err)
	// argv.txt has one element per line, no $0 (we wrote $@ only).
	// The expected argv is exactly the two flags; the prompt MUST
	// NOT appear as a positional argument.
	argv := strings.Split(strings.TrimSuffix(string(gotArgv), "\n"), "\n")
	assert.Equal(t, []string{"-p", "--dangerously-skip-permissions"}, argv,
		"argv must carry only the CLI flags; the prompt belongs on stdin")
	assert.NotContains(t, string(gotArgv), sentinel,
		"the prompt sentinel must not appear in argv — that would mean argv-form transport regressed")
}

// TestDefaultRunClaudeCLITriager_LargeStdoutRoundTripsIntact is the
// regression cover for the review-found stdout truncation: an earlier
// revision captured stdout via TailWriter (8 KiB ring), which dropped
// the LEADING bytes of any batch JSON whose body exceeded that limit.
// A 10-comment flush with a few KiB of reasoning per verdict can
// easily exceed 8 KiB, at which point BatchTriageJSONParser is asked
// to unmarshal a fragment whose opening `{` has been evicted, and the
// whole batch routes to the fallback despite a successful CLI run.
//
// The test stands a fake `claude` script on PATH that emits a JSON
// envelope around a payload chunk much larger than the old 8 KiB
// limit (and larger than any single os/exec pipe write, so the
// boundedBuffer's wrap arithmetic is exercised across multiple
// Writes). The runner MUST return the FULL stdout — not a tail —
// and the JSON parser MUST accept it without error.
//
// Skipped on Windows because the fake CLI uses /bin/sh shebang
// semantics; honeycomb's supported runtime is macOS/Linux per the
// nix flake.
func TestDefaultRunClaudeCLITriager_LargeStdoutRoundTripsIntact(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("fake claude script uses /bin/sh shebang; Windows test runners cannot execute it")
	}
	// Pick a payload size comfortably larger than the old 8 KiB
	// stdout-tail limit and the OS pipe buffer (~64 KiB on Linux),
	// so the runner sees multiple Writes and any head-truncation
	// regression would manifest as a missing opening brace.
	const reasonPayloadBytes = 64 * 1024
	largeReason := strings.Repeat("X", reasonPayloadBytes)

	fakeDir := t.TempDir()
	fakeClaude := filepath.Join(fakeDir, "claude")
	// The fake binary discards its stdin (the rendered prompt) and
	// emits a single JSON object whose `verdicts` array contains one
	// REPLY verdict with a reason string of `reasonPayloadBytes`
	// bytes. Using printf with explicit format strings (not echo) so
	// the runner sees deterministic output across shell variants.
	script := fmt.Sprintf(`#!/bin/sh
cat > /dev/null
printf '{"verdicts":[{"action":"REPLY","reason":"%s","reply_body":"ok"}]}'
`, largeReason)
	require.NoError(t, os.WriteFile(fakeClaude, []byte(script), 0o755))
	t.Setenv("PATH", fakeDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	out, err := defaultRunClaudeCLITriager(t.Context(), "ignored prompt body")
	require.NoError(t, err, "fake claude must succeed so the round-trip assertions run")

	// The captured stdout must START with the JSON object's opening
	// brace — i.e. NO leading bytes were evicted by a head-bounded
	// capture. A regression to the 8 KiB tail behaviour would drop
	// the `{"verdicts":...` prefix and leave us with the trailing
	// slice instead.
	assert.Truef(t, strings.HasPrefix(out, `{"verdicts":`),
		"captured stdout must keep the JSON envelope's opening bytes; head-truncation regressed (first 64 chars: %q)",
		firstNRunes(out, 64),
	)
	// And the parser must accept the full payload without error.
	verdicts, err := BatchTriageJSONParser(out)
	require.NoError(t, err, "BatchTriageJSONParser must accept the full stdout payload — head-truncation would force a parse error")
	require.Len(t, verdicts, 1, "stub returned exactly one verdict")
	assert.Equal(t, TriageReply, verdicts[0].Action)
	// Sanity: the long reason field round-tripped intact, proving
	// the payload wasn't truncated mid-body either.
	assert.Equal(t, reasonPayloadBytes, len(verdicts[0].Reason),
		"reason field must round-trip without truncation — a body-side cap would shorten it")
}

// firstNRunes returns up to n leading runes of s. Used by the
// large-stdout regression test to render a stable, log-readable
// excerpt of the captured stdout when the head-truncation assertion
// fails.
func firstNRunes(s string, n int) string {
	if utf8.RuneCountInString(s) <= n {
		return s
	}
	count := 0
	for i := range s {
		if count == n {
			return s[:i]
		}
		count++
	}
	return s
}

// TestBoundedBuffer_PreservesPrefixAndFlagsTruncation pins the
// boundedBuffer's documented contract: writes up to `max` bytes are
// captured verbatim, anything beyond is dropped, the writer always
// reports the caller's full byte count back (so os/exec doesn't see
// a short-write error), and Truncated reports overflow. Distinct
// from TailWriter, which retains only the trailing slice — the CLI
// triage path needs the LEADING bytes for JSON parsing, so the head-
// bounded shape is intentional.
func TestBoundedBuffer_PreservesPrefixAndFlagsTruncation(t *testing.T) {
	b := newBoundedBuffer(8)

	n, err := b.Write([]byte("abcd"))
	require.NoError(t, err)
	assert.Equal(t, 4, n, "Write must echo the caller's byte count even when no truncation occurred")
	assert.Equal(t, "abcd", b.String())
	assert.False(t, b.Truncated(), "no overflow yet")

	// This second write straddles the cap: 4 bytes fit, the next 4
	// must be dropped and the truncated flag flipped.
	n, err = b.Write([]byte("efghIJKL"))
	require.NoError(t, err)
	assert.Equal(t, 8, n, "Write MUST report the caller's full count even when bytes are dropped — os/exec treats short writes as errors")
	assert.Equal(t, "abcdefgh", b.String(), "captured prefix must contain the LEADING 8 bytes; trailing bytes are dropped")
	assert.True(t, b.Truncated(), "overflow must flip Truncated so callers can render a marker")

	// A subsequent write after the buffer is already saturated must
	// not error and must not shift the captured prefix.
	n, err = b.Write([]byte("xyz"))
	require.NoError(t, err)
	assert.Equal(t, 3, n)
	assert.Equal(t, "abcdefgh", b.String(), "saturated buffer must hold its prefix; later bytes never appear")
	assert.True(t, b.Truncated())
}

// TestStdoutTailString_PrefixesMarkerOnTruncation pins the helper
// the runner uses to produce the stdout_tail fragment in wrapped
// errors. The "..." marker mirrors TailWriter.String()'s contract so
// log readers can tell at a glance whether they're looking at the
// full payload or a trailing slice.
func TestStdoutTailString_PrefixesMarkerOnTruncation(t *testing.T) {
	short := []byte("a small payload")
	assert.Equal(t, "a small payload", stdoutTailString(short, 1024, false),
		"payload smaller than n with no capture-side truncation must be returned verbatim")

	// captureTruncated=true with a payload smaller than n means the
	// boundedBuffer dropped bytes from the SUFFIX even though the
	// retained prefix fits in n; the marker must still appear.
	assert.Equal(t, "...a small payload", stdoutTailString(short, 1024, true),
		"capture-side truncation must surface the '...' marker even when the retained tail fits in n")

	// Payload longer than n — the trailing n bytes are returned with
	// the marker prefixed.
	long := []byte(strings.Repeat("Q", 100) + "TAIL_MARKER_OK")
	got := stdoutTailString(long, 14, false)
	assert.Equal(t, "...TAIL_MARKER_OK", got,
		"payload larger than n must be returned as the trailing n bytes with a '...' marker prefixed")
}

// copilotReviewOverviewBody is a minimal stand-in for the body
// Copilot posts on every PR review (see PR #164's `PRR_kwD…`
// submission). Anchored by the canonical "## Pull request overview"
// marker so HeuristicDropTriager's match logic has a stable
// fixture; the text after the marker is irrelevant to the match.
const copilotReviewOverviewBody = `## Pull request overview

Exposes the coordinator tool-loop budget as configuration.`

func TestHeuristicDropTriager_DropsCopilotReviewSummary(t *testing.T) {
	// PR #164 surfaced the noise pattern: Copilot's review-level
	// "Pull request overview" body, posted alongside two inline
	// comments, was deferred into a follow-up ticket because the
	// LLM-CLI triager hit a parse error and DeferTriager was the
	// only fallback. The heuristic layer must catch this exact
	// shape (bot author, no inline path, canonical marker) and
	// resolve to DROP without delegating, so the fallback chain
	// only opens tickets for genuinely actionable feedback.
	inner := &recordingFallback{}
	var captured []BrokerEvent
	tr := &HeuristicDropTriager{
		Inner: inner,
		Emit:  func(e BrokerEvent) { captured = append(captured, e) },
	}
	got, err := tr.TriageBatch(t.Context(), []TriageRequest{{
		RunID:         "r",
		PRNumber:      164,
		CommentID:     "PRR_kwDORxlSE8750WaB",
		CommentAuthor: "copilot-pull-request-reviewer",
		CommentBody:   copilotReviewOverviewBody,
	}})
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, TriageDrop, got[0].Action,
		"Copilot review-level summary must DROP — opening a ticket for the overview is the noise pattern PR #164 captured")
	assert.Equal(t, 0, inner.Calls(),
		"a matched request must NOT delegate — that would re-introduce DeferTriager's ticket")
	require.Len(t, captured, 1, "matched DROPs must emit EventTriageDropped for the Events Log")
	assert.Equal(t, EventTriageDropped, captured[0].Type)
	assert.Equal(t, "PRR_kwDORxlSE8750WaB", captured[0].PRCommentID)
	assert.Equal(t, string(TriageDrop), captured[0].TriageAction)
}

func TestHeuristicDropTriager_AcceptsAlternateCopilotLogin(t *testing.T) {
	// Inline review comments report Copilot under the "Copilot"
	// login while review submissions use "copilot-pull-request-
	// reviewer". The match has to be case-insensitive substring on
	// "copilot" so both variants resolve identically.
	inner := &recordingFallback{}
	tr := &HeuristicDropTriager{Inner: inner}
	got, err := tr.TriageBatch(t.Context(), []TriageRequest{{
		PRNumber:      164,
		CommentAuthor: "Copilot",
		CommentBody:   copilotReviewOverviewBody,
	}})
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, TriageDrop, got[0].Action)
	assert.Equal(t, 0, inner.Calls())
}

func TestHeuristicDropTriager_DelegatesInlineCopilotComment(t *testing.T) {
	// Inline review comments — anchored to a file diff via
	// CommentPath — can be real bug-surface pings even from
	// Copilot. The PR #164 inline nits ("the comment claims X but
	// NewGenkitChatter doesn't validate it") shouldn't DROP; they
	// should flow to Inner so the operator either applies a fix or
	// at minimum gets a follow-up ticket. The heuristic must NOT
	// match anything with a non-empty CommentPath.
	inner := &recordingFallback{}
	tr := &HeuristicDropTriager{Inner: inner}
	got, err := tr.TriageBatch(t.Context(), []TriageRequest{{
		PRNumber:      164,
		CommentAuthor: "Copilot",
		CommentPath:   "internal/coordinator/genkit_chatter.go",
		CommentLine:   42,
		CommentBody:   "The comment claims c.maxToolRounds is validated, but NewGenkitChatter does not validate it.",
	}})
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, TriageDefer, got[0].Action,
		"inline Copilot comments must delegate to Inner — they can carry real signal, and silently dropping would strand reviewer feedback")
	assert.Equal(t, 1, inner.Calls())
}

func TestHeuristicDropTriager_DelegatesNonBotAuthor(t *testing.T) {
	// A human reviewer's review-level body that happens to start
	// with "## Pull request overview" must NOT match — humans
	// don't follow Copilot's template, and any human review body
	// that long deserves a real triage path. The author-substring
	// check is the conjunctive guard.
	inner := &recordingFallback{}
	tr := &HeuristicDropTriager{Inner: inner}
	got, err := tr.TriageBatch(t.Context(), []TriageRequest{{
		PRNumber:      99,
		CommentAuthor: "alice",
		CommentBody:   copilotReviewOverviewBody,
	}})
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, TriageDefer, got[0].Action)
	assert.Equal(t, 1, inner.Calls())
}

func TestHeuristicDropTriager_DelegatesCopilotWithoutMarker(t *testing.T) {
	// A Copilot review body that doesn't carry the canonical
	// summary marker (template change, custom prompt, future
	// schema) falls through to Inner — better to open a follow-up
	// ticket the operator can close than to silently strand a
	// possibly-meaningful body just because the author login
	// looked bot-shaped.
	inner := &recordingFallback{}
	tr := &HeuristicDropTriager{Inner: inner}
	got, err := tr.TriageBatch(t.Context(), []TriageRequest{{
		PRNumber:      99,
		CommentAuthor: "copilot-pull-request-reviewer",
		CommentBody:   "Looks good, ship it.",
	}})
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, TriageDefer, got[0].Action)
	assert.Equal(t, 1, inner.Calls())
}

func TestHeuristicDropTriager_MixedBatchPreservesOrder(t *testing.T) {
	// The heuristic is a per-request filter on a batched call; the
	// returned slice must preserve input order so the agent's
	// dispatch loop can correlate verdicts[i] with reqs[i] without
	// reading any other field. PR #164's actual batch was 1 DROP
	// + 2 DEFER; this test pins that shape with the DROP in the
	// middle so an off-by-one in the stitch logic would surface.
	inner := &recordingFallback{}
	tr := &HeuristicDropTriager{Inner: inner}
	reqs := []TriageRequest{
		{PRNumber: 164, CommentID: "inline-1", CommentAuthor: "Copilot", CommentPath: "a.go", CommentBody: "nit a"},
		{PRNumber: 164, CommentID: "review-overview", CommentAuthor: "copilot-pull-request-reviewer", CommentBody: copilotReviewOverviewBody},
		{PRNumber: 164, CommentID: "inline-2", CommentAuthor: "Copilot", CommentPath: "b.go", CommentBody: "nit b"},
	}
	got, err := tr.TriageBatch(t.Context(), reqs)
	require.NoError(t, err)
	require.Len(t, got, 3)
	assert.Equal(t, TriageDefer, got[0].Action, "inline #1 must reach Inner (DEFER)")
	assert.Equal(t, TriageDrop, got[1].Action, "review-level overview must DROP via heuristic")
	assert.Equal(t, TriageDefer, got[2].Action, "inline #2 must reach Inner (DEFER)")
	assert.Equal(t, 2, inner.Calls(),
		"Inner sees only the un-matched subset — the DROPped review-level overview must not consume an Inner call")
}

func TestHeuristicDropTriager_NilInnerErrors(t *testing.T) {
	// An unwired Inner is a configuration bug, not a runtime
	// condition the wrapper should silently paper over by dropping
	// every request. Surface it loudly so the pipeline boot fails
	// on first PR review rather than weeks later when an operator
	// notices reviews are vanishing.
	tr := &HeuristicDropTriager{Inner: nil}
	_, err := tr.TriageBatch(t.Context(), []TriageRequest{{PRNumber: 1, CommentAuthor: "alice"}})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "inner is nil")
}

func TestHeuristicDropTriager_EmptyBatchShortCircuits(t *testing.T) {
	// Empty input must not propagate to Inner — the agent's
	// flush helper buffers per (run, PR) and may briefly hold an
	// empty slot, and a phantom Inner.TriageBatch call could
	// confuse a future Inner that runs an LLM round-trip on every
	// invocation.
	inner := &recordingFallback{}
	tr := &HeuristicDropTriager{Inner: inner}
	got, err := tr.TriageBatch(t.Context(), nil)
	require.NoError(t, err)
	assert.Nil(t, got)
	assert.Equal(t, 0, inner.Calls())
}
