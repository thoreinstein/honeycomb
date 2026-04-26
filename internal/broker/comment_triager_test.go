package broker

import (
	"context"
	"errors"
	"os"
	"path/filepath"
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
