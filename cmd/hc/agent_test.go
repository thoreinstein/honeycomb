package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/theappiary/honeycomb/internal/defaults"
	"github.com/theappiary/honeycomb/internal/protocol"
)

// roundTripperFunc adapts a bare function into an http.RoundTripper so
// tests can plug a handler directly into callOpenAI's HTTP client
// without binding an httptest.Server — those servers require a real
// localhost listener, which sandboxed CI environments refuse.
type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// installFakeOpenAI installs an in-memory HTTP client that routes every
// request through handler. It restores the previous client on cleanup so
// tests that don't expect the override see the production default.
func installFakeOpenAI(t *testing.T, handler func(*http.Request) *http.Response) {
	t.Helper()
	prev := openaiHTTPClient
	openaiHTTPClient = &http.Client{
		Transport: roundTripperFunc(func(r *http.Request) (*http.Response, error) {
			return handler(r), nil
		}),
	}
	t.Cleanup(func() { openaiHTTPClient = prev })
}

// jsonResponse builds a minimal *http.Response containing body as JSON.
// The status line / headers mimic what httptest wrote out, so the
// openai-go client decodes it identically.
func jsonResponse(body any) *http.Response {
	buf, err := json.Marshal(body)
	if err != nil {
		panic(err) // tests control the shape; panic is the right signal
	}
	return &http.Response{
		StatusCode: http.StatusOK,
		Status:     "200 OK",
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body:       io.NopCloser(bytes.NewReader(buf)),
	}
}

// readStdin drains a command's staged stdin into a string. Tests use this to
// verify the prompt/input actually reaches the subprocess — otherwise a
// missing prompt would silently pass a build-command assertion that only
// checks argv.
func readStdin(t *testing.T, r io.Reader) string {
	t.Helper()
	require.NotNil(t, r, "command stdin should be wired")
	buf, err := io.ReadAll(r)
	require.NoError(t, err)
	return string(buf)
}

func TestBuildAgentCommand_Claude(t *testing.T) {
	promptPath := filepath.Join(t.TempDir(), "test.md")
	require.NoError(t, os.WriteFile(promptPath, []byte("test prompt"), 0644))

	t.Run("no model", func(t *testing.T) {
		cmd, cleanup, err := buildAgentCommand(context.Background(), "claude", "", promptPath, "spec input")
		require.NoError(t, err)
		defer cleanup()
		assert.Contains(t, cmd.Args, "claude")
		assert.Contains(t, cmd.Args, "-p")
		assert.Contains(t, cmd.Args, "--system-prompt-file")
		assert.Contains(t, cmd.Args, promptPath)
		assert.Contains(t, cmd.Args, "--dangerously-skip-permissions")
		assert.NotContains(t, cmd.Args, "--model")
		assert.Equal(t, "spec input", readStdin(t, cmd.Stdin),
			"claude should receive the raw input (prompt goes through --system-prompt-file)")
	})

	t.Run("with model", func(t *testing.T) {
		cmd, cleanup, err := buildAgentCommand(context.Background(), "claude", "opus", promptPath, "spec input")
		require.NoError(t, err)
		defer cleanup()
		assert.Contains(t, cmd.Args, "claude")
		assert.Contains(t, cmd.Args, "--model")
		assert.Contains(t, cmd.Args, "opus")
	})
}

func TestBuildAgentCommand_Gemini(t *testing.T) {
	promptPath := filepath.Join(t.TempDir(), "test.md")
	require.NoError(t, os.WriteFile(promptPath, []byte("test prompt"), 0644))

	t.Run("no model", func(t *testing.T) {
		cmd, cleanup, err := buildAgentCommand(context.Background(), "gemini", "", promptPath, "spec input")
		require.NoError(t, err)
		defer cleanup()
		assert.Contains(t, cmd.Args, "gemini")
		assert.Contains(t, cmd.Args, "--yolo")
		assert.NotContains(t, cmd.Args, "--model")
		stdin := readStdin(t, cmd.Stdin)
		assert.Equal(t, "test prompt\n\nspec input", stdin,
			"gemini should receive prompt + input concatenated on stdin")
	})

	t.Run("with model", func(t *testing.T) {
		cmd, cleanup, err := buildAgentCommand(context.Background(), "gemini", "pro", promptPath, "spec input")
		require.NoError(t, err)
		defer cleanup()
		assert.Contains(t, cmd.Args, "gemini")
		assert.Contains(t, cmd.Args, "--model")
		assert.Contains(t, cmd.Args, "pro")
	})
}

func TestBuildAgentCommand_Codex(t *testing.T) {
	promptPath := filepath.Join(t.TempDir(), "test.md")
	require.NoError(t, os.WriteFile(promptPath, []byte("test prompt"), 0644))

	t.Run("no model", func(t *testing.T) {
		cmd, cleanup, err := buildAgentCommand(context.Background(), "codex", "", promptPath, "spec input")
		require.NoError(t, err)
		defer cleanup()
		assert.Contains(t, cmd.Args, "codex")
		assert.Contains(t, cmd.Args, "exec")
		assert.NotContains(t, cmd.Args, "--model")
		stdin := readStdin(t, cmd.Stdin)
		assert.Equal(t, "test prompt\n\nspec input", stdin,
			"codex should receive prompt + input concatenated on stdin")
	})

	t.Run("with model", func(t *testing.T) {
		cmd, cleanup, err := buildAgentCommand(context.Background(), "codex", "gpt-4", promptPath, "spec input")
		require.NoError(t, err)
		defer cleanup()
		assert.Contains(t, cmd.Args, "codex")
		assert.Contains(t, cmd.Args, "--model")
		assert.Contains(t, cmd.Args, "gpt-4")
	})
}

func TestBuildAgentCommand_Ollama(t *testing.T) {
	promptPath := filepath.Join(t.TempDir(), "test.md")
	require.NoError(t, os.WriteFile(promptPath, []byte("test prompt"), 0644))

	t.Run("with model", func(t *testing.T) {
		cmd, cleanup, err := buildAgentCommand(context.Background(), "ollama", "llama3.1:8b", promptPath, "spec input")
		require.NoError(t, err)
		defer cleanup()
		assert.Contains(t, cmd.Args, "ollama")
		assert.Contains(t, cmd.Args, "run")
		assert.Contains(t, cmd.Args, "llama3.1:8b")
		stdin := readStdin(t, cmd.Stdin)
		assert.Equal(t, "test prompt\n\nspec input", stdin,
			"ollama should receive prompt + input concatenated on stdin")
	})

	t.Run("no model returns error", func(t *testing.T) {
		_, _, err := buildAgentCommand(context.Background(), "ollama", "", promptPath, "spec input")
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "requires a model")
	})
}

func TestBuildAgentCommand_Unknown_ReturnsError(t *testing.T) {
	promptPath := filepath.Join(t.TempDir(), "test.md")
	require.NoError(t, os.WriteFile(promptPath, []byte("test prompt"), 0644))

	_, _, err := buildAgentCommand(context.Background(), "unknown-runner", "", promptPath, "spec input")
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "unsupported runner")
}

func TestBuildAgentCommand_MissingPromptFile(t *testing.T) {
	_, _, err := buildAgentCommand(context.Background(), "gemini", "", "/nonexistent/prompt.md", "input")
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "read prompt")
}

func TestBuildAgentCommand_EmbeddedPrompt(t *testing.T) {
	// Load the canonical embedded prompt so assertions can check the
	// exact content rather than a loose "not empty" signal. If this read
	// fails the embed declaration itself is broken — surface that loudly.
	wantPrompt, err := defaults.FS.ReadFile("prompts/refine.md")
	require.NoError(t, err, "embedded refine.md must load for the test")
	wantPromptStr := string(wantPrompt)

	t.Run("Gemini with embedded prompt injects content on stdin", func(t *testing.T) {
		cmd, cleanup, err := buildAgentCommand(context.Background(), "gemini", "", "embedded://refine.md", "input")
		require.NoError(t, err)
		defer cleanup()
		assert.Contains(t, cmd.Args, "gemini")

		stdin := readStdin(t, cmd.Stdin)
		// The embedded prompt must be on stdin, followed by the
		// separator and input. Asserting on exact equality catches any
		// regression that bypasses readPrompt() for the embedded case.
		assert.Equal(t, wantPromptStr+"\n\ninput", stdin,
			"gemini stdin must contain the embedded prompt followed by the input")
	})

	t.Run("Codex with embedded prompt injects content on stdin", func(t *testing.T) {
		cmd, cleanup, err := buildAgentCommand(context.Background(), "codex", "", "embedded://refine.md", "input")
		require.NoError(t, err)
		defer cleanup()
		stdin := readStdin(t, cmd.Stdin)
		assert.Equal(t, wantPromptStr+"\n\ninput", stdin,
			"codex stdin must contain the embedded prompt followed by the input")
	})

	t.Run("Claude with embedded prompt (temp file) is cleaned up", func(t *testing.T) {
		cmd, cleanup, err := buildAgentCommand(context.Background(), "claude", "", "embedded://refine.md", "input")
		require.NoError(t, err)
		// Register cleanup with t.Cleanup so the temp prompt is removed
		// even if a later assertion fails. The explicit cleanup() call at
		// the end still runs so we can assert the file was removed — a
		// double-remove is a no-op.
		t.Cleanup(cleanup)
		assert.Contains(t, cmd.Args, "claude")
		assert.Contains(t, cmd.Args, "--system-prompt-file")

		// Find the temp file path in args.
		var finalPath string
		for i, arg := range cmd.Args {
			if arg == "--system-prompt-file" && i+1 < len(cmd.Args) {
				finalPath = cmd.Args[i+1]
				break
			}
		}
		require.NotEmpty(t, finalPath)
		assert.Contains(t, finalPath, "hc-prompt-")

		// Verify temp file exists and contains the exact embedded prompt.
		_, err = os.Stat(finalPath)
		require.NoError(t, err, "temp prompt must exist before cleanup runs")
		content, err := os.ReadFile(finalPath)
		require.NoError(t, err)
		assert.Equal(t, wantPromptStr, string(content),
			"temp file must hold the embedded prompt content verbatim")

		// Claude receives the raw input on stdin; the prompt is read via
		// --system-prompt-file, so stdin carries only the user input.
		assert.Equal(t, "input", readStdin(t, cmd.Stdin))

		// The cleanup function must remove the staged temp file so repeated
		// runs don't leak prompts into /tmp on the success path.
		cleanup()
		_, err = os.Stat(finalPath)
		assert.True(t, os.IsNotExist(err), "cleanup should remove the staged prompt (stat err: %v)", err)
	})
}

func TestVerdictFailed(t *testing.T) {
	tests := []struct {
		name   string
		output string
		want   bool
	}{
		{"pass verdict", "VERDICT: PASS\n", false},
		{"fail verdict", "VERDICT: FAIL\nCATEGORIES: security_issues\n", true},
		{"fail with surrounding text", "## Verdict\n\nVERDICT: FAIL\nCATEGORIES: spec_issues\n", true},
		{"empty output", "", true},
		{"verdict in middle of line", "the VERDICT: FAIL was found", true},
		{"pass with whitespace", "  VERDICT: PASS  \n", false},
		{"fail with whitespace", "  VERDICT: FAIL  \n", true},
		{"fail case-insensitive", "verdict: fail", true},
		{"failed verdict", "VERDICT: FAILED", true},
		{"reject verdict", "VERDICT: REJECT", true},
		{"rejected verdict", "VERDICT: REJECTED", true},
		{"missing verdict", "Just some commentary without a verdict line.", true},
		{"mixed case pass", "Verdict: Pass", false},
		{"empty verdict after colon", "VERDICT: ", true},
		{"unrecognized verdict", "VERDICT: MAYBE", true},
		{"malformed marker", "**VERDICT:** FAIL", true},
		// Prose sentences that merely *mention* a verdict in backticks
		// are not real verdict lines under the new semantic — they begin
		// with real words, not the VERDICT: marker or a markdown wrapper.
		// A prose PASS is a false-negative (gate fails because no real
		// verdict line is found); a prose FAIL also fails for the same
		// reason. The outcome happens to be the same as the old substring
		// matcher for the FAIL case, but the path is different.
		{"inline backtick-wrapped VERDICT: PASS in prose is not treated as a verdict", "the final `VERDICT: PASS` is consistent", true},
		{"inline backtick-wrapped VERDICT: FAIL in prose is not treated as a verdict", "the `VERDICT: FAIL` was noted", true},
		{"asterisk-wrapped pass", "**VERDICT: PASS**", false},
		{"conflicting markers", "VERDICT: FAIL\nVERDICT: PASS", true},
		{"conflicting markers reverse", "VERDICT: PASS\nVERDICT: FAIL", true},
		{"multiple passes", "VERDICT: PASS\nVERDICT: APPROVED", false},

		// Regression: a real VERDICT: footer must win over prose mentions
		// of the string "VERDICT:". Tickets whose refine output discusses
		// verdict handling (e.g. the review-prompt ticket) would otherwise
		// mis-fail the gate.
		{
			name: "prose mention of VERDICT: in backticks doesn't override real PASS footer",
			output: `VERDICT: PASS

The spec describes changes to ` + "`" + `.honeycomb/prompts/review.md` + "`" + `: integration
points (step 9 "Synthesize verdict", the ` + "`" + `VERDICT:` + "`" + ` footer, and ` + "`" + `review-gate.md` + "`" + `
Rule 5) all exist in the current file.
`,
			want: false,
		},
		{
			name:   "prose sentence containing VERDICT: in the middle with no real footer still fails",
			output: "See the VERDICT: section for the rubric.\n",
			want:   true,
		},
		{
			name:   "blockquoted verdict still counts",
			output: "> VERDICT: PASS\n",
			want:   false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, verdictFailed(tt.output))
		})
	}
}

func TestStripHookNoise(t *testing.T) {
	tests := []struct {
		name  string
		input string
		want  string
	}{
		{
			"no noise",
			"## Summary\nVERDICT: PASS\n",
			"## Summary\nVERDICT: PASS",
		},
		{
			"trailing hook diagnostics",
			"## Summary\nVERDICT: PASS\nCreated execution plan for SessionEnd: 1 hook(s) to execute in parallel\nExpanding hook command: bash /some/path/session-end.sh (cwd: /some/dir)\nHook execution for SessionEnd: 1 hooks executed successfully, total duration: 34ms\n",
			"## Summary\nVERDICT: PASS",
		},
		{
			"hook context block",
			"## Summary\n<hook_context>Before ending the session, post a staging note.</hook_context>\nVERDICT: PASS\n",
			"## Summary\nVERDICT: PASS",
		},
		{
			"only hook noise",
			"Created execution plan for SessionEnd: 1 hook(s) to execute in parallel\nExpanding hook command: bash /path/session-end.sh (cwd: /dir)\nHook execution for SessionEnd: 1 hooks executed successfully, total duration: 66ms\n",
			"",
		},
		{
			"multiline hook context",
			"content\n<hook_context>\nsome instructions\nmore instructions\n</hook_context>\nmore content",
			"content\nmore content",
		},
		{
			"gemini soul preamble and bootloader",
			"I will begin by loading my dispositional state from my soul.\nChecking coordination for new messages...\n[bootloader] Initializing...\n\n## Goal\nSomething to build.",
			"## Goal\nSomething to build.",
		},
		{
			"hook context and logs at bottom",
			"## Goal\nContent\n\n<hook_context>\nprivate stuff\n</hook_context>\nCreated execution plan for SessionEnd\nHook execution for SessionEnd successful.",
			"## Goal\nContent",
		},
		{
			"verdict before markdown header preserved",
			"Some preamble\n\nVERDICT: FAIL\n\n## Deficiencies\nSomething is wrong.",
			"VERDICT: FAIL\n\n## Deficiencies\nSomething is wrong.",
		},
		{
			"verdict pass preserved",
			"Let me review this.\n\nVERDICT: PASS\n\nLooks good.",
			"VERDICT: PASS\n\nLooks good.",
		},
		{
			"unknown preamble with markdown header",
			"This is some conversational preamble that is not in the prefix list.\n\n## Real Content\nThis is the content.",
			"## Real Content\nThis is the content.",
		},
		{
			"shebang is not a markdown header",
			"#!/bin/bash\necho hello\n## Actual Header\nContent here.",
			"## Actual Header\nContent here.",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, stripHookNoise(tt.input))
		})
	}
}

func TestCallOpenAI_MissingEndpoint(t *testing.T) {
	promptPath := filepath.Join(t.TempDir(), "test.md")
	require.NoError(t, os.WriteFile(promptPath, []byte("test prompt"), 0644))

	_, err := callOpenAI(context.Background(), "", "model", promptPath, "input")
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "requires an endpoint")
}

func TestCallOpenAI_MissingModel(t *testing.T) {
	promptPath := filepath.Join(t.TempDir(), "test.md")
	require.NoError(t, os.WriteFile(promptPath, []byte("test prompt"), 0644))

	_, err := callOpenAI(context.Background(), "http://localhost:1234/v1", "", promptPath, "input")
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "requires a model")
}

func TestCallOpenAI(t *testing.T) {
	promptPath := filepath.Join(t.TempDir(), "test.md")
	require.NoError(t, os.WriteFile(promptPath, []byte("You are a helpful assistant."), 0644))

	var receivedBody map[string]interface{}
	installFakeOpenAI(t, func(r *http.Request) *http.Response {
		assert.Equal(t, "/v1/chat/completions", r.URL.Path)
		assert.Equal(t, "POST", r.Method)
		require.NoError(t, json.NewDecoder(r.Body).Decode(&receivedBody))

		return jsonResponse(map[string]interface{}{
			"id":      "chatcmpl-test",
			"object":  "chat.completion",
			"created": 1700000000,
			"model":   "test-model",
			"choices": []map[string]interface{}{
				{
					"index": 0,
					"message": map[string]interface{}{
						"role":    "assistant",
						"content": "## Result\n\nHere is the output.",
					},
					"finish_reason": "stop",
				},
			},
		})
	})

	// The base URL is irrelevant because the roundtripper intercepts
	// every request — but we still pass a realistic one so the path
	// assertion above matches what a real caller would produce.
	result, err := callOpenAI(context.Background(), "http://fake.invalid/v1", "test-model", promptPath, "test input")
	require.NoError(t, err)
	assert.Equal(t, "## Result\n\nHere is the output.", result)

	// Verify the request had correct model and messages.
	assert.Equal(t, "test-model", receivedBody["model"])
	messages, ok := receivedBody["messages"].([]interface{})
	require.True(t, ok)
	assert.Len(t, messages, 2)
}

// TestCallOpenAI_EmbeddedPrompt covers the embedded:// prompt path that
// runs through readPrompt. Mirrors the embedded-prompt coverage the
// Claude/Gemini/Codex runners have in TestBuildAgentCommand_EmbeddedPrompt —
// without this, the OpenAI runner's embedded-prompt path would be the only
// runner path this PR adds that lacked a test.
func TestCallOpenAI_EmbeddedPrompt(t *testing.T) {
	wantPrompt, err := defaults.FS.ReadFile("prompts/refine.md")
	require.NoError(t, err, "embedded refine.md must load for the test")
	wantPromptStr := string(wantPrompt)

	var receivedBody map[string]interface{}
	installFakeOpenAI(t, func(r *http.Request) *http.Response {
		require.NoError(t, json.NewDecoder(r.Body).Decode(&receivedBody))
		return jsonResponse(map[string]interface{}{
			"id":     "chatcmpl-test",
			"object": "chat.completion",
			"model":  "test-model",
			"choices": []map[string]interface{}{{
				"index":         0,
				"message":       map[string]interface{}{"role": "assistant", "content": "ok"},
				"finish_reason": "stop",
			}},
		})
	})

	_, err = callOpenAI(context.Background(), "http://fake.invalid/v1", "test-model", "embedded://refine.md", "test input")
	require.NoError(t, err)

	// The system message must carry the embedded prompt verbatim — the
	// readPrompt path is the only thing linking "embedded://refine.md"
	// to the actual refine.md bytes.
	messages, ok := receivedBody["messages"].([]interface{})
	require.True(t, ok)
	require.Len(t, messages, 2)
	system, ok := messages[0].(map[string]interface{})
	require.True(t, ok)
	assert.Equal(t, "system", system["role"])
	assert.Equal(t, wantPromptStr, system["content"],
		"system message must hold the embedded prompt content verbatim")
}

// TestBuildResultArticle_PopulatesCategoriesFromGateBody pins the producer
// side of the gate-category routing contract: when a gate prompt emits
// "VERDICT: FAIL\nCATEGORIES: ..." on a FAIL, buildResultArticle must lift
// those categories onto protocol.Article.Categories so FormatArticle writes
// the X-Honeycomb-Gate-Categories header. Without this, the broker fetching
// the article sees empty Categories and gate_category: routing rules stay
// inert — exactly the regression the previous review flagged.
func TestBuildResultArticle_PopulatesCategoriesFromGateBody(t *testing.T) {
	tests := []struct {
		name string
		body string
		want []string
	}{
		{
			name: "review gate fail with single structural category",
			body: "VERDICT: FAIL\nCATEGORIES: verdict_inconsistent\n\n## Deficiencies\n### Verdict Consistency\nScope mismatch.\n",
			want: []string{"verdict_inconsistent"},
		},
		{
			name: "review gate fail with multiple structural categories",
			body: "VERDICT: FAIL\nCATEGORIES: dimensions_missing, lacks_specificity, superficial_review\n",
			want: []string{"dimensions_missing", "lacks_specificity", "superficial_review"},
		},
		{
			name: "refine pass — no CATEGORIES line, Categories nil",
			body: "VERDICT: PASS\n\nSpec is complete.\n",
			want: nil,
		},
		{
			name: "non-gate output without verdict — Categories nil",
			body: "Implementation notes: see files.md\n",
			want: nil,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			art := buildResultArticle(
				"<res@honeycomb.local>",
				"run-test",
				"ticket-test",
				protocol.StageReview,
				"myrepo",
				"<parent@honeycomb.local>",
				"feat/branch",
				"model-x",
				tt.body,
				protocol.StatusComplete,
			)
			assert.Equal(t, tt.want, art.Categories,
				"buildResultArticle must parse CATEGORIES: from the body")

			// Wire-contract check: the header must actually appear in the
			// FormatArticle output when categories are present (and must
			// NOT appear when they're not). This catches drift where the
			// field is set on the struct but the formatter silently drops
			// it.
			raw, err := protocol.FormatArticle(art)
			require.NoError(t, err)
			if len(tt.want) == 0 {
				assert.NotContains(t, raw, protocol.HeaderGateCategories+":",
					"FormatArticle must omit the header when there are no categories")
				return
			}
			assert.Contains(t, raw, protocol.HeaderGateCategories+": "+strings.Join(tt.want, ","),
				"FormatArticle must emit X-Honeycomb-Gate-Categories with comma-joined tokens")
		})
	}
}

// TestBuildResultArticle_PopulatesKnowledgeTypeFromCompoundBody pins the
// producer side of the typed-knowledge contract: when the compound prompt
// emits `KNOWLEDGE_TYPE: Pattern|Trap|ArchitecturalTruth` at the top of a
// knowledge article, buildResultArticle must lift that tag onto
// protocol.Article.KnowledgeType so FormatArticle writes the
// X-Honeycomb-Knowledge-Type header. Without this, the knowledge fetcher's
// XHDR filter never sees the header on production articles and the
// typed-article half of hc-pbb.3 stays aspirational.
//
// Non-compound stages must NOT have a KnowledgeType even if the token
// appears in their body — a refine or review article is not knowledge.
func TestBuildResultArticle_PopulatesKnowledgeTypeFromCompoundBody(t *testing.T) {
	tests := []struct {
		name  string
		stage protocol.Stage
		body  string
		want  string
	}{
		{
			name:  "compound single Pattern article",
			stage: protocol.StageCompound,
			body:  "KNOWLEDGE_TYPE: Pattern\n\n### Pattern: Scripted NNTP fakes\n**Context:** hermetic tests.\n",
			want:  protocol.KnowledgeTypePattern,
		},
		{
			name:  "compound single Trap article",
			stage: protocol.StageCompound,
			body:  "KNOWLEDGE_TYPE: Trap\n\n### Trap: Resolver Starvation\n**Context:** context deadline.\n",
			want:  protocol.KnowledgeTypeTrap,
		},
		{
			name:  "compound single ArchitecturalTruth article",
			stage: protocol.StageCompound,
			body:  "KNOWLEDGE_TYPE: ArchitecturalTruth\n\n### ArchitecturalTruth: Broker owns NNTP dial\n",
			want:  protocol.KnowledgeTypeArchitecturalTruth,
		},
		{
			name:  "compound lowercase value canonicalizes",
			stage: protocol.StageCompound,
			body:  "KNOWLEDGE_TYPE: pattern\n\n### Pattern: foo\n",
			want:  protocol.KnowledgeTypePattern,
		},
		{
			name:  "compound multi-article body uses first KNOWLEDGE_TYPE",
			stage: protocol.StageCompound,
			body:  "KNOWLEDGE_TYPE: Pattern\n### Pattern: A\n---\nKNOWLEDGE_TYPE: Trap\n### Trap: B\n",
			want:  protocol.KnowledgeTypePattern,
		},
		{
			name:  "compound empty body leaves KnowledgeType empty",
			stage: protocol.StageCompound,
			body:  "",
			want:  "",
		},
		{
			name:  "compound no KNOWLEDGE_TYPE line leaves KnowledgeType empty",
			stage: protocol.StageCompound,
			body:  "No novel knowledge extracted — implementation matched plan without significant deviations or discoveries.\n",
			want:  "",
		},
		{
			name:  "compound unrecognized value leaves KnowledgeType empty (no bogus tag on wire)",
			stage: protocol.StageCompound,
			body:  "KNOWLEDGE_TYPE: Insight\n\n### Insight: something\n",
			want:  "",
		},
		{
			name:  "refine stage never sets KnowledgeType even when token present",
			stage: protocol.StageRefine,
			body:  "KNOWLEDGE_TYPE: Pattern\n\nSpec body.\n",
			want:  "",
		},
		{
			name:  "review stage never sets KnowledgeType even when token present",
			stage: protocol.StageReview,
			body:  "KNOWLEDGE_TYPE: Trap\nVERDICT: PASS\n",
			want:  "",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			art := buildResultArticle(
				"<res@honeycomb.local>",
				"run-test",
				"ticket-test",
				tt.stage,
				"myrepo",
				"<parent@honeycomb.local>",
				"feat/branch",
				"model-x",
				tt.body,
				protocol.StatusComplete,
			)
			assert.Equal(t, tt.want, art.KnowledgeType,
				"buildResultArticle must parse KNOWLEDGE_TYPE: from compound bodies only")

			// Wire-contract check: the header must actually appear in the
			// FormatArticle output when KnowledgeType is set (and must NOT
			// appear when it isn't). Without this, a field set on the
			// struct but silently dropped by the formatter would be a
			// regression invisible to the struct-level assertion above.
			raw, err := protocol.FormatArticle(art)
			require.NoError(t, err)
			if tt.want == "" {
				assert.NotContains(t, raw, protocol.HeaderKnowledgeType+":",
					"FormatArticle must omit the header when KnowledgeType is empty")
				return
			}
			assert.Contains(t, raw, protocol.HeaderKnowledgeType+": "+tt.want,
				"FormatArticle must emit X-Honeycomb-Knowledge-Type with the canonical value")
		})
	}
}
