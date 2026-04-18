package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBuildAgentCommand_Claude(t *testing.T) {
	promptPath := filepath.Join(t.TempDir(), "test.md")
	require.NoError(t, os.WriteFile(promptPath, []byte("test prompt"), 0644))

	t.Run("no model", func(t *testing.T) {
		cmd, err := buildAgentCommand(context.Background(), "claude", "", promptPath, "spec input")
		require.NoError(t, err)
		assert.Contains(t, cmd.Args, "claude")
		assert.Contains(t, cmd.Args, "-p")
		assert.Contains(t, cmd.Args, "--system-prompt-file")
		assert.Contains(t, cmd.Args, promptPath)
		assert.Contains(t, cmd.Args, "--dangerously-skip-permissions")
		assert.NotContains(t, cmd.Args, "--model")
		assert.NotNil(t, cmd.Stdin, "claude should receive input on stdin")
	})

	t.Run("with model", func(t *testing.T) {
		cmd, err := buildAgentCommand(context.Background(), "claude", "opus", promptPath, "spec input")
		require.NoError(t, err)
		assert.Contains(t, cmd.Args, "claude")
		assert.Contains(t, cmd.Args, "--model")
		assert.Contains(t, cmd.Args, "opus")
	})
}

func TestBuildAgentCommand_Gemini(t *testing.T) {
	promptPath := filepath.Join(t.TempDir(), "test.md")
	require.NoError(t, os.WriteFile(promptPath, []byte("test prompt"), 0644))

	t.Run("no model", func(t *testing.T) {
		cmd, err := buildAgentCommand(context.Background(), "gemini", "", promptPath, "spec input")
		require.NoError(t, err)
		assert.Contains(t, cmd.Args, "gemini")
		assert.Contains(t, cmd.Args, "--yolo")
		assert.NotContains(t, cmd.Args, "--model")
		assert.NotNil(t, cmd.Stdin, "gemini should receive combined input on stdin")
	})

	t.Run("with model", func(t *testing.T) {
		cmd, err := buildAgentCommand(context.Background(), "gemini", "pro", promptPath, "spec input")
		require.NoError(t, err)
		assert.Contains(t, cmd.Args, "gemini")
		assert.Contains(t, cmd.Args, "--model")
		assert.Contains(t, cmd.Args, "pro")
	})
}

func TestBuildAgentCommand_Codex(t *testing.T) {
	promptPath := filepath.Join(t.TempDir(), "test.md")
	require.NoError(t, os.WriteFile(promptPath, []byte("test prompt"), 0644))

	t.Run("no model", func(t *testing.T) {
		cmd, err := buildAgentCommand(context.Background(), "codex", "", promptPath, "spec input")
		require.NoError(t, err)
		assert.Contains(t, cmd.Args, "codex")
		assert.Contains(t, cmd.Args, "exec")
		assert.NotContains(t, cmd.Args, "--model")
		assert.NotNil(t, cmd.Stdin, "codex should receive combined input on stdin")
	})

	t.Run("with model", func(t *testing.T) {
		cmd, err := buildAgentCommand(context.Background(), "codex", "gpt-4", promptPath, "spec input")
		require.NoError(t, err)
		assert.Contains(t, cmd.Args, "codex")
		assert.Contains(t, cmd.Args, "--model")
		assert.Contains(t, cmd.Args, "gpt-4")
	})
}

func TestBuildAgentCommand_Ollama(t *testing.T) {
	promptPath := filepath.Join(t.TempDir(), "test.md")
	require.NoError(t, os.WriteFile(promptPath, []byte("test prompt"), 0644))

	t.Run("with model", func(t *testing.T) {
		cmd, err := buildAgentCommand(context.Background(), "ollama", "llama3.1:8b", promptPath, "spec input")
		require.NoError(t, err)
		assert.Contains(t, cmd.Args, "ollama")
		assert.Contains(t, cmd.Args, "run")
		assert.Contains(t, cmd.Args, "llama3.1:8b")
		assert.NotNil(t, cmd.Stdin, "ollama should receive combined input on stdin")
	})

	t.Run("no model returns error", func(t *testing.T) {
		_, err := buildAgentCommand(context.Background(), "ollama", "", promptPath, "spec input")
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "requires a model")
	})
}

func TestBuildAgentCommand_Unknown_ReturnsError(t *testing.T) {
	promptPath := filepath.Join(t.TempDir(), "test.md")
	require.NoError(t, os.WriteFile(promptPath, []byte("test prompt"), 0644))

	_, err := buildAgentCommand(context.Background(), "unknown-runner", "", promptPath, "spec input")
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "unsupported runner")
}

func TestBuildAgentCommand_MissingPromptFile(t *testing.T) {
	_, err := buildAgentCommand(context.Background(), "gemini", "", "/nonexistent/prompt.md", "input")
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "read prompt")
}

func TestBuildAgentCommand_EmbeddedPrompt(t *testing.T) {
	t.Run("Gemini with embedded prompt", func(t *testing.T) {
		cmd, err := buildAgentCommand(context.Background(), "gemini", "", "embedded://refine.md", "input")
		require.NoError(t, err)
		assert.Contains(t, cmd.Args, "gemini")
	})

	t.Run("Claude with embedded prompt (temp file)", func(t *testing.T) {
		cmd, err := buildAgentCommand(context.Background(), "claude", "", "embedded://refine.md", "input")
		require.NoError(t, err)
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
		assert.True(t, strings.Contains(finalPath, "hc-prompt-"))

		// Verify temp file exists and has content.
		_, err = os.Stat(finalPath)
		assert.NoError(t, err)
		content, err := os.ReadFile(finalPath)
		assert.NoError(t, err)
		assert.NotEmpty(t, content)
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
		{"backtick-wrapped pass", "the final `VERDICT: PASS` is consistent", false},
		{"backtick-wrapped fail", "the `VERDICT: FAIL` was noted", true},
		{"asterisk-wrapped pass", "**VERDICT: PASS**", false},
		{"conflicting markers", "VERDICT: FAIL\nVERDICT: PASS", true},
		{"conflicting markers reverse", "VERDICT: PASS\nVERDICT: FAIL", true},
		{"multiple passes", "VERDICT: PASS\nVERDICT: APPROVED", false},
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
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/v1/chat/completions", r.URL.Path)
		assert.Equal(t, "POST", r.Method)

		require.NoError(t, json.NewDecoder(r.Body).Decode(&receivedBody))

		w.Header().Set("Content-Type", "application/json")
		require.NoError(t, json.NewEncoder(w).Encode(map[string]interface{}{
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
		}))
	}))
	defer server.Close()

	result, err := callOpenAI(context.Background(), server.URL+"/v1", "test-model", promptPath, "test input")
	require.NoError(t, err)
	assert.Equal(t, "## Result\n\nHere is the output.", result)

	// Verify the request had correct model and messages.
	assert.Equal(t, "test-model", receivedBody["model"])
	messages, ok := receivedBody["messages"].([]interface{})
	require.True(t, ok)
	assert.Len(t, messages, 2)
}
