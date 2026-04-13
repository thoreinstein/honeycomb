package main

import (
	"context"
	"os"
	"path/filepath"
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

func TestBuildAgentCommand_Unknown_ReturnsError(t *testing.T) {
	promptPath := filepath.Join(t.TempDir(), "test.md")
	require.NoError(t, os.WriteFile(promptPath, []byte("test prompt"), 0644))

	_, err := buildAgentCommand(context.Background(), "ollama", "", promptPath, "spec input")
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "unsupported runner")
}

func TestBuildAgentCommand_MissingPromptFile(t *testing.T) {
	_, err := buildAgentCommand(context.Background(), "gemini", "", "/nonexistent/prompt.md", "input")
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "read prompt")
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
