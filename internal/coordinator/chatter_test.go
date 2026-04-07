package coordinator

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNoopChatter_ReturnsErrNoCoordinator(t *testing.T) {
	c := &NoopChatter{}
	resp, err := c.Chat(context.Background(), ChatRequest{
		Messages: []ChatMessage{{Role: "user", Content: "hello"}},
	})
	require.ErrorIs(t, err, ErrNoCoordinator)
	assert.Nil(t, resp)
}

func TestLoadChatPrompt_Default(t *testing.T) {
	text, err := LoadChatPrompt("")
	require.NoError(t, err)
	assert.Contains(t, text, "Honeycomb")
	assert.NotEmpty(t, text)
}

func TestLoadChatPrompt_CustomPath(t *testing.T) {
	path := filepath.Join(t.TempDir(), "custom.prompt")
	require.NoError(t, os.WriteFile(path, []byte("custom prompt"), 0600))

	text, err := LoadChatPrompt(path)
	require.NoError(t, err)
	assert.Equal(t, "custom prompt", text)
}

func TestLoadChatPrompt_MissingFile(t *testing.T) {
	_, err := LoadChatPrompt("/no/such/file.prompt")
	require.Error(t, err)
}
