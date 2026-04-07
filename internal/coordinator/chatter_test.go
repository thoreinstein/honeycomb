package coordinator

import (
	"context"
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
