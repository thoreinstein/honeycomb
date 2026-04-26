package knowledge

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestOllamaEmbedder_HappyPath pins the success contract: the client
// posts JSON to /api/embeddings with the configured model and
// returns the parsed float32 vector. Uses httptest so we exercise
// the full transport path without a real Ollama server.
func TestOllamaEmbedder_HappyPath(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/api/embeddings", r.URL.Path)
		assert.Equal(t, http.MethodPost, r.Method)
		assert.Equal(t, "application/json", r.Header.Get("Content-Type"))

		raw, _ := io.ReadAll(r.Body)
		var got ollamaRequest
		require.NoError(t, json.Unmarshal(raw, &got))
		assert.Equal(t, "test-model", got.Model)
		assert.Equal(t, "hello world", got.Prompt)

		_ = json.NewEncoder(w).Encode(ollamaResponse{Embedding: []float64{0.1, 0.2, 0.3}})
	}))
	t.Cleanup(srv.Close)

	e := NewOllamaEmbedder(WithOllamaEndpoint(srv.URL), WithOllamaModel("test-model"))
	v, err := e.Embed(t.Context(), "hello world")
	require.NoError(t, err)
	require.Len(t, v, 3)
	assert.InDelta(t, float32(0.1), v[0], 1e-6)
	assert.InDelta(t, float32(0.2), v[1], 1e-6)
	assert.InDelta(t, float32(0.3), v[2], 1e-6)
}

// TestOllamaEmbedder_RejectsEmptyText pins that whitespace-only input
// fails fast rather than producing a zero vector that would corrupt
// downstream similarity rankings.
func TestOllamaEmbedder_RejectsEmptyText(t *testing.T) {
	e := NewOllamaEmbedder()
	_, err := e.Embed(t.Context(), "   ")
	require.ErrorIs(t, err, ErrEmptyText)
}

// TestOllamaEmbedder_NonOKStatusSurfacesError pins that a 4xx/5xx
// response from Ollama is wrapped with the URL and a body preview so
// operators can diagnose the failure (e.g. "model not pulled").
func TestOllamaEmbedder_NonOKStatusSurfacesError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte("model 'nope' not found"))
	}))
	t.Cleanup(srv.Close)

	e := NewOllamaEmbedder(WithOllamaEndpoint(srv.URL))
	_, err := e.Embed(t.Context(), "x")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "404")
	assert.Contains(t, err.Error(), "model 'nope' not found")
}

// TestOllamaEmbedder_EmptyEmbeddingIsError pins that a successful
// 200 response with an empty embedding array is rejected — storing
// an empty vector would violate the VectorStore dimension invariant.
func TestOllamaEmbedder_EmptyEmbeddingIsError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(ollamaResponse{Embedding: []float64{}})
	}))
	t.Cleanup(srv.Close)

	e := NewOllamaEmbedder(WithOllamaEndpoint(srv.URL))
	_, err := e.Embed(t.Context(), "x")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "empty embedding")
}

// TestOllamaEmbedder_TrimsTrailingSlash pins the WithOllamaEndpoint
// normalisation: a trailing slash on the configured endpoint must
// not produce double-slashed request URLs.
func TestOllamaEmbedder_TrimsTrailingSlash(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// "/api/embeddings", not "//api/embeddings".
		assert.Equal(t, "/api/embeddings", r.URL.Path)
		_ = json.NewEncoder(w).Encode(ollamaResponse{Embedding: []float64{1}})
	}))
	t.Cleanup(srv.Close)

	e := NewOllamaEmbedder(WithOllamaEndpoint(srv.URL + "/"))
	_, err := e.Embed(t.Context(), "x")
	require.NoError(t, err)
}
