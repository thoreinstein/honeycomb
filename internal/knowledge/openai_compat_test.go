package knowledge

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestOpenAICompatEmbedder_HappyPath pins the success contract: the
// client posts JSON to the configured /v1/embeddings URL with the
// OpenAI request shape (`input`, not `prompt`) and parses the
// `data[0].embedding` envelope into a float32 vector. Uses httptest
// so we exercise the full transport path without a hosted provider.
func TestOpenAICompatEmbedder_HappyPath(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/v1/embeddings", r.URL.Path)
		assert.Equal(t, http.MethodPost, r.Method)
		assert.Equal(t, "application/json", r.Header.Get("Content-Type"))

		raw, _ := io.ReadAll(r.Body)
		var got openAICompatRequest
		require.NoError(t, json.Unmarshal(raw, &got))
		assert.Equal(t, "test-model", got.Model)
		assert.Equal(t, "hello world", got.Input,
			"OpenAI wire format uses `input`, not Ollama's legacy `prompt`")

		_ = json.NewEncoder(w).Encode(openAICompatResponse{
			Data: []openAICompatDatum{{Embedding: []float64{0.1, 0.2, 0.3}}},
		})
	}))
	t.Cleanup(srv.Close)

	e, err := NewOpenAICompatEmbedder(
		WithOpenAICompatEndpoint(srv.URL+"/v1/embeddings"),
		WithOpenAICompatModel("test-model"),
	)
	require.NoError(t, err)
	v, err := e.Embed(t.Context(), "hello world")
	require.NoError(t, err)
	require.Len(t, v, 3)
	assert.InDelta(t, float32(0.1), v[0], 1e-6)
	assert.InDelta(t, float32(0.2), v[1], 1e-6)
	assert.InDelta(t, float32(0.3), v[2], 1e-6)
}

// TestOpenAICompatEmbedder_StaticAPIKeyAttached pins that
// WithOpenAICompatAPIKey installs a Bearer token on every request.
// Hosted providers reject calls without it; a regression here would
// leak through as 401s only at runtime.
func TestOpenAICompatEmbedder_StaticAPIKeyAttached(t *testing.T) {
	var sawAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sawAuth = r.Header.Get("Authorization")
		_ = json.NewEncoder(w).Encode(openAICompatResponse{
			Data: []openAICompatDatum{{Embedding: []float64{1}}},
		})
	}))
	t.Cleanup(srv.Close)

	e, err := NewOpenAICompatEmbedder(
		WithOpenAICompatEndpoint(srv.URL),
		WithOpenAICompatModel("m"),
		WithOpenAICompatAPIKey("sk-static-test"),
	)
	require.NoError(t, err)
	_, err = e.Embed(t.Context(), "x")
	require.NoError(t, err)
	assert.Equal(t, "Bearer sk-static-test", sawAuth)
}

// TestOpenAICompatEmbedder_HelperOverridesStaticKey pins the
// resolution precedence: when both a helper and a static key are
// configured, the helper wins. Operators expect the helper output to
// be authoritative because it is the source of rotating tokens; the
// static key is the development fallback.
func TestOpenAICompatEmbedder_HelperOverridesStaticKey(t *testing.T) {
	var sawAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sawAuth = r.Header.Get("Authorization")
		_ = json.NewEncoder(w).Encode(openAICompatResponse{
			Data: []openAICompatDatum{{Embedding: []float64{1}}},
		})
	}))
	t.Cleanup(srv.Close)

	helper := func(_ context.Context, command string) (string, error) {
		assert.Equal(t, "print-token", command,
			"helper runner must receive the configured command verbatim so operators can debug from the helper invocation")
		// Trailing whitespace is intentional: the constructor must trim
		// it so a `gh auth token` style helper (which prints a newline)
		// produces a clean Bearer header.
		return "sk-helper-rotated\n", nil
	}

	e, err := NewOpenAICompatEmbedder(
		WithOpenAICompatEndpoint(srv.URL),
		WithOpenAICompatModel("m"),
		WithOpenAICompatAPIKey("sk-static-loser"),
		WithOpenAICompatAPIKeyHelper("print-token"),
		withOpenAICompatHelperRunner(helper),
	)
	require.NoError(t, err)
	_, err = e.Embed(t.Context(), "x")
	require.NoError(t, err)
	assert.Equal(t, "Bearer sk-helper-rotated", sawAuth,
		"helper output must override the static key, with whitespace trimmed")
}

// TestOpenAICompatEmbedder_HelperFailureSurfacesAtConstruction pins
// that a misconfigured helper fails fast at construction time rather
// than producing an embedder that 401s on every Embed call. Operators
// expect a startup-time failure when a deployment prerequisite is
// missing.
func TestOpenAICompatEmbedder_HelperFailureSurfacesAtConstruction(t *testing.T) {
	helperErr := errors.New("token-fetch: not authenticated")
	helper := func(_ context.Context, _ string) (string, error) {
		return "", helperErr
	}

	_, err := NewOpenAICompatEmbedder(
		WithOpenAICompatEndpoint("http://example/v1/embeddings"),
		WithOpenAICompatModel("m"),
		WithOpenAICompatAPIKeyHelper("broken-helper"),
		withOpenAICompatHelperRunner(helper),
	)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "broken-helper")
	assert.Contains(t, err.Error(), "not authenticated")
}

// TestOpenAICompatEmbedder_HelperEmptyOutputRejected pins that a
// helper that succeeds but prints nothing is treated as a
// misconfiguration. A blank token would silently degrade to "no
// Authorization header" and 401 against a hosted provider.
func TestOpenAICompatEmbedder_HelperEmptyOutputRejected(t *testing.T) {
	helper := func(_ context.Context, _ string) (string, error) {
		return "   \n\t", nil
	}

	_, err := NewOpenAICompatEmbedder(
		WithOpenAICompatEndpoint("http://example/v1/embeddings"),
		WithOpenAICompatModel("m"),
		WithOpenAICompatAPIKeyHelper("blank-helper"),
		withOpenAICompatHelperRunner(helper),
	)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "empty")
}

// TestOpenAICompatEmbedder_NoAuthHeaderWhenKeyAbsent pins the
// local-backend posture: with no static key and no helper, the
// embedder sends no Authorization header at all. Ollama and LM
// Studio accept that; rejecting the request would force operators to
// invent a fake key.
func TestOpenAICompatEmbedder_NoAuthHeaderWhenKeyAbsent(t *testing.T) {
	var sawAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sawAuth = r.Header.Get("Authorization")
		_ = json.NewEncoder(w).Encode(openAICompatResponse{
			Data: []openAICompatDatum{{Embedding: []float64{1}}},
		})
	}))
	t.Cleanup(srv.Close)

	e, err := NewOpenAICompatEmbedder(
		WithOpenAICompatEndpoint(srv.URL),
		WithOpenAICompatModel("m"),
	)
	require.NoError(t, err)
	_, err = e.Embed(t.Context(), "x")
	require.NoError(t, err)
	assert.Empty(t, sawAuth,
		"local backends accept unauthenticated requests; the embedder must not invent a header")
}

// TestOpenAICompatEmbedder_RejectsEmptyText mirrors the Ollama
// embedder's empty-text guard: a whitespace-only input is a caller
// bug, not a "no signal" condition. Producing a zero vector would
// corrupt downstream similarity rankings.
func TestOpenAICompatEmbedder_RejectsEmptyText(t *testing.T) {
	e, err := NewOpenAICompatEmbedder(
		WithOpenAICompatEndpoint("http://example/v1/embeddings"),
		WithOpenAICompatModel("m"),
	)
	require.NoError(t, err)
	_, err = e.Embed(t.Context(), "   ")
	require.ErrorIs(t, err, ErrEmptyText)
}

// TestOpenAICompatEmbedder_NonOKStatusSurfacesError pins that a 4xx /
// 5xx response is wrapped with the URL and a body preview so
// operators can diagnose the failure (e.g. "API key invalid",
// "model not found", "rate limit exceeded"). Hosted providers carry
// these messages in the response body and the broker logs the
// wrapped error verbatim — losing the body would leave operators
// staring at an opaque "401" with no actionable signal.
func TestOpenAICompatEmbedder_NonOKStatusSurfacesError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":{"message":"Invalid API key"}}`))
	}))
	t.Cleanup(srv.Close)

	e, err := NewOpenAICompatEmbedder(
		WithOpenAICompatEndpoint(srv.URL),
		WithOpenAICompatModel("m"),
	)
	require.NoError(t, err)
	_, err = e.Embed(t.Context(), "x")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "401")
	assert.Contains(t, err.Error(), "Invalid API key")
}

// TestOpenAICompatEmbedder_EmptyDataArrayIsError pins the response-
// shape guard: a 200 response with no data entries is rejected.
// Storing a zero vector would violate the VectorStore dimension
// invariant and silently corrupt similarity rankings.
func TestOpenAICompatEmbedder_EmptyDataArrayIsError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(openAICompatResponse{Data: []openAICompatDatum{}})
	}))
	t.Cleanup(srv.Close)

	e, err := NewOpenAICompatEmbedder(
		WithOpenAICompatEndpoint(srv.URL),
		WithOpenAICompatModel("m"),
	)
	require.NoError(t, err)
	_, err = e.Embed(t.Context(), "x")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "empty")
}

// TestOpenAICompatEmbedder_EmptyEmbeddingIsError covers the case where
// data[0] is present but its embedding slice is empty — a malformed
// response shape that some misbehaving providers emit and that the
// store would silently accept as a zero-dimension vector if not
// rejected here.
func TestOpenAICompatEmbedder_EmptyEmbeddingIsError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(openAICompatResponse{
			Data: []openAICompatDatum{{Embedding: []float64{}}},
		})
	}))
	t.Cleanup(srv.Close)

	e, err := NewOpenAICompatEmbedder(
		WithOpenAICompatEndpoint(srv.URL),
		WithOpenAICompatModel("m"),
	)
	require.NoError(t, err)
	_, err = e.Embed(t.Context(), "x")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "empty embedding")
}

// TestOpenAICompatEmbedder_TrimsTrailingSlash pins the
// WithOpenAICompatEndpoint normalisation: a trailing slash on the
// configured URL must not produce double-slashed request paths. The
// pipeline wiring may glue together strings without a custom Trim, so
// this guard lives at the boundary that actually issues the request.
func TestOpenAICompatEmbedder_TrimsTrailingSlash(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/v1/embeddings", r.URL.Path,
			"trailing slash on endpoint must not double up in the request path")
		_ = json.NewEncoder(w).Encode(openAICompatResponse{
			Data: []openAICompatDatum{{Embedding: []float64{1}}},
		})
	}))
	t.Cleanup(srv.Close)

	e, err := NewOpenAICompatEmbedder(
		WithOpenAICompatEndpoint(srv.URL+"/v1/embeddings/"),
		WithOpenAICompatModel("m"),
	)
	require.NoError(t, err)
	_, err = e.Embed(t.Context(), "x")
	require.NoError(t, err)
}

// TestNewOpenAICompatEmbedder_RequiresEndpointAndModel pins the
// construction-time guards. These are mandatory because the embedder
// has no useful fallback: an empty endpoint produces an immediate
// transport error, an empty model produces an "unknown model"
// response from every backend. Failing fast at construction time
// surfaces the misconfiguration in startup logs alongside the
// pipeline wiring rather than mid-flight on the first compound
// event.
func TestNewOpenAICompatEmbedder_RequiresEndpointAndModel(t *testing.T) {
	t.Run("missing endpoint", func(t *testing.T) {
		_, err := NewOpenAICompatEmbedder(WithOpenAICompatModel("m"))
		require.Error(t, err)
		assert.Contains(t, err.Error(), "endpoint")
	})
	t.Run("missing model", func(t *testing.T) {
		_, err := NewOpenAICompatEmbedder(WithOpenAICompatEndpoint("http://example/v1/embeddings"))
		require.Error(t, err)
		assert.Contains(t, err.Error(), "model")
	})
	t.Run("whitespace-only endpoint and model", func(t *testing.T) {
		_, err := NewOpenAICompatEmbedder(
			WithOpenAICompatEndpoint("   "),
			WithOpenAICompatModel("\t"),
		)
		require.Error(t, err)
		assert.True(t,
			strings.Contains(err.Error(), "endpoint") || strings.Contains(err.Error(), "model"),
			"whitespace-only values must trigger the same guard as empty strings",
		)
	})
}
