package knowledge

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// OllamaEmbedder calls a local Ollama server's /api/embeddings
// endpoint to turn text into a vector. The default endpoint
// (http://127.0.0.1:11434) and model (nomic-embed-text) match
// Ollama's documented defaults; deployments with a different
// embedding model just override the Model field at construction.
type OllamaEmbedder struct {
	endpoint string
	model    string
	client   *http.Client
}

// OllamaOption configures an OllamaEmbedder.
type OllamaOption func(*OllamaEmbedder)

// WithOllamaEndpoint overrides the API base URL. The default is
// "http://127.0.0.1:11434". Trailing slashes are trimmed.
func WithOllamaEndpoint(endpoint string) OllamaOption {
	return func(o *OllamaEmbedder) {
		if e := strings.TrimSpace(endpoint); e != "" {
			o.endpoint = strings.TrimRight(e, "/")
		}
	}
}

// WithOllamaModel overrides the embedding model. The default is
// "nomic-embed-text". The model must already be pulled on the
// server (`ollama pull <model>`) — this client doesn't auto-pull.
func WithOllamaModel(model string) OllamaOption {
	return func(o *OllamaEmbedder) {
		if m := strings.TrimSpace(model); m != "" {
			o.model = m
		}
	}
}

// WithOllamaHTTPClient injects an *http.Client. The default has a
// 30s overall timeout; the Embed call additionally honours ctx, so
// the broker's 10s priorArtFetchTimeout dominates in practice. Tests
// pass a recording client to assert on request shape without a real
// server.
func WithOllamaHTTPClient(c *http.Client) OllamaOption {
	return func(o *OllamaEmbedder) {
		if c != nil {
			o.client = c
		}
	}
}

// NewOllamaEmbedder constructs an OllamaEmbedder. With no options it
// targets a local server at http://127.0.0.1:11434 using the
// nomic-embed-text model and a 30s HTTP client timeout.
func NewOllamaEmbedder(opts ...OllamaOption) *OllamaEmbedder {
	o := &OllamaEmbedder{
		endpoint: "http://127.0.0.1:11434",
		model:    "nomic-embed-text",
		client:   &http.Client{Timeout: 30 * time.Second},
	}
	for _, opt := range opts {
		opt(o)
	}
	return o
}

// Embed implements Embedder. Returns ErrEmptyText for whitespace-only
// input. Wraps every transport error with the Ollama URL so
// operators can distinguish "wrong endpoint" from "model missing"
// from "server down".
func (o *OllamaEmbedder) Embed(ctx context.Context, text string) (Vector, error) {
	if strings.TrimSpace(text) == "" {
		return nil, ErrEmptyText
	}

	url := o.endpoint + "/api/embeddings"
	body, err := json.Marshal(ollamaRequest{Model: o.model, Prompt: text})
	if err != nil {
		return nil, fmt.Errorf("ollama: encode request: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("ollama: build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	resp, err := o.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("ollama: post %s: %w", url, err)
	}
	defer resp.Body.Close() //nolint:errcheck // response body close error is non-actionable

	if resp.StatusCode != http.StatusOK {
		// Read up to a few KB of the error body so the caller's log
		// can carry Ollama's diagnostic without unbounded growth on
		// a server that streams an HTML stack trace.
		preview, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, fmt.Errorf("ollama: %s returned %d: %s", url, resp.StatusCode, strings.TrimSpace(string(preview)))
	}

	var parsed ollamaResponse
	if err := json.NewDecoder(resp.Body).Decode(&parsed); err != nil {
		return nil, fmt.Errorf("ollama: decode response: %w", err)
	}
	if len(parsed.Embedding) == 0 {
		return nil, fmt.Errorf("ollama: %s returned empty embedding for model %q", url, o.model)
	}

	v := make(Vector, len(parsed.Embedding))
	for i, x := range parsed.Embedding {
		v[i] = float32(x)
	}
	return v, nil
}

type ollamaRequest struct {
	Model  string `json:"model"`
	Prompt string `json:"prompt"`
}

// ollamaResponse covers the documented /api/embeddings response shape.
// We accept float64 here because Ollama emits JSON numbers; we narrow
// to float32 in Embed so the rest of the package is consistently
// float32 (memory/ops on knowledge-base-sized vectors are noticeably
// cheaper in 32-bit).
type ollamaResponse struct {
	Embedding []float64 `json:"embedding"`
}

// Compile-time assurance OllamaEmbedder implements Embedder.
var _ Embedder = (*OllamaEmbedder)(nil)
