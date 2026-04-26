package knowledge

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os/exec"
	"strings"
	"time"
)

// OpenAICompatEmbedder calls an OpenAI-compatible /v1/embeddings
// endpoint to turn text into a vector. It is the substrate's only
// production embedder; it talks the standard OpenAI wire format
// (`{"model": "...", "input": "..."}` request, `{"data": [{"embedding":
// [...]}]}` response) and therefore works against:
//
//   - Local backends (Ollama in OpenAI-compat mode, LM Studio, vllm,
//     anything else exposing /v1/embeddings).
//   - Hosted providers (OpenAI, Fireworks, Together, …) when the
//     operator supplies an API key.
//
// Authentication policy: the embedder resolves a credential at
// construction time. If apiKeyHelper is set, the helper command runs
// once and its trimmed stdout becomes the bearer token; otherwise the
// static apiKey is used. An empty resolved key sends no Authorization
// header — local backends accept that, hosted providers will respond
// with 401 and surface a meaningful error preview.
type OpenAICompatEmbedder struct {
	endpoint string
	model    string
	apiKey   string
	client   *http.Client
}

// OpenAICompatOption configures an OpenAICompatEmbedder.
type OpenAICompatOption func(*openAICompatConfig)

// openAICompatConfig collects construction-time options before they
// are baked into the embedder. Holding the static key + helper
// separately here lets NewOpenAICompatEmbedder run the helper once at
// construction (the typical case for hosted providers with rotating
// tokens) without re-running it on every Embed call.
type openAICompatConfig struct {
	endpoint     string
	model        string
	apiKey       string
	apiKeyHelper string
	client       *http.Client
	runHelper    func(ctx context.Context, command string) (string, error)
}

// WithOpenAICompatEndpoint sets the full URL to POST embedding requests
// to. The pipeline wiring is responsible for appending "/v1/embeddings"
// to a host-only base URL before calling NewOpenAICompatEmbedder; this
// option accepts the resolved URL verbatim so tests can target any
// httptest path. Trailing slashes are trimmed defensively.
func WithOpenAICompatEndpoint(endpoint string) OpenAICompatOption {
	return func(c *openAICompatConfig) {
		if e := strings.TrimSpace(endpoint); e != "" {
			c.endpoint = strings.TrimRight(e, "/")
		}
	}
}

// WithOpenAICompatModel overrides the embedding model name. There is
// no default — operators must opt into a model so a deployment never
// silently picks one up the runtime happens to expose.
func WithOpenAICompatModel(model string) OpenAICompatOption {
	return func(c *openAICompatConfig) {
		if m := strings.TrimSpace(model); m != "" {
			c.model = m
		}
	}
}

// WithOpenAICompatAPIKey installs a static bearer token. Local
// backends typically ignore it; hosted providers require it. Empty
// values are ignored so the option is safe to call unconditionally
// from wiring code that may or may not have a key.
func WithOpenAICompatAPIKey(apiKey string) OpenAICompatOption {
	return func(c *openAICompatConfig) {
		if k := strings.TrimSpace(apiKey); k != "" {
			c.apiKey = k
		}
	}
}

// WithOpenAICompatAPIKeyHelper installs a helper command path. The
// constructor runs the command once via the OS shell, captures
// stdout, trims trailing whitespace, and uses the result as the
// bearer token. Helper precedence over the static key follows the
// pattern Anthropic's own SDK uses (apiKeyHelper wins) — operators
// expect the helper to be the authoritative source when both are set.
//
// Empty values are ignored so the option can be passed through from
// configuration without a nil-guard at the call site.
func WithOpenAICompatAPIKeyHelper(helper string) OpenAICompatOption {
	return func(c *openAICompatConfig) {
		if h := strings.TrimSpace(helper); h != "" {
			c.apiKeyHelper = h
		}
	}
}

// WithOpenAICompatHTTPClient injects an *http.Client. The default
// has a 30s overall timeout; the Embed call additionally honours
// ctx, so the broker's priorArtFetchTimeout dominates in practice.
// Tests pass a recording client to assert on request shape without
// a real server.
func WithOpenAICompatHTTPClient(client *http.Client) OpenAICompatOption {
	return func(c *openAICompatConfig) {
		if client != nil {
			c.client = client
		}
	}
}

// withOpenAICompatHelperRunner is unexported because the only consumer
// is the package's own tests — production wiring always uses the OS
// shell via defaultRunHelperCommand. Exporting it would invite
// production callers to bypass the audit-friendly default for no
// concrete benefit.
func withOpenAICompatHelperRunner(runner func(ctx context.Context, command string) (string, error)) OpenAICompatOption {
	return func(c *openAICompatConfig) {
		if runner != nil {
			c.runHelper = runner
		}
	}
}

// NewOpenAICompatEmbedder constructs an OpenAICompatEmbedder. The
// endpoint and model are required: an empty endpoint or model returns
// an error rather than silently producing an embedder that fails
// every call. Authentication resolution happens here so the helper
// runs once per process; a helper failure is fatal so misconfiguration
// surfaces at startup instead of on the first prior-art lookup.
func NewOpenAICompatEmbedder(opts ...OpenAICompatOption) (*OpenAICompatEmbedder, error) {
	cfg := &openAICompatConfig{
		client:    &http.Client{Timeout: 30 * time.Second},
		runHelper: defaultRunHelperCommand,
	}
	for _, opt := range opts {
		opt(cfg)
	}

	if cfg.endpoint == "" {
		return nil, fmt.Errorf("openai-compat: endpoint is required")
	}
	if cfg.model == "" {
		return nil, fmt.Errorf("openai-compat: model is required")
	}

	apiKey := cfg.apiKey
	if cfg.apiKeyHelper != "" {
		// Bound the helper invocation. A 10s ceiling matches the
		// broker's prior-art fetch timeout so a wedged helper can't
		// stall startup beyond the same window a wedged embedder
		// already has at runtime.
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		out, err := cfg.runHelper(ctx, cfg.apiKeyHelper)
		if err != nil {
			return nil, fmt.Errorf("openai-compat: api-key helper %q: %w", cfg.apiKeyHelper, err)
		}
		out = strings.TrimSpace(out)
		if out == "" {
			return nil, fmt.Errorf("openai-compat: api-key helper %q produced empty output", cfg.apiKeyHelper)
		}
		apiKey = out
	}

	return &OpenAICompatEmbedder{
		endpoint: cfg.endpoint,
		model:    cfg.model,
		apiKey:   apiKey,
		client:   cfg.client,
	}, nil
}

// Embed implements Embedder. Returns ErrEmptyText for whitespace-only
// input. Wraps every transport error with the resolved URL so
// operators can distinguish "wrong endpoint" from "model missing"
// from "auth rejected" from "server down".
func (o *OpenAICompatEmbedder) Embed(ctx context.Context, text string) (Vector, error) {
	if strings.TrimSpace(text) == "" {
		return nil, ErrEmptyText
	}

	body, err := json.Marshal(openAICompatRequest{Model: o.model, Input: text})
	if err != nil {
		return nil, fmt.Errorf("openai-compat: encode request: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, o.endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("openai-compat: build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	if o.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+o.apiKey)
	}

	resp, err := o.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("openai-compat: post %s: %w", o.endpoint, err)
	}
	defer resp.Body.Close() //nolint:errcheck // response body close error is non-actionable

	if resp.StatusCode != http.StatusOK {
		// Read up to a few KB of the error body so the caller's log
		// can carry the provider's diagnostic without unbounded growth
		// on a server that streams an HTML stack trace or rate-limit
		// page.
		preview, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, fmt.Errorf("openai-compat: %s returned %d: %s", o.endpoint, resp.StatusCode, strings.TrimSpace(string(preview)))
	}

	var parsed openAICompatResponse
	if err := json.NewDecoder(resp.Body).Decode(&parsed); err != nil {
		return nil, fmt.Errorf("openai-compat: decode response: %w", err)
	}
	if len(parsed.Data) == 0 {
		return nil, fmt.Errorf("openai-compat: %s returned empty data array for model %q", o.endpoint, o.model)
	}
	if len(parsed.Data[0].Embedding) == 0 {
		return nil, fmt.Errorf("openai-compat: %s returned empty embedding for model %q", o.endpoint, o.model)
	}

	v := make(Vector, len(parsed.Data[0].Embedding))
	for i, x := range parsed.Data[0].Embedding {
		v[i] = float32(x)
	}
	return v, nil
}

// openAICompatRequest is the OpenAI /v1/embeddings request shape.
// "input" is the field name OpenAI's API uses; Ollama's native
// /api/embeddings used "prompt", which is the only wire-format
// difference between the two paths.
type openAICompatRequest struct {
	Model string `json:"model"`
	Input string `json:"input"`
}

// openAICompatResponse mirrors the documented /v1/embeddings response.
// We only consume the embedding vector, but parsing the surrounding
// envelope means a misconfigured endpoint that returns a non-OpenAI
// shape (e.g. an HTML error page somehow served as JSON) fails decode
// rather than silently producing a zero vector.
//
// Float64 here matches the wire format; Embed narrows to float32 so
// the rest of the package is consistently float32 (memory + ops on
// knowledge-base-sized vectors are noticeably cheaper in 32-bit).
type openAICompatResponse struct {
	Data []openAICompatDatum `json:"data"`
}

type openAICompatDatum struct {
	Embedding []float64 `json:"embedding"`
}

// defaultRunHelperCommand executes the helper through the user's
// shell. Using `sh -c` matches Anthropic's own apiKeyHelper convention
// (operators write commands like `gh auth token` or `pass show
// fireworks/key`, not bare argv[0]s) and keeps quoting / pipes / env
// expansion working the way operators expect.
func defaultRunHelperCommand(ctx context.Context, command string) (string, error) {
	cmd := exec.CommandContext(ctx, "sh", "-c", command)
	out, err := cmd.Output()
	if err != nil {
		// exec.ExitError carries Stderr; surface it so a misconfigured
		// helper (binary not found, auth failure inside a token-fetch
		// script) is diagnosable from the wrapping error string.
		stderr := ""
		var exitErr *exec.ExitError
		if asExit, ok := err.(*exec.ExitError); ok {
			exitErr = asExit
			stderr = strings.TrimSpace(string(exitErr.Stderr))
		}
		if stderr != "" {
			return "", fmt.Errorf("%w: %s", err, stderr)
		}
		return "", err
	}
	return string(out), nil
}

// Compile-time assurance OpenAICompatEmbedder implements Embedder.
var _ Embedder = (*OpenAICompatEmbedder)(nil)
