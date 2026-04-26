package knowledge

import (
	"context"
	"errors"
)

// Embedder turns a natural-language string into a fixed-dimension
// Vector. Implementations are typically backed by a local model
// server (e.g. Ollama) or a hosted API.
//
// The contract:
//
//   - Embed must return a non-empty vector on success. An empty
//     vector is reserved for the zero value and would corrupt the
//     VectorStore's dimension invariant.
//   - Embed must respect ctx cancellation and deadline. The broker
//     wraps each call in priorArtFetchTimeout (10s) so a wedged
//     embedder can't stall dispatch.
//   - Embed is safe for concurrent use. The broker fans out indexing
//     and retrieval calls from independent goroutines.
type Embedder interface {
	// Embed returns the embedding of text. Returns an error if the
	// model is unreachable, the input is empty, or the response is
	// malformed.
	Embed(ctx context.Context, text string) (Vector, error)
}

// ErrEmptyText is returned by Embedder implementations when called
// with an empty (or whitespace-only) input. The caller should treat
// this as a bug rather than silently produce a zero vector — every
// downstream similarity query against a zero vector would return
// arbitrary results.
var ErrEmptyText = errors.New("knowledge: cannot embed empty text")
