package knowledge

import "context"

// FakeEmbedder is a deterministic test double exported for use by
// downstream packages (broker, cmd/hc) that need to drive the
// indexing / retrieval seam without standing up a real Ollama server.
//
// The contract is intentionally minimal: each known string maps to a
// fixed vector; unknown inputs return ErrEmptyText so tests fail
// loudly on a typo instead of silently returning a zero vector that
// would corrupt downstream rankings.
//
// Lives in a non-test file because the broker's tests (in package
// broker, not knowledge) import it. Test-helper symbols sometimes
// belong under build tags, but the cost here is negligible (a tiny
// struct + one method) and the seam stays single-package.
type FakeEmbedder struct {
	Vectors map[string]Vector
}

// Embed implements Embedder. Returns a defensive copy so callers
// that mutate the returned slice don't corrupt the fake's lookup
// table on subsequent calls.
func (f *FakeEmbedder) Embed(_ context.Context, text string) (Vector, error) {
	v, ok := f.Vectors[text]
	if !ok {
		return nil, ErrEmptyText
	}
	out := make(Vector, len(v))
	copy(out, v)
	return out, nil
}

// Compile-time assurance FakeEmbedder implements Embedder.
var _ Embedder = (*FakeEmbedder)(nil)
