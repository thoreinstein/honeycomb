package knowledge

import (
	"context"
	"errors"
	"fmt"

	"github.com/theappiary/honeycomb/internal/protocol"
)

// Searcher composes an Embedder with a VectorStore to satisfy the
// broker's KnowledgeSearcher contract: given a free-text query (the
// ticket body, in production), embed it and return the top-k
// articles by cosine similarity.
//
// This struct is the only piece that bridges the knowledge package
// to a concrete higher-level interface — the broker imports
// knowledge.Searcher (or a fake) by value, not the Embedder /
// VectorStore separately, so callers can reason about a single
// dependency.
type Searcher struct {
	embedder Embedder
	store    VectorStore
}

// NewSearcher constructs a Searcher. Both dependencies are required:
// without an embedder there is no way to turn the query into a
// vector, and without a store there is nothing to search.
func NewSearcher(embedder Embedder, store VectorStore) (*Searcher, error) {
	switch {
	case embedder == nil:
		return nil, errors.New("knowledge: searcher requires an embedder")
	case store == nil:
		return nil, errors.New("knowledge: searcher requires a vector store")
	}
	return &Searcher{embedder: embedder, store: store}, nil
}

// Search embeds query and returns up to `limit` articles ranked by
// cosine similarity. The returned slice carries protocol.Article
// values copied out of the store entries; callers can mutate them
// without aliasing the store's state. typeFilters mirrors
// VectorStore.Search semantics (nil/empty = all types).
//
// Error policy:
//
//   - An empty query returns (nil, nil) rather than an error. The
//     broker calls Search with the ticket body; an empty body is a
//     legitimate "no signal to embed" condition that should degrade
//     to "no prior art" rather than fail dispatch.
//   - Embedder failures are wrapped and returned. The broker logs at
//     WARN and falls back to recency, so the caller's stack is not
//     ambiguous about which step failed.
//   - VectorStore failures are wrapped likewise.
func (s *Searcher) Search(ctx context.Context, query string, limit int, typeFilters []string) ([]protocol.Article, error) {
	if query == "" || limit <= 0 {
		return nil, nil
	}

	vec, err := s.embedder.Embed(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("knowledge searcher embed: %w", err)
	}
	results, err := s.store.Search(ctx, vec, limit, typeFilters)
	if err != nil {
		return nil, fmt.Errorf("knowledge searcher search: %w", err)
	}
	if len(results) == 0 {
		return nil, nil
	}
	out := make([]protocol.Article, 0, len(results))
	for _, r := range results {
		out = append(out, r.Entry.Article)
	}
	return out, nil
}
