package knowledge

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/theappiary/honeycomb/internal/protocol"
)

func mkArt(id, knowledgeType string) protocol.Article {
	return protocol.Article{
		MessageID:     "<" + id + "@honeycomb.local>",
		Subject:       knowledgeType + ": " + id,
		KnowledgeType: knowledgeType,
		Body:          "body for " + id,
	}
}

// TestMemoryStore_UpsertSearch_OrdersByCosine pins the core ranking
// contract: a query vector closer (in cosine sense) to one stored
// vector than another must rank that entry first. Vectors are tiny
// 3-dim so the math is trivially auditable.
func TestMemoryStore_UpsertSearch_OrdersByCosine(t *testing.T) {
	s, err := NewMemoryStore("")
	require.NoError(t, err)

	ctx := t.Context()
	require.NoError(t, s.Upsert(ctx, ArticleEntry(mkArt("near", "Pattern"), Vector{1, 0, 0})))
	require.NoError(t, s.Upsert(ctx, ArticleEntry(mkArt("far", "Pattern"), Vector{0, 1, 0})))

	got, err := s.Search(ctx, Vector{1, 0, 0}, 10, nil)
	require.NoError(t, err)
	require.Len(t, got, 2)
	assert.Equal(t, "<near@honeycomb.local>", got[0].Entry.Article.MessageID)
	assert.Equal(t, "<far@honeycomb.local>", got[1].Entry.Article.MessageID)
	assert.InDelta(t, 1.0, got[0].Score, 1e-6)
	assert.InDelta(t, 0.0, got[1].Score, 1e-6)
}

// TestMemoryStore_UpsertReplacesByMessageID pins idempotency: a
// re-posted article with the same Message-ID overwrites the prior
// entry rather than duplicating it. Without this, every retry of the
// compound stage would inflate the index.
func TestMemoryStore_UpsertReplacesByMessageID(t *testing.T) {
	s, err := NewMemoryStore("")
	require.NoError(t, err)

	ctx := t.Context()
	a := mkArt("dup", "Pattern")
	a.Body = "first"
	require.NoError(t, s.Upsert(ctx, ArticleEntry(a, Vector{1, 0})))
	a.Body = "second"
	require.NoError(t, s.Upsert(ctx, ArticleEntry(a, Vector{0, 1})))

	assert.Equal(t, 1, s.Len(), "Upsert must replace by Message-ID, not append")

	got, err := s.Search(ctx, Vector{0, 1}, 10, nil)
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, "second", got[0].Entry.Article.Body, "second Upsert must win")
}

// TestMemoryStore_SearchTypeFilter pins the type-filter contract: a
// non-nil filter excludes entries whose KnowledgeType doesn't match
// (case-insensitive).
func TestMemoryStore_SearchTypeFilter(t *testing.T) {
	s, err := NewMemoryStore("")
	require.NoError(t, err)

	ctx := t.Context()
	require.NoError(t, s.Upsert(ctx, ArticleEntry(mkArt("p1", "Pattern"), Vector{1, 0})))
	require.NoError(t, s.Upsert(ctx, ArticleEntry(mkArt("t1", "Trap"), Vector{1, 0})))

	got, err := s.Search(ctx, Vector{1, 0}, 10, []string{"PATTERN"})
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, "<p1@honeycomb.local>", got[0].Entry.Article.MessageID)
}

// TestMemoryStore_RejectsEmptyMessageID pins the upsert validation:
// a vector without a stable key would silently duplicate every
// re-run of the compound stage.
func TestMemoryStore_RejectsEmptyMessageID(t *testing.T) {
	s, err := NewMemoryStore("")
	require.NoError(t, err)

	a := protocol.Article{KnowledgeType: "Pattern", Body: "x"}
	err = s.Upsert(t.Context(), ArticleEntry(a, Vector{1, 0}))
	require.ErrorIs(t, err, ErrEmptyMessageID)
}

// TestMemoryStore_RejectsDimensionMismatch pins the dimension
// invariant: every stored vector must share a dimension. Mixing
// dimensions silently corrupts cosine similarity, so the second
// Upsert with a different dimension is rejected.
func TestMemoryStore_RejectsDimensionMismatch(t *testing.T) {
	s, err := NewMemoryStore("")
	require.NoError(t, err)

	ctx := t.Context()
	require.NoError(t, s.Upsert(ctx, ArticleEntry(mkArt("a", "Pattern"), Vector{1, 0, 0})))
	err = s.Upsert(ctx, ArticleEntry(mkArt("b", "Pattern"), Vector{1, 0}))
	require.ErrorIs(t, err, ErrDimensionMismatch)
}

// TestMemoryStore_PersistAndReload pins the sidecar contract: state
// written by one process is recovered by the next. Useful for
// operators who don't want to re-embed the entire knowledge base on
// every honeycomb restart.
func TestMemoryStore_PersistAndReload(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "vectors.json")

	s1, err := NewMemoryStore(path)
	require.NoError(t, err)
	ctx := t.Context()
	require.NoError(t, s1.Upsert(ctx, ArticleEntry(mkArt("a", "Pattern"), Vector{1, 0, 0})))
	require.NoError(t, s1.Upsert(ctx, ArticleEntry(mkArt("b", "Trap"), Vector{0, 1, 0})))
	require.NoError(t, s1.Close())

	s2, err := NewMemoryStore(path)
	require.NoError(t, err)
	assert.Equal(t, 2, s2.Len(), "reloaded store must contain both entries")

	got, err := s2.Search(ctx, Vector{1, 0, 0}, 10, nil)
	require.NoError(t, err)
	require.Len(t, got, 2)
	assert.Equal(t, "<a@honeycomb.local>", got[0].Entry.Article.MessageID)
}

// TestMemoryStore_SearchEmptyStoreReturnsNil pins the no-data
// contract: an empty store returns (nil, nil), not an error. The
// broker's prior-art fetch path treats (nil, nil) as "no prior art"
// and proceeds with the unmodified ticket body.
func TestMemoryStore_SearchEmptyStoreReturnsNil(t *testing.T) {
	s, err := NewMemoryStore("")
	require.NoError(t, err)

	got, err := s.Search(t.Context(), Vector{1, 0}, 10, nil)
	require.NoError(t, err)
	assert.Nil(t, got)
}

// TestMemoryStore_SearchRejectsEmptyQuery pins that a zero-length
// query vector is a programmer error: returning every entry with a
// zero score would be misleading, and ranking against a zero vector
// produces NaN. Fail fast.
func TestMemoryStore_SearchRejectsEmptyQuery(t *testing.T) {
	s, err := NewMemoryStore("")
	require.NoError(t, err)
	require.NoError(t, s.Upsert(t.Context(), ArticleEntry(mkArt("a", "Pattern"), Vector{1, 0})))

	_, err = s.Search(t.Context(), nil, 10, nil)
	require.Error(t, err)
	assert.True(t, errors.Is(err, ErrEmptyVector))
}

// TestMemoryStore_TypeMatcher pins the case-insensitive predicate
// behaviour directly so future refactors can't silently regress
// matching when filters carry mixed case or surrounding whitespace.
func TestMemoryStore_TypeMatcher(t *testing.T) {
	cases := []struct {
		name    string
		filters []string
		input   string
		want    bool
	}{
		{"empty filter matches all", nil, "Pattern", true},
		{"exact match", []string{"Pattern"}, "Pattern", true},
		{"case insensitive", []string{"pattern"}, "PATTERN", true},
		{"trims whitespace", []string{"  Pattern "}, "pattern", true},
		{"rejects mismatch", []string{"Pattern"}, "Trap", false},
		{"multi-filter union", []string{"Pattern", "Trap"}, "Trap", true},
		{"empty filter token still matches all", []string{"  "}, "anything", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := typeMatcher(tc.filters)
			assert.Equal(t, tc.want, m(tc.input))
		})
	}
}

// TestMemoryStore_DefensiveCopy pins that mutating the caller's
// vector after Upsert does not corrupt the stored entry. Without the
// defensive copy in Upsert, a caller reusing a buffer (common in
// tight indexer loops) would silently overwrite earlier rows.
func TestMemoryStore_DefensiveCopy(t *testing.T) {
	s, err := NewMemoryStore("")
	require.NoError(t, err)

	ctx := t.Context()
	v := Vector{1, 0, 0}
	require.NoError(t, s.Upsert(ctx, ArticleEntry(mkArt("a", "Pattern"), v)))
	v[0] = 0
	v[1] = 1 // simulate caller reusing the buffer

	got, err := s.Search(ctx, Vector{1, 0, 0}, 1, nil)
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.InDelta(t, 1.0, got[0].Score, 1e-6, "stored vector must be unaffected by caller mutation")
}

// FakeEmbedder is a deterministic test double exported for use by
// downstream packages (broker, cmd/hc) that need to drive the
// indexing/retrieval seam without standing up a real Ollama server.
//
// The contract is intentionally minimal: each known string maps to a
// fixed vector; unknown inputs return ErrEmptyText so tests fail
// loudly on a typo instead of silently returning a zero vector that
// would corrupt downstream rankings.
type FakeEmbedder struct {
	Vectors map[string]Vector
}

// Embed implements Embedder.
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
