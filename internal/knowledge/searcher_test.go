package knowledge

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestSearcher_HappyPath pins the bridge: embed query, hand the
// vector to the store, return the article list ranked by similarity.
func TestSearcher_HappyPath(t *testing.T) {
	store, err := NewMemoryStore("")
	require.NoError(t, err)
	require.NoError(t, store.Upsert(t.Context(), ArticleEntry(mkArt("near", "Pattern"), Vector{1, 0, 0})))
	require.NoError(t, store.Upsert(t.Context(), ArticleEntry(mkArt("far", "Pattern"), Vector{0, 1, 0})))

	emb := &FakeEmbedder{Vectors: map[string]Vector{"x marks the spot": {1, 0, 0}}}
	s, err := NewSearcher(emb, store)
	require.NoError(t, err)

	got, err := s.Search(t.Context(), "x marks the spot", 10, nil)
	require.NoError(t, err)
	require.Len(t, got, 2)
	assert.Equal(t, "<near@honeycomb.local>", got[0].MessageID, "highest cosine entry must be first")
}

// TestSearcher_EmptyQueryReturnsNil pins the no-signal contract.
// The broker hands the ticket body straight through; a brand-new
// empty ticket should degrade to "no prior art" rather than error.
func TestSearcher_EmptyQueryReturnsNil(t *testing.T) {
	store, err := NewMemoryStore("")
	require.NoError(t, err)
	emb := &FakeEmbedder{}
	s, err := NewSearcher(emb, store)
	require.NoError(t, err)

	got, err := s.Search(t.Context(), "", 10, nil)
	require.NoError(t, err)
	assert.Nil(t, got)
}

// TestSearcher_PropagatesEmbedderError pins that an embedder failure
// is wrapped with operation context. The broker uses the wrapped
// error to log a WARN and fall back to recency.
func TestSearcher_PropagatesEmbedderError(t *testing.T) {
	store, err := NewMemoryStore("")
	require.NoError(t, err)
	emb := &FakeEmbedder{Vectors: map[string]Vector{}} // no entries → ErrEmptyText
	s, err := NewSearcher(emb, store)
	require.NoError(t, err)

	_, err = s.Search(t.Context(), "unknown", 10, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "embed")
}

// TestSearcher_RejectsNilDeps pins constructor validation: a nil
// embedder or store would crash on the first call, so we surface
// the misconfiguration immediately.
func TestSearcher_RejectsNilDeps(t *testing.T) {
	store, err := NewMemoryStore("")
	require.NoError(t, err)
	emb := &FakeEmbedder{}

	_, err = NewSearcher(nil, store)
	require.Error(t, err)
	_, err = NewSearcher(emb, nil)
	require.Error(t, err)
}

// TestSearcher_LimitZeroReturnsNil pins that a non-positive limit is
// treated as "no prior art" rather than embedding the query and
// computing a discarded ranking. The broker's StageKnowledge.Limit
// already guards this on the upstream side, but the searcher should
// be safe to call directly.
func TestSearcher_LimitZeroReturnsNil(t *testing.T) {
	store, err := NewMemoryStore("")
	require.NoError(t, err)
	emb := &FakeEmbedder{Vectors: map[string]Vector{"q": {1, 0}}}
	s, err := NewSearcher(emb, store)
	require.NoError(t, err)

	got, err := s.Search(t.Context(), "q", 0, nil)
	require.NoError(t, err)
	assert.Nil(t, got)
}
