package knowledge

import (
	"errors"
	"os"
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

// TestMemoryStore_PersistOverwritesExistingSidecar pins the
// cross-platform overwrite contract: after a sidecar already exists on
// disk, a subsequent Upsert must replace the file in place (not error,
// not silently no-op). This is the regression case the previous review
// flagged — bare os.Rename on Windows can fail when the destination
// exists, which would mean the second persisted Upsert stops updating
// the sidecar even though Upsert returns nil. We exercise it by
// persisting twice within the same process (each Upsert calls
// persistLocked, so the second Upsert is the first overwrite) and then
// reopening from disk to confirm the second write actually landed.
func TestMemoryStore_PersistOverwritesExistingSidecar(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "vectors.json")

	s1, err := NewMemoryStore(path)
	require.NoError(t, err)
	ctx := t.Context()

	// First Upsert creates the sidecar.
	require.NoError(t, s1.Upsert(ctx, ArticleEntry(mkArt("a", "Pattern"), Vector{1, 0, 0})))
	info1, err := os.Stat(path)
	require.NoError(t, err, "sidecar must exist after first Upsert")

	// Second Upsert against the SAME store with the SAME sidecar must
	// rewrite the file in place. This is the path that previously
	// risked silent failure on Windows; we assert the rewrite succeeds.
	require.NoError(t, s1.Upsert(ctx, ArticleEntry(mkArt("b", "Pattern"), Vector{0, 1, 0})))
	info2, err := os.Stat(path)
	require.NoError(t, err, "sidecar must still exist after overwrite")
	assert.Greater(t, info2.Size(), info1.Size(), "second Upsert must enlarge the sidecar (proves it was rewritten, not skipped)")

	// Third Upsert in a fresh process — guarantees we exercise the
	// overwrite on a sidecar this process did not create. Reopening
	// loads the prior two entries and the third Upsert must replace
	// the file in place again.
	require.NoError(t, s1.Close())
	s2, err := NewMemoryStore(path)
	require.NoError(t, err)
	require.Equal(t, 2, s2.Len(), "reopened store must see both prior entries")
	require.NoError(t, s2.Upsert(ctx, ArticleEntry(mkArt("c", "Pattern"), Vector{0, 0, 1})))
	require.NoError(t, s2.Close())

	// Final verification: a third NewMemoryStore must see all three
	// entries. If the second-process overwrite had silently failed,
	// "c" would be missing.
	s3, err := NewMemoryStore(path)
	require.NoError(t, err)
	assert.Equal(t, 3, s3.Len(), "third entry must persist across the second-process overwrite")

	got, err := s3.Search(ctx, Vector{0, 0, 1}, 1, nil)
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, "<c@honeycomb.local>", got[0].Entry.Article.MessageID, "search must rank the third entry as nearest to its own vector — confirms it actually round-tripped")
}

// TestMemoryStore_LoadRejectsMalformedSidecar pins the loader's
// reject-on-corruption contract that NewMemoryStore documents. The
// previous implementation silently `continue`d past invalid entries,
// which meant a corrupted sidecar booted "successfully" with strictly
// fewer rows than the file claimed — knowledge silently disappeared
// without any operator-visible signal. Each subtest writes a
// hand-crafted sidecar that exercises one rejection path and asserts
// NewMemoryStore returns an ErrMalformedSidecar-wrapped error rather
// than a partially-populated store.
func TestMemoryStore_LoadRejectsMalformedSidecar(t *testing.T) {
	cases := []struct {
		name    string
		content string
	}{
		{
			name:    "non-json bytes",
			content: "this is not valid json{",
		},
		{
			name:    "unsupported version",
			content: `{"version": 999, "dimension": 2, "entries": []}`,
		},
		{
			name: "entry with empty message id",
			content: `{
				"version": 1,
				"dimension": 2,
				"entries": [
					{"Article": {"MessageID": "", "KnowledgeType": "Pattern"}, "Vector": [1, 0]}
				]
			}`,
		},
		{
			name: "entry with whitespace-only message id",
			content: `{
				"version": 1,
				"dimension": 2,
				"entries": [
					{"Article": {"MessageID": "   ", "KnowledgeType": "Pattern"}, "Vector": [1, 0]}
				]
			}`,
		},
		{
			name: "entry vector disagrees with header dimension",
			content: `{
				"version": 1,
				"dimension": 3,
				"entries": [
					{"Article": {"MessageID": "<a@honeycomb.local>", "KnowledgeType": "Pattern"}, "Vector": [1, 0]}
				]
			}`,
		},
		{
			name: "duplicate message ids in same file",
			content: `{
				"version": 1,
				"dimension": 2,
				"entries": [
					{"Article": {"MessageID": "<dup@honeycomb.local>", "KnowledgeType": "Pattern"}, "Vector": [1, 0]},
					{"Article": {"MessageID": "<dup@honeycomb.local>", "KnowledgeType": "Pattern"}, "Vector": [0, 1]}
				]
			}`,
		},
		{
			// Regression cover for the load-time gap that allowed a
			// header with dimension 0 plus entries to slip past
			// validation — the per-entry dimension check used to be
			// gated on `f.Dimension != 0`, so any vector shape was
			// accepted into s.entries. A subsequent Search then
			// panicked in cosine() when the query was longer than the
			// stored vector. Loading must reject this shape outright.
			name: "header dimension 0 with non-empty entries",
			content: `{
				"version": 1,
				"dimension": 0,
				"entries": [
					{"Article": {"MessageID": "<a@honeycomb.local>", "KnowledgeType": "Pattern"}, "Vector": [1, 0, 0]}
				]
			}`,
		},
		{
			// The companion to the case above: a missing "dimension"
			// key in the JSON unmarshals to the Go zero value (0), and
			// the loader must apply the same rejection regardless of
			// whether the key was absent or explicitly set to 0.
			name: "missing dimension field with non-empty entries",
			content: `{
				"version": 1,
				"entries": [
					{"Article": {"MessageID": "<b@honeycomb.local>", "KnowledgeType": "Pattern"}, "Vector": [1, 0]}
				]
			}`,
		},
		{
			// A negative dimension is structurally impossible for a
			// well-formed sidecar (Upsert clamps via len(entry.Vector)
			// which is always >= 0). Reject defensively rather than
			// risk a downstream calculation that assumes a valid
			// dimension count.
			name: "negative header dimension",
			content: `{
				"version": 1,
				"dimension": -1,
				"entries": []
			}`,
		},
		{
			// Empty stored vector against a positive header dimension
			// is the file-format equivalent of the ErrEmptyVector check
			// Upsert performs at write time. Without this rejection,
			// cosine() against an empty vector divides by zero and the
			// dimension-mismatch path would only fire if header
			// validation were skipped entirely.
			name: "entry with empty vector but positive header dimension",
			content: `{
				"version": 1,
				"dimension": 2,
				"entries": [
					{"Article": {"MessageID": "<empty@honeycomb.local>", "KnowledgeType": "Pattern"}, "Vector": []}
				]
			}`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "vectors.json")
			require.NoError(t, os.WriteFile(path, []byte(tc.content), 0o600))

			s, err := NewMemoryStore(path)
			require.Error(t, err, "malformed sidecar must be rejected")
			assert.Nil(t, s, "no partially-populated store may be returned on error")
			assert.True(t, errors.Is(err, ErrMalformedSidecar), "error must wrap ErrMalformedSidecar so callers can branch on it: %v", err)
		})
	}
}

// TestMemoryStore_LoadAcceptsEmptyAndAbsentSidecars pins the two
// non-error boot paths: a missing sidecar (cold start) and an
// empty-bytes sidecar (e.g. a touched-but-never-written file from a
// crashed first run) must both load as "fresh store, zero entries"
// rather than be confused with the malformed cases above.
func TestMemoryStore_LoadAcceptsEmptyAndAbsentSidecars(t *testing.T) {
	t.Run("absent file is fresh start", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "does-not-exist.json")
		s, err := NewMemoryStore(path)
		require.NoError(t, err)
		assert.Equal(t, 0, s.Len())
	})
	t.Run("empty file is fresh start", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "empty.json")
		require.NoError(t, os.WriteFile(path, nil, 0o600))
		s, err := NewMemoryStore(path)
		require.NoError(t, err)
		assert.Equal(t, 0, s.Len())
	})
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
