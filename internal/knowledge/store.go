// Package knowledge provides a small abstraction for storing and
// retrieving compound-knowledge articles by semantic similarity.
//
// The package is intentionally narrow:
//
//   - VectorStore persists (Article, Vector) pairs and answers
//     "give me the top-k most similar to this query vector".
//   - Embedder turns natural-language text into a Vector.
//
// A consumer (the broker's KnowledgeIndexer) drives both: when a
// compound-stage article is posted, the indexer embeds the body and
// upserts the (article, vector) pair. When a downstream stage
// requests prior art, the broker embeds the ticket body and asks the
// store for the top-k most similar entries.
//
// The original plan called for a sqlite-vss-backed store. Loading C
// extensions in Go is fragile (it depends on the runtime's sqlite
// build, the extension binary's ABI, and per-platform load paths) and
// would force CGO + a flake.nix dependency on every build. This
// package therefore ships a pure-Go in-memory implementation that
// persists state as a JSON sidecar in the data directory. The
// architectural seam (VectorStore interface) is preserved so a
// future iteration can swap in sqlite-vss, pgvector, or any other
// backend without touching the broker.
package knowledge

import (
	"context"
	"errors"

	"github.com/theappiary/honeycomb/internal/protocol"
)

// Vector is a dense embedding produced by an Embedder. The slice is
// owned by the caller; stores must defensive-copy before persisting.
// All vectors stored together MUST share the same dimension — mixing
// dimensions silently breaks cosine similarity, so VectorStore
// implementations reject the first mismatched Upsert.
type Vector []float32

// Entry is a single (article, vector) pair persisted by VectorStore.
// Article carries the full protocol.Article so retrieval consumers can
// render it verbatim without a second NNTP round-trip; Vector is the
// embedding of Article.Body produced by the Embedder.
type Entry struct {
	Article protocol.Article
	Vector  Vector
}

// SearchResult is a single entry returned by VectorStore.Search,
// annotated with the cosine similarity score (1.0 = identical
// direction, 0.0 = orthogonal, -1.0 = opposite). Higher is more
// similar; results are sorted score-descending.
type SearchResult struct {
	Entry Entry
	Score float32
}

// VectorStore persists embedding entries and answers similarity
// queries. Implementations must be safe for concurrent use: the
// broker's indexer goroutine calls Upsert while dispatch goroutines
// call Search.
//
// Upsert is keyed by Article.MessageID — re-posting the same article
// (e.g. after a re-run of the compound stage) replaces the existing
// entry rather than appending a duplicate. Search ignores entries
// whose vector dimension differs from the query's; a mismatched
// dimension typically means the operator changed embedding models
// without re-indexing, and silently mixing them would produce
// nonsense rankings.
type VectorStore interface {
	// Upsert persists an entry. Returns an error if the entry's
	// MessageID is empty or the vector is nil/empty. Implementations
	// MUST defensive-copy entry.Vector so the caller's buffer can be
	// reused without aliasing the store's state.
	Upsert(ctx context.Context, entry Entry) error

	// Search returns up to k entries ranked by cosine similarity to
	// query. typeFilters narrows the set (matching Article.KnowledgeType
	// case-insensitively); a nil/empty filter matches all types. Returns
	// (nil, nil) when the store is empty — an empty result set is not an
	// error so callers can gracefully degrade to "no prior art". Returns
	// ErrDimensionMismatch when the query vector's dimension differs
	// from the store's established dimension; the caller should re-embed
	// the query with the same model used to populate the store rather
	// than retry.
	Search(ctx context.Context, query Vector, k int, typeFilters []string) ([]SearchResult, error)

	// Close releases any resources held by the store (e.g. file
	// handles, database connections). Safe to call multiple times.
	Close() error
}

// ErrEmptyMessageID is returned by Upsert when the entry's article
// has no MessageID. Indexing without a stable key would silently
// duplicate every re-run of the compound stage, so we fail fast.
var ErrEmptyMessageID = errors.New("knowledge: entry article has empty message id")

// ErrEmptyVector is returned by Upsert when the entry's vector is
// nil or empty. Storing zero-dimension vectors would corrupt the
// dimension-consistency invariant on the next Upsert.
var ErrEmptyVector = errors.New("knowledge: entry vector is empty")

// ErrDimensionMismatch is returned by Upsert when the new entry's
// vector dimension differs from the store's existing dimension. The
// caller should re-index from scratch (same embedding model across
// every entry) rather than try to recover.
var ErrDimensionMismatch = errors.New("knowledge: vector dimension mismatch")

// ErrMalformedSidecar is returned by NewMemoryStore when the on-disk
// sidecar JSON parses but contains a structurally invalid entry —
// e.g. an empty MessageID or a vector whose dimension disagrees with
// the file's header. Loading partial state on a corrupted file would
// silently drop knowledge an operator has every right to expect; we
// fail fast and let the operator decide whether to delete the
// sidecar and re-index.
var ErrMalformedSidecar = errors.New("knowledge: malformed sidecar")
