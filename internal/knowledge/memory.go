package knowledge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"github.com/theappiary/honeycomb/internal/protocol"
)

// MemoryStore is a pure-Go VectorStore that keeps every entry in a
// map keyed by Message-ID and computes cosine similarity by linear
// scan. State is optionally persisted as a JSON sidecar in the data
// directory — every Upsert rewrites the file atomically (write to
// temp + cross-platform replace via renameReplacingExisting) so a
// crash mid-write can't leave a partial state and a second Upsert
// against an already-existing sidecar always overwrites it on every
// platform Honeycomb supports.
//
// For the knowledge-base sizes Honeycomb realistically targets
// (hundreds, maybe low thousands of articles per repo) a linear
// float32 scan is microseconds and the indexing footprint is
// negligible. If a deployment outgrows this, the VectorStore
// interface is the seam to swap in a vss/pgvector backend.
type MemoryStore struct {
	mu        sync.RWMutex
	path      string           // sidecar JSON path; "" disables persistence
	dimension int              // 0 until first Upsert; subsequent Upserts must match
	entries   map[string]Entry // keyed by Article.MessageID
}

// memoryStoreFile is the on-disk shape of a MemoryStore. Versioned so
// future format changes can detect a stale sidecar and refuse to load
// it rather than misinterpret the bytes. The dimension is recorded
// alongside the entries so a sidecar produced with one embedding
// model is rejected against a process configured for a different
// model.
type memoryStoreFile struct {
	Version   int     `json:"version"`
	Dimension int     `json:"dimension"`
	Entries   []Entry `json:"entries"`
}

const memoryStoreFileVersion = 1

// NewMemoryStore returns a MemoryStore backed by an optional sidecar
// at path. Pass "" to disable persistence (tests, ephemeral runs).
// If path exists, it's loaded eagerly so the first Search call
// already sees prior state. A malformed sidecar is rejected with
// an error rather than silently dropping the data — operators want
// to know they're starting empty.
func NewMemoryStore(path string) (*MemoryStore, error) {
	s := &MemoryStore{
		path:    path,
		entries: make(map[string]Entry),
	}
	if path == "" {
		return s, nil
	}
	if err := s.load(); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("knowledge: load %q: %w", path, err)
	}
	return s, nil
}

// Upsert implements VectorStore. See store.go for the contract.
func (s *MemoryStore) Upsert(_ context.Context, entry Entry) error {
	if strings.TrimSpace(entry.Article.MessageID) == "" {
		return ErrEmptyMessageID
	}
	if len(entry.Vector) == 0 {
		return ErrEmptyVector
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.dimension != 0 && len(entry.Vector) != s.dimension {
		return fmt.Errorf("%w: existing=%d new=%d", ErrDimensionMismatch, s.dimension, len(entry.Vector))
	}
	if s.dimension == 0 {
		s.dimension = len(entry.Vector)
	}

	// Defensive copy so the caller can reuse its buffer without
	// aliasing the store's state.
	v := make(Vector, len(entry.Vector))
	copy(v, entry.Vector)
	s.entries[entry.Article.MessageID] = Entry{Article: entry.Article, Vector: v}

	if s.path != "" {
		if err := s.persistLocked(); err != nil {
			return fmt.Errorf("knowledge: persist: %w", err)
		}
	}
	return nil
}

// Search implements VectorStore. See store.go for the contract.
//
// Cosine similarity is computed in float32 across every entry that
// matches the type filter. Results are sorted score-descending and
// truncated to k. A type filter that excludes every entry returns
// no results and no error; callers should treat nil and empty
// result slices equivalently, just as on an empty store.
func (s *MemoryStore) Search(_ context.Context, query Vector, k int, typeFilters []string) ([]SearchResult, error) {
	if len(query) == 0 {
		return nil, ErrEmptyVector
	}
	if k <= 0 {
		return nil, nil
	}

	s.mu.RLock()
	defer s.mu.RUnlock()

	if len(s.entries) == 0 {
		return nil, nil
	}
	if s.dimension != 0 && len(query) != s.dimension {
		return nil, fmt.Errorf("%w: store=%d query=%d", ErrDimensionMismatch, s.dimension, len(query))
	}

	matchType := typeMatcher(typeFilters)
	out := make([]SearchResult, 0, len(s.entries))
	for _, e := range s.entries {
		if !matchType(e.Article.KnowledgeType) {
			continue
		}
		score := cosine(query, e.Vector)
		out = append(out, SearchResult{Entry: e, Score: score})
	}
	sort.Slice(out, func(i, j int) bool {
		// Score-descending; tie-break on MessageID for determinism so
		// snapshot tests aren't flaky on identical embeddings.
		if out[i].Score != out[j].Score {
			return out[i].Score > out[j].Score
		}
		return out[i].Entry.Article.MessageID < out[j].Entry.Article.MessageID
	})
	if len(out) > k {
		out = out[:k]
	}
	return out, nil
}

// Close implements VectorStore. The in-memory store has no
// long-lived resources (the sidecar is closed after each write),
// so Close is a no-op kept for interface symmetry.
func (s *MemoryStore) Close() error { return nil }

// Len reports the current entry count. Useful in tests; not part
// of the VectorStore interface.
func (s *MemoryStore) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.entries)
}

// load reads the sidecar at s.path into s.entries. Caller-managed
// locking: NewMemoryStore is the only caller and it runs before the
// store is exposed to any other goroutine. Returns os.ErrNotExist
// if the sidecar is absent — the caller treats that as "fresh start".
//
// Any structurally invalid entry (empty MessageID, vector whose
// dimension disagrees with the file header, or — critically — a
// header that claims dimension 0 while carrying entries) is fatal:
// the function returns an ErrMalformedSidecar-wrapped error and
// does not populate s.entries. Silently dropping rows OR loading
// rows whose dimension can't be validated would both mean an
// operator boots "successfully" with a store that later panics in
// cosine() when Search reaches an entry whose vector is shorter
// than the query. Persist always writes a positive dimension when
// entries exist (the dimension is captured on first Upsert), so a
// dimension == 0 file with entries can only come from corruption,
// hand-edited JSON, or a partially-written sidecar from an older
// implementation. Operators who need to recover should delete the
// file and let the next compound run re-index.
func (s *MemoryStore) load() error {
	raw, err := os.ReadFile(s.path)
	if err != nil {
		return err
	}
	if len(raw) == 0 {
		return nil // empty file == fresh start
	}
	var f memoryStoreFile
	if err := json.Unmarshal(raw, &f); err != nil {
		return fmt.Errorf("%w: decode: %w", ErrMalformedSidecar, err)
	}
	if f.Version != memoryStoreFileVersion {
		return fmt.Errorf("%w: unsupported version %d (want %d); delete the file to re-index", ErrMalformedSidecar, f.Version, memoryStoreFileVersion)
	}
	if f.Dimension < 0 {
		return fmt.Errorf("%w: header dimension %d is invalid", ErrMalformedSidecar, f.Dimension)
	}
	// A header dimension of 0 is only valid when the file is empty —
	// the persist path captures the dimension on the first Upsert, so
	// any persisted file with rows must carry a positive dimension.
	// Without this guard, the per-entry dimension check below
	// short-circuits (the previous `f.Dimension != 0` gate) and
	// arbitrarily-shaped vectors flow into s.entries, where Search
	// later panics in cosine() when the query is longer than the
	// stored vector.
	if f.Dimension == 0 && len(f.Entries) > 0 {
		return fmt.Errorf("%w: header dimension is 0 but file declares %d entries; delete the file to re-index", ErrMalformedSidecar, len(f.Entries))
	}
	// Validate every entry up front; only commit to s.entries once we
	// know the whole file is well-formed, so a partial load can't leave
	// the store in a half-populated state on the error return.
	loaded := make(map[string]Entry, len(f.Entries))
	for i, e := range f.Entries {
		if strings.TrimSpace(e.Article.MessageID) == "" {
			return fmt.Errorf("%w: entry %d has empty message id", ErrMalformedSidecar, i)
		}
		// f.Dimension is guaranteed positive here (the dimension==0
		// guard above rejected files with entries); any vector whose
		// length disagrees is rejected — including the empty-vector
		// case Upsert already rejects in fresh writes.
		if len(e.Vector) != f.Dimension {
			return fmt.Errorf("%w: entry %d %q has vector dimension %d, header dimension %d", ErrMalformedSidecar, i, e.Article.MessageID, len(e.Vector), f.Dimension)
		}
		if _, dup := loaded[e.Article.MessageID]; dup {
			return fmt.Errorf("%w: entry %d %q duplicates an earlier message id", ErrMalformedSidecar, i, e.Article.MessageID)
		}
		loaded[e.Article.MessageID] = e
	}
	s.dimension = f.Dimension
	s.entries = loaded
	return nil
}

// persistLocked writes the current state to s.path atomically. Caller
// must hold s.mu. The "write temp + rename" pattern means a crash
// mid-write leaves either the previous state or the new state intact;
// readers (load) never see a torn file.
func (s *MemoryStore) persistLocked() error {
	if s.path == "" {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(s.path), 0o755); err != nil {
		return fmt.Errorf("mkdir: %w", err)
	}
	entries := make([]Entry, 0, len(s.entries))
	// Stable sort by Message-ID so the on-disk byte order is
	// deterministic across runs — useful for git-tracked sidecars.
	keys := make([]string, 0, len(s.entries))
	for k := range s.entries {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		entries = append(entries, s.entries[k])
	}

	raw, err := json.MarshalIndent(memoryStoreFile{
		Version:   memoryStoreFileVersion,
		Dimension: s.dimension,
		Entries:   entries,
	}, "", "  ")
	if err != nil {
		return fmt.Errorf("encode: %w", err)
	}

	tmp := s.path + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		return fmt.Errorf("write temp: %w", err)
	}
	if err := renameReplacingExisting(tmp, s.path); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("rename: %w", err)
	}
	return nil
}

// renameReplacingExisting renames src to dst with overwrite semantics
// across platforms. POSIX os.Rename already replaces an existing dst,
// and Windows since Go 1.5 uses MoveFileEx with MOVEFILE_REPLACE_EXISTING
// — but some Windows configurations (antivirus locks, certain network
// filesystems, older builds) have been observed to fail the implicit
// replace, which would mean the second persisted Upsert silently stops
// updating the sidecar. To preserve atomic-overwrite semantics on every
// platform we attempt the direct rename first; on failure we check
// whether dst exists and, if so, remove it and retry once.
//
// There's a brief TOCTOU window between the Stat and the Remove where
// another process could create or delete dst. The MemoryStore is
// single-writer per process and the sidecar path is owned by Honeycomb,
// so the window is theoretical here. The helper mirrors the established
// pattern in internal/nntp/server/spool.go so future refactors can
// hoist a shared utility if a third caller emerges.
func renameReplacingExisting(src, dst string) error {
	err := os.Rename(src, dst)
	if err == nil {
		return nil
	}
	if _, statErr := os.Stat(dst); statErr != nil {
		if errors.Is(statErr, os.ErrNotExist) {
			// Rename failed for some reason other than existing dst —
			// surface the original error.
			return err
		}
		return statErr
	}
	if removeErr := os.Remove(dst); removeErr != nil {
		return removeErr
	}
	return os.Rename(src, dst)
}

// typeMatcher returns a predicate matching Article.KnowledgeType
// against any of filters (case-insensitive). A nil/empty filter
// returns a predicate that matches every type.
func typeMatcher(filters []string) func(string) bool {
	if len(filters) == 0 {
		return func(string) bool { return true }
	}
	wanted := make(map[string]struct{}, len(filters))
	for _, f := range filters {
		f = strings.TrimSpace(strings.ToLower(f))
		if f == "" {
			continue
		}
		wanted[f] = struct{}{}
	}
	if len(wanted) == 0 {
		return func(string) bool { return true }
	}
	return func(t string) bool {
		_, ok := wanted[strings.ToLower(strings.TrimSpace(t))]
		return ok
	}
}

// cosine returns the cosine similarity of a and b, in float32. The
// caller guarantees same-dimension inputs (Search validates this);
// this function does not re-check. A zero-norm input returns 0 to
// avoid NaN poisoning the ranking.
func cosine(a, b Vector) float32 {
	var dot, na, nb float32
	for i := range a {
		dot += a[i] * b[i]
		na += a[i] * a[i]
		nb += b[i] * b[i]
	}
	if na == 0 || nb == 0 {
		return 0
	}
	return dot / float32(math.Sqrt(float64(na))*math.Sqrt(float64(nb)))
}

// Compile-time assurance MemoryStore implements VectorStore.
var _ VectorStore = (*MemoryStore)(nil)

// ArticleEntry is a tiny convenience constructor for tests and the
// indexer that have an Article and a Vector but no Entry literal in
// scope. The vector is referenced (no copy) — Upsert defensive-copies.
func ArticleEntry(a protocol.Article, v Vector) Entry {
	return Entry{Article: a, Vector: v}
}
