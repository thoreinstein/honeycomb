package broker

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/theappiary/honeycomb/internal/knowledge"
	hclog "github.com/theappiary/honeycomb/internal/log"
	"github.com/theappiary/honeycomb/internal/protocol"
)

// indexerFetchTimeout caps the NNTP round-trip used to fetch the
// compound-stage article body for indexing. Aligned with
// priorArtFetchTimeout so a wedged substrate produces a single
// bounded failure per stage event rather than a 30s default ceiling.
const indexerFetchTimeout = 10 * time.Second

// indexerEmbedTimeout caps the embedder call. Local Ollama inference
// on a small embedding model is well under a second; remote
// providers are slower but should still fit in 30s. The upstream
// http.Client may have its own ceiling — whichever is shorter wins.
const indexerEmbedTimeout = 30 * time.Second

// KnowledgeIndexer subscribes to broker events and incrementally
// indexes compound-knowledge articles into a VectorStore so later
// stages can retrieve them by semantic similarity.
//
// Filter contract:
//
//   - Type == EventStageCompleted (success path only)
//   - Stage == StageCompound (only the knowledge-producing stage)
//   - ExitCode == 0 (a failed compound run produced no usable knowledge)
//   - MessageID != "" (we need a wire address to fetch the body)
//   - Article.KnowledgeType != "" (skip non-knowledge runs — the
//     compound prompt's "no novel knowledge extracted" path produces a
//     valid result article whose body is not a knowledge entry)
//
// Failure mode: every step that can fail (Fetch, Embed, Upsert) is
// logged at WARN with the run/message context and then SKIPPED. The
// indexer never fails the pipeline — knowledge indexing is advisory,
// the run's actual output (the NNTP article) is still on the
// substrate even when the vector copy is missing. Operators who want
// to backfill can re-run the indexer over the knowledge group.
type KnowledgeIndexer struct {
	observer *Observer
	fetcher  NNTPFetcher
	embedder knowledge.Embedder
	store    knowledge.VectorStore

	// indexed guards against re-embedding the same article when a
	// stage completion event fires twice (e.g. broker rehydration
	// re-emits a settled state). Keyed by Message-ID; the entry is
	// added on successful Upsert and never cleared, so a single
	// indexer lifetime never re-embeds the same article. A future
	// process restart re-builds the map from scratch but Upsert is
	// idempotent (replace-by-MessageID), so the only cost of a re-emit
	// across restarts is one extra embedder round-trip per article.
	mu      sync.Mutex
	indexed map[string]bool
}

// NewKnowledgeIndexer wires an indexer to a broker's observer
// channel. All dependencies are required:
//
//   - observer: the BrokerEvent stream to subscribe to. Without it
//     Run is a no-op.
//   - fetcher: used to load article bodies by Message-ID. Without it
//     every event would short-circuit on missing content.
//   - embedder: turns body text into a vector. Without it there is
//     no semantic signal to store.
//   - store: persists (article, vector) entries. Without it the work
//     is discarded.
//
// Returns an error rather than panicking so callers (cmd/hc) can
// degrade gracefully — a missing embedder or store at startup
// disables semantic retrieval; the broker's existing recency-based
// fetch path still works.
func NewKnowledgeIndexer(
	observer *Observer,
	fetcher NNTPFetcher,
	embedder knowledge.Embedder,
	store knowledge.VectorStore,
) (*KnowledgeIndexer, error) {
	switch {
	case observer == nil:
		return nil, errors.New("knowledgeindexer: observer is required")
	case fetcher == nil:
		return nil, errors.New("knowledgeindexer: fetcher is required")
	case embedder == nil:
		return nil, errors.New("knowledgeindexer: embedder is required")
	case store == nil:
		return nil, errors.New("knowledgeindexer: store is required")
	}
	return &KnowledgeIndexer{
		observer: observer,
		fetcher:  fetcher,
		embedder: embedder,
		store:    store,
		indexed:  make(map[string]bool),
	}, nil
}

// Run consumes observer events until ctx is cancelled or the
// observer channel closes. Each compound-completion event is
// processed synchronously in this goroutine — embedding is cheap
// compared to broker fan-out and serialising the work avoids racing
// two completions from the same run against each other.
//
// Returns ctx.Err() on cancellation and nil on channel close.
func (k *KnowledgeIndexer) Run(ctx context.Context) error {
	logger := hclog.FromContext(ctx)
	logger.InfoContext(ctx, "knowledge indexer starting")
	defer logger.InfoContext(ctx, "knowledge indexer stopped")

	events := k.observer.Events()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case e, ok := <-events:
			if !ok {
				return nil
			}
			if !shouldIndex(e) {
				continue
			}
			k.handle(ctx, e)
		}
	}
}

// shouldIndex reports whether the event is a clean compound-stage
// completion that warrants indexing. Mirrors PRAutoOpener.shouldHandle
// for the same rationale (cheap synchronous filter, fail-closed on
// missing fields).
func shouldIndex(e BrokerEvent) bool {
	if e.Type != EventStageCompleted {
		return false
	}
	if e.Stage != protocol.StageCompound {
		return false
	}
	if e.ExitCode != 0 {
		return false
	}
	if strings.TrimSpace(e.MessageID) == "" {
		return false
	}
	return true
}

// handle fetches, embeds, and stores the article body for a single
// compound completion event. Errors are logged at WARN and swallowed
// — the pipeline run already shipped the article to the substrate;
// failing to index is a soft degradation.
func (k *KnowledgeIndexer) handle(ctx context.Context, e BrokerEvent) {
	logger := hclog.FromContext(ctx).With(
		hclog.KeyRunID, e.TaskID,
		hclog.KeyTicketID, e.TicketID,
		hclog.KeyStage, string(e.Stage),
		"message_id", e.MessageID,
	)

	// Fast-path: a re-emit of the same completion (e.g. rehydration)
	// hits this map and skips the embedder round-trip. The store's
	// own Upsert is also idempotent, so missing the cache here
	// produces a bigger Ollama bill but no correctness regression.
	k.mu.Lock()
	if k.indexed[e.MessageID] {
		k.mu.Unlock()
		logger.DebugContext(ctx, "knowledge indexer: skipping already-indexed article")
		return
	}
	k.mu.Unlock()

	fetchCtx, cancelFetch := context.WithTimeout(ctx, indexerFetchTimeout)
	art, err := k.fetcher.Fetch(fetchCtx, e.MessageID)
	cancelFetch()
	if err != nil {
		logger.WarnContext(ctx, "knowledge indexer: fetch article failed; skipping",
			hclog.KeyError, err)
		return
	}

	body := strings.TrimSpace(art.Body)
	if body == "" {
		// An empty body is the compound prompt's documented "no novel
		// knowledge extracted" path. Logging at DEBUG keeps the noise
		// down on benign runs while leaving a paper trail when an
		// operator is debugging "why isn't this run in the index?"
		logger.DebugContext(ctx, "knowledge indexer: empty body; skipping")
		return
	}
	if strings.TrimSpace(art.KnowledgeType) == "" {
		// A compound article without a typed classification didn't
		// follow the prompt's contract; indexing it would mix
		// uncategorised entries into the type-filtered search results.
		// Skip with a DEBUG log — the prompt linter and Review stage
		// are the right tools to enforce the contract upstream.
		logger.DebugContext(ctx, "knowledge indexer: untyped article; skipping",
			"subject", art.Subject)
		return
	}

	embedCtx, cancelEmbed := context.WithTimeout(ctx, indexerEmbedTimeout)
	vec, err := k.embedder.Embed(embedCtx, body)
	cancelEmbed()
	if err != nil {
		logger.WarnContext(ctx, "knowledge indexer: embed failed; skipping",
			hclog.KeyError, err)
		return
	}

	if err := k.store.Upsert(ctx, knowledge.ArticleEntry(art, vec)); err != nil {
		logger.WarnContext(ctx, "knowledge indexer: upsert failed; skipping",
			hclog.KeyError, err)
		return
	}

	k.mu.Lock()
	k.indexed[e.MessageID] = true
	k.mu.Unlock()

	logger.InfoContext(ctx, "knowledge indexer: article indexed",
		"knowledge_type", art.KnowledgeType,
		"vector_dim", fmt.Sprintf("%d", len(vec)))
}
