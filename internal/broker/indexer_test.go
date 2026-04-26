package broker

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/theappiary/honeycomb/internal/knowledge"
	"github.com/theappiary/honeycomb/internal/protocol"
)

// fakeIndexerFetcher returns scripted articles by Message-ID. Used
// by indexer tests to drive the fetch path without an NNTP server.
type fakeIndexerFetcher struct {
	mu         sync.Mutex
	byID       map[string]protocol.Article
	fetchErr   error
	fetchCalls int32
	fetchedIDs []string
}

func (f *fakeIndexerFetcher) Fetch(_ context.Context, msgID string) (protocol.Article, error) {
	atomic.AddInt32(&f.fetchCalls, 1)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fetchedIDs = append(f.fetchedIDs, msgID)
	if f.fetchErr != nil {
		return protocol.Article{}, f.fetchErr
	}
	a, ok := f.byID[msgID]
	if !ok {
		return protocol.Article{}, errors.New("not found")
	}
	return a, nil
}

func (f *fakeIndexerFetcher) FetchRecentKnowledge(_ context.Context, _ string, _ int, _ []string) ([]protocol.Article, error) {
	return nil, nil
}

// runIndexer launches the indexer, sends events, gates until each
// event has been observed by the fetcher (or filtered out), then
// cancels the context so the goroutine exits cleanly. Gating on
// fetch calls (rather than only the indexed-set size) lets tests
// that exercise filter / error paths assert behaviour without
// races: filtered events count as "consumed" because they never
// reach the fetcher, so we instead drain the channel before
// cancelling.
func runIndexer(
	t *testing.T,
	idx *KnowledgeIndexer,
	obs *Observer,
	events []BrokerEvent,
	wantFetchCalls int,
	fetcher *fakeIndexerFetcher,
) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)

	done := make(chan struct{})
	go func() {
		_ = idx.Run(ctx)
		close(done)
	}()

	for _, e := range events {
		obs.ch <- e
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		// Drain: wait for the channel to be empty AND the desired
		// number of fetches (if any) to have completed. The channel
		// drain bound covers filtered events that never touch the
		// fetcher; the fetch-call bound covers events that do.
		drained := len(obs.ch) == 0
		fetched := atomic.LoadInt32(&fetcher.fetchCalls) >= int32(wantFetchCalls)
		if drained && fetched {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	<-done
}

// TestKnowledgeIndexer_HappyPath pins the success contract: a clean
// compound completion event triggers Fetch + Embed + Upsert with the
// fetched article body.
func TestKnowledgeIndexer_HappyPath(t *testing.T) {
	const msgID = "<compound-1@honeycomb.local>"
	art := protocol.Article{
		MessageID:     msgID,
		Subject:       "Pattern: foo",
		KnowledgeType: protocol.KnowledgeTypePattern,
		Body:          "knowledge body",
	}
	fetcher := &fakeIndexerFetcher{byID: map[string]protocol.Article{msgID: art}}
	embedder := &knowledge.FakeEmbedder{Vectors: map[string]knowledge.Vector{"knowledge body": {1, 0, 0}}}
	store, err := knowledge.NewMemoryStore("")
	require.NoError(t, err)

	obs := NewObserver(8)
	idx, err := NewKnowledgeIndexer(obs, fetcher, embedder, store)
	require.NoError(t, err)

	runIndexer(t, idx, obs, []BrokerEvent{{
		Type:      EventStageCompleted,
		Stage:     protocol.StageCompound,
		ExitCode:  0,
		MessageID: msgID,
		TaskID:    "run-1",
		TicketID:  "tkt-1",
	}}, 1, fetcher)

	assert.Equal(t, 1, store.Len(), "store should hold exactly one entry")
	assert.Equal(t, int32(1), atomic.LoadInt32(&fetcher.fetchCalls))
}

// TestKnowledgeIndexer_FiltersOutNonCompoundEvents pins that events
// for other stages, gates, or PR lifecycle never reach the embedder.
func TestKnowledgeIndexer_FiltersOutNonCompoundEvents(t *testing.T) {
	fetcher := &fakeIndexerFetcher{byID: map[string]protocol.Article{}}
	embedder := &knowledge.FakeEmbedder{Vectors: map[string]knowledge.Vector{}}
	store, err := knowledge.NewMemoryStore("")
	require.NoError(t, err)

	obs := NewObserver(8)
	idx, err := NewKnowledgeIndexer(obs, fetcher, embedder, store)
	require.NoError(t, err)

	events := []BrokerEvent{
		{Type: EventStageStarted, Stage: protocol.StageCompound, MessageID: "<x>"},
		{Type: EventStageCompleted, Stage: protocol.StageImplement, MessageID: "<y>"},
		{Type: EventStageCompleted, Stage: protocol.StageCompound, ExitCode: 1, MessageID: "<z>"},
		{Type: EventStageCompleted, Stage: protocol.StageCompound, ExitCode: 0, MessageID: "  "},
	}
	runIndexer(t, idx, obs, events, 0, fetcher)

	// 100ms more to be sure no event slipped through.
	time.Sleep(50 * time.Millisecond)
	assert.Equal(t, int32(0), atomic.LoadInt32(&fetcher.fetchCalls), "no fetches should fire for filtered events")
	assert.Zero(t, store.Len())
}

// TestKnowledgeIndexer_SkipsAlreadyIndexed pins idempotency: a
// re-emit of the same completion event (e.g. broker rehydration)
// short-circuits before the embedder round-trip. Without this the
// indexer would burn a fresh Ollama call on every duplicate event.
func TestKnowledgeIndexer_SkipsAlreadyIndexed(t *testing.T) {
	const msgID = "<dupe@honeycomb.local>"
	art := protocol.Article{
		MessageID:     msgID,
		KnowledgeType: protocol.KnowledgeTypePattern,
		Body:          "x",
	}
	fetcher := &fakeIndexerFetcher{byID: map[string]protocol.Article{msgID: art}}
	embedder := &knowledge.FakeEmbedder{Vectors: map[string]knowledge.Vector{"x": {1, 0}}}
	store, err := knowledge.NewMemoryStore("")
	require.NoError(t, err)

	obs := NewObserver(8)
	idx, err := NewKnowledgeIndexer(obs, fetcher, embedder, store)
	require.NoError(t, err)

	events := []BrokerEvent{
		{Type: EventStageCompleted, Stage: protocol.StageCompound, ExitCode: 0, MessageID: msgID},
		{Type: EventStageCompleted, Stage: protocol.StageCompound, ExitCode: 0, MessageID: msgID},
		{Type: EventStageCompleted, Stage: protocol.StageCompound, ExitCode: 0, MessageID: msgID},
	}
	runIndexer(t, idx, obs, events, 1, fetcher)

	// Allow the second/third events to be handled (they should hit
	// the fast-path before reaching the fetcher).
	time.Sleep(50 * time.Millisecond)
	assert.Equal(t, int32(1), atomic.LoadInt32(&fetcher.fetchCalls), "duplicate events must not re-fetch")
	assert.Equal(t, 1, store.Len())
}

// TestKnowledgeIndexer_SwallowsFetchError pins that a fetch failure
// is logged but never escalated — knowledge indexing is advisory.
// The indexer must still process the next event.
func TestKnowledgeIndexer_SwallowsFetchError(t *testing.T) {
	fetcher := &fakeIndexerFetcher{
		byID:     map[string]protocol.Article{},
		fetchErr: errors.New("substrate unreachable"),
	}
	embedder := &knowledge.FakeEmbedder{Vectors: map[string]knowledge.Vector{}}
	store, err := knowledge.NewMemoryStore("")
	require.NoError(t, err)

	obs := NewObserver(8)
	idx, err := NewKnowledgeIndexer(obs, fetcher, embedder, store)
	require.NoError(t, err)

	runIndexer(t, idx, obs, []BrokerEvent{{
		Type:      EventStageCompleted,
		Stage:     protocol.StageCompound,
		ExitCode:  0,
		MessageID: "<fail@honeycomb.local>",
	}}, 1, fetcher)

	time.Sleep(50 * time.Millisecond)
	assert.Equal(t, int32(1), atomic.LoadInt32(&fetcher.fetchCalls))
	assert.Zero(t, store.Len(), "fetch failures must not poison the store")
}

// TestKnowledgeIndexer_SkipsUntypedArticle pins the typed-knowledge
// contract guard: a compound article that didn't follow the prompt's
// X-Honeycomb-Knowledge-Type contract is skipped rather than indexed
// as an uncategorised entry that would smuggle into type-filtered
// searches.
func TestKnowledgeIndexer_SkipsUntypedArticle(t *testing.T) {
	const msgID = "<untyped@honeycomb.local>"
	art := protocol.Article{
		MessageID: msgID,
		Body:      "no type",
		// KnowledgeType deliberately empty.
	}
	fetcher := &fakeIndexerFetcher{byID: map[string]protocol.Article{msgID: art}}
	embedder := &knowledge.FakeEmbedder{Vectors: map[string]knowledge.Vector{"no type": {1}}}
	store, err := knowledge.NewMemoryStore("")
	require.NoError(t, err)

	obs := NewObserver(8)
	idx, err := NewKnowledgeIndexer(obs, fetcher, embedder, store)
	require.NoError(t, err)

	runIndexer(t, idx, obs, []BrokerEvent{{
		Type:      EventStageCompleted,
		Stage:     protocol.StageCompound,
		ExitCode:  0,
		MessageID: msgID,
	}}, 1, fetcher)

	time.Sleep(50 * time.Millisecond)
	assert.Equal(t, int32(1), atomic.LoadInt32(&fetcher.fetchCalls))
	assert.Zero(t, store.Len(), "untyped articles must not be indexed")
}

// TestKnowledgeIndexer_RejectsMissingDeps pins the constructor
// validation: every dependency is required so a misconfigured
// startup path surfaces as an error rather than a nil-pointer
// panic on the first event.
func TestKnowledgeIndexer_RejectsMissingDeps(t *testing.T) {
	obs := NewObserver(1)
	fetcher := &fakeIndexerFetcher{}
	embedder := &knowledge.FakeEmbedder{}
	store, err := knowledge.NewMemoryStore("")
	require.NoError(t, err)

	cases := []struct {
		name     string
		observer *Observer
		fetcher  NNTPFetcher
		embedder knowledge.Embedder
		store    knowledge.VectorStore
	}{
		{"nil observer", nil, fetcher, embedder, store},
		{"nil fetcher", obs, nil, embedder, store},
		{"nil embedder", obs, fetcher, nil, store},
		{"nil store", obs, fetcher, embedder, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := NewKnowledgeIndexer(tc.observer, tc.fetcher, tc.embedder, tc.store)
			require.Error(t, err)
		})
	}
}
