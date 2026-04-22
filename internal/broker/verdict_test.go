package broker

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/theappiary/honeycomb/internal/broker/process"
	"github.com/theappiary/honeycomb/internal/protocol"
)

type mockFetcher struct {
	articles map[string]protocol.Article
}

func (m *mockFetcher) Fetch(ctx context.Context, messageID string) (protocol.Article, error) {
	if m.articles == nil {
		// nil articles map = always return FAIL verdict (used by retry cap test).
		return protocol.Article{Body: "VERDICT: FAIL\nSomething is wrong."}, nil
	}
	art, ok := m.articles[messageID]
	if !ok {
		return protocol.Article{}, fmt.Errorf("article not found")
	}
	return art, nil
}

// FetchRecentKnowledge satisfies NNTPFetcher for verdict-routing tests,
// which never exercise the knowledge fetch path. Returning an empty
// slice is enough — no test depends on the value, only on the type.
func (m *mockFetcher) FetchRecentKnowledge(_ context.Context, _ string, _ int, _ []string) ([]protocol.Article, error) {
	return nil, nil
}

type verdictMockEvaluator struct{}

func (e *verdictMockEvaluator) Evaluate(stage protocol.Stage, exitCode int, categories []string) (protocol.Stage, string, bool) {
	if stage == protocol.StageReview {
		return protocol.StageImplement, "review failed", true
	}
	if stage == protocol.StageRefine {
		return protocol.StageAnalyze, "next", true
	}
	return "", "", false
}

func TestVerdictRouting_SetsGateRejected(t *testing.T) {
	// Verifies that the verdict interceptor sets gateRejected = true,
	// preventing the bottom routing path from double-firing, and that
	// the retry count is enforced.
	stages := []protocol.Stage{
		protocol.StageRefine,
		protocol.StageAnalyze,
		protocol.StageImplement,
		protocol.StageReview,
		protocol.StageCompound,
	}
	successors := map[protocol.Stage]protocol.Stage{
		protocol.StageRefine:    protocol.StageAnalyze,
		protocol.StageAnalyze:   protocol.StageImplement,
		protocol.StageImplement: protocol.StageReview,
		protocol.StageReview:    protocol.StageCompound,
	}

	procMgr := process.NewManager()
	fetcher := &mockFetcher{} // nil articles = always returns FAIL verdict
	evaluator := &verdictMockEvaluator{}

	implementCount := 0
	b := NewBroker(procMgr, stages).
		WithSuccessors(successors).
		WithRouteEvaluator(evaluator).
		WithNNTPFetcher(fetcher).
		WithMaxRetries(func(s protocol.Stage) int { return 2 }).
		WithEntry(protocol.StageReview).
		WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
			if stage == protocol.StageImplement {
				implementCount++
			}
			return "true", nil
		}).
		WithGateCommand(func(stage protocol.Stage, gateIndex int, taskID string) (string, []string) {
			if stage == protocol.StageReview {
				return "true", nil // gate approves but verdict will be FAIL
			}
			return "", nil
		})

	taskID, err := b.Submit(context.Background(), "ticket-retry-cap")
	require.NoError(t, err)

	// Pre-set the stageResultIDs so the verdict interceptor has something to fetch.
	resID := protocol.NewMessageID()
	b.mu.Lock()
	b.stageResultIDs[taskID] = resID
	b.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err = b.Run(ctx)
	assert.Error(t, err, "should fail after retries exhausted")
	// Entry is review, so implement is only reached via verdict re-routing.
	// With maxRetries=2, we get exactly 2 re-routes to implement before exhaustion.
	assert.Greater(t, implementCount, 0, "verdict routing should dispatch implement at least once")
	assert.Equal(t, 2, implementCount,
		"verdict routing should respect maxRetries (expected exactly 2 implement re-routes, got %d)", implementCount)
}

// TestVerdictRouting_UsesTargetStageMaxRetries pins the hc-5wa fix:
// when a gate FAIL routes back to implement, the broker must consult
// the TARGET stage's max_retries (implement), not the source stage's
// (review). With implement capped at 5 and everything else at 2, the
// loop must run implement 5 times — proving the stage-level override
// on the target is what governs, not the default that review would
// fall back to.
func TestVerdictRouting_UsesTargetStageMaxRetries(t *testing.T) {
	stages := []protocol.Stage{
		protocol.StageRefine,
		protocol.StageAnalyze,
		protocol.StageImplement,
		protocol.StageReview,
		protocol.StageCompound,
	}
	successors := map[protocol.Stage]protocol.Stage{
		protocol.StageRefine:    protocol.StageAnalyze,
		protocol.StageAnalyze:   protocol.StageImplement,
		protocol.StageImplement: protocol.StageReview,
		protocol.StageReview:    protocol.StageCompound,
	}

	procMgr := process.NewManager()
	fetcher := &mockFetcher{} // nil articles = always returns FAIL verdict
	evaluator := &verdictMockEvaluator{}

	// The bug this fix addresses: the broker used to consult the source
	// stage (review) for the retry cap, so only the default (2) governed
	// the loop regardless of implement's explicit override. Setting
	// implement=5 here while leaving everything else at 2 makes the bug
	// observable — pre-fix this test would cap at 2 implement re-routes.
	maxRetriesFor := func(s protocol.Stage) int {
		if s == protocol.StageImplement {
			return 5
		}
		return 2
	}

	implementCount := 0
	b := NewBroker(procMgr, stages).
		WithSuccessors(successors).
		WithRouteEvaluator(evaluator).
		WithNNTPFetcher(fetcher).
		WithMaxRetries(maxRetriesFor).
		WithEntry(protocol.StageReview).
		WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
			if stage == protocol.StageImplement {
				implementCount++
			}
			return "true", nil
		}).
		WithGateCommand(func(stage protocol.Stage, gateIndex int, taskID string) (string, []string) {
			if stage == protocol.StageReview {
				return "true", nil // gate approves but verdict fetches as FAIL
			}
			return "", nil
		})

	taskID, err := b.Submit(context.Background(), "ticket-target-cap")
	require.NoError(t, err)

	resID := protocol.NewMessageID()
	b.mu.Lock()
	b.stageResultIDs[taskID] = resID
	b.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	err = b.Run(ctx)
	assert.Error(t, err, "should fail after retries exhausted")
	assert.Equal(t, 5, implementCount,
		"routing to implement must respect implement's cap (5), not review's default (2)")
}

func TestVerdictAwareRouting(t *testing.T) {
	stages := []protocol.Stage{
		protocol.StageRefine,
		protocol.StageAnalyze,
		protocol.StageImplement,
		protocol.StageReview,
		protocol.StageCompound,
	}

	successors := map[protocol.Stage]protocol.Stage{
		protocol.StageRefine:    protocol.StageAnalyze,
		protocol.StageAnalyze:   protocol.StageImplement,
		protocol.StageImplement: protocol.StageReview,
		protocol.StageReview:    protocol.StageCompound,
	}

	t.Run("ReviewFAIL_RoutesToImplement", func(t *testing.T) {
		procMgr := process.NewManager()
		fetcher := &mockFetcher{articles: make(map[string]protocol.Article)}
		evaluator := &verdictMockEvaluator{}

		b := NewBroker(procMgr, stages).
			WithSuccessors(successors).
			WithRouteEvaluator(evaluator).
			WithNNTPFetcher(fetcher).
			WithMaxRetries(func(s protocol.Stage) int { return 1 }).
			WithEntry(protocol.StageReview).
			WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
				return "true", nil
			}).
			WithGateCommand(func(stage protocol.Stage, gateIndex int, taskID string) (string, []string) {
				return "true", nil
			})

		taskID, err := b.Submit(context.Background(), "ticket-1")
		require.NoError(t, err)

		resID := protocol.NewMessageID()
		b.mu.Lock()
		b.stageResultIDs[taskID] = resID
		b.mu.Unlock()

		fetcher.articles[resID] = protocol.Article{
			Body: "Something is wrong.\nVERDICT: FAIL",
		}

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()

		reachedImplement := make(chan struct{})
		b.WithStageCommand(func(stage protocol.Stage, id string) (string, []string) {
			if stage == protocol.StageImplement {
				close(reachedImplement)
				return "sleep", []string{"10"}
			}
			return "true", nil
		})

		done := make(chan error, 1)
		go func() { done <- b.Run(ctx) }()

		select {
		case <-reachedImplement:
			cancel()
			<-done
		case <-ctx.Done():
			t.Fatal("timed out waiting for routing to implement")
		}
	})

	t.Run("ReviewPASS_AdvancesToCompound", func(t *testing.T) {
		procMgr := process.NewManager()
		fetcher := &mockFetcher{articles: make(map[string]protocol.Article)}

		b := NewBroker(procMgr, stages).
			WithSuccessors(successors).
			WithNNTPFetcher(fetcher).
			WithEntry(protocol.StageReview).
			WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
				return "true", nil
			}).
			WithGateCommand(func(stage protocol.Stage, gateIndex int, taskID string) (string, []string) {
				return "true", nil
			})

		taskID, err := b.Submit(context.Background(), "ticket-2")
		require.NoError(t, err)

		resID := protocol.NewMessageID()
		b.mu.Lock()
		b.stageResultIDs[taskID] = resID
		b.mu.Unlock()

		fetcher.articles[resID] = protocol.Article{
			Body: "Everything is fine.\nVERDICT: PASS",
		}

		reachedCompound := make(chan struct{})
		b.WithStageCommand(func(stage protocol.Stage, id string) (string, []string) {
			if stage == protocol.StageCompound {
				close(reachedCompound)
			}
			return "true", nil
		})

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()

		done := make(chan error, 1)
		go func() { done <- b.Run(ctx) }()

		select {
		case <-reachedCompound:
			cancel()
			<-done
		case <-ctx.Done():
			t.Fatal("timed out waiting for advancement to compound")
		}
	})

	t.Run("NoVerdict_AdvancesNormally", func(t *testing.T) {
		procMgr := process.NewManager()
		fetcher := &mockFetcher{articles: make(map[string]protocol.Article)}

		b := NewBroker(procMgr, stages).
			WithSuccessors(successors).
			WithNNTPFetcher(fetcher).
			WithEntry(protocol.StageRefine).
			WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
				return "true", nil
			}).
			WithGateCommand(func(stage protocol.Stage, gateIndex int, taskID string) (string, []string) {
				return "true", nil
			})

		taskID, err := b.Submit(context.Background(), "ticket-3")
		require.NoError(t, err)

		resID := protocol.NewMessageID()
		b.mu.Lock()
		b.stageResultIDs[taskID] = resID
		b.mu.Unlock()

		fetcher.articles[resID] = protocol.Article{
			Body: "Refining stuff.",
		}

		reachedAnalyze := make(chan struct{})
		b.WithStageCommand(func(stage protocol.Stage, id string) (string, []string) {
			if stage == protocol.StageAnalyze {
				close(reachedAnalyze)
			}
			return "true", nil
		})

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()

		done := make(chan error, 1)
		go func() { done <- b.Run(ctx) }()

		select {
		case <-reachedAnalyze:
			cancel()
			<-done
		case <-ctx.Done():
			t.Fatal("timed out waiting for advancement to analyze")
		}
	})

	t.Run("EmptyStageOutput_FailsBeforeGate", func(t *testing.T) {
		procMgr := process.NewManager()
		fetcher := &mockFetcher{articles: make(map[string]protocol.Article)}

		gateDispatched := false
		b := NewBroker(procMgr, stages).
			WithSuccessors(successors).
			WithNNTPFetcher(fetcher).
			WithEntry(protocol.StageRefine).
			WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
				return "true", nil
			}).
			WithGateCommand(func(stage protocol.Stage, gateIndex int, taskID string) (string, []string) {
				if stage == protocol.StageRefine {
					gateDispatched = true
				}
				return "true", nil
			})

		taskID, err := b.Submit(context.Background(), "ticket-empty")
		require.NoError(t, err)

		resID := protocol.NewMessageID()
		b.mu.Lock()
		b.stageResultIDs[taskID] = resID
		b.mu.Unlock()

		// Stage result with empty body.
		fetcher.articles[resID] = protocol.Article{Body: "   \n  \n"}

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()

		err = b.Run(ctx)
		assert.Error(t, err, "should fail when stage produces empty output")
		assert.False(t, gateDispatched, "gate should not dispatch for empty stage output")
	})

	t.Run("GateFails_Retries", func(t *testing.T) {
		procMgr := process.NewManager()

		retryCount := 0
		b := NewBroker(procMgr, stages).
			WithSuccessors(successors).
			WithMaxRetries(func(s protocol.Stage) int { return 2 }).
			WithEntry(protocol.StageReview).
			WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
				if stage == protocol.StageReview {
					retryCount++
				}
				return "true", nil
			}).
			WithGateCommand(func(stage protocol.Stage, gateIndex int, taskID string) (string, []string) {
				return "false", nil // gate process fails
			})

		_, err := b.Submit(context.Background(), "ticket-4")
		require.NoError(t, err)

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()

		err = b.Run(ctx)
		assert.Error(t, err)           // should fail after max retries
		assert.Equal(t, 3, retryCount) // 1 initial + 2 retries
	})
}
