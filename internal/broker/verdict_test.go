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
	art, ok := m.articles[messageID]
	if !ok {
		return protocol.Article{}, fmt.Errorf("article not found")
	}
	return art, nil
}

type verdictMockEvaluator struct{}

func (e *verdictMockEvaluator) Evaluate(stage protocol.Stage, exitCode int) (protocol.Stage, string, bool) {
	if stage == protocol.StageReview {
		return protocol.StageImplement, "review failed", true
	}
	if stage == protocol.StageRefine {
		return protocol.StageAnalyze, "next", true
	}
	return "", "", false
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
			WithGateCommand(func(stage protocol.Stage, taskID string) (string, []string) {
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
			WithGateCommand(func(stage protocol.Stage, taskID string) (string, []string) {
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
			WithGateCommand(func(stage protocol.Stage, taskID string) (string, []string) {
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
			WithGateCommand(func(stage protocol.Stage, taskID string) (string, []string) {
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
