package broker

import (
	"context"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/theappiary/honeycomb/internal/broker/process"
	"github.com/theappiary/honeycomb/internal/protocol"
)

// categoryMockEvaluator routes review-stage gate failures based on category:
//   - "verdict_inconsistent" → retry review (structural failure)
//   - any other non-zero exit → back to implement (functional failure)
//
// This mirrors the routing rules a real pipeline would express in TOML.
type categoryMockEvaluator struct{}

func (e *categoryMockEvaluator) Evaluate(stage protocol.Stage, exitCode int, categories []string) (protocol.Stage, string, bool) {
	if stage == protocol.StageReview {
		if slices.Contains(categories, "verdict_inconsistent") {
			return protocol.StageReview, "structural failure", true
		}
		if exitCode != 0 {
			return protocol.StageImplement, "functional failure", true
		}
	}
	return "", "", false
}

// fixedFetcher returns the same article for any message ID. Pre-seeded before
// Run() starts so reads from the broker goroutine race-cleanly with the test
// goroutine — no mid-flight mutation.
type fixedFetcher struct {
	article protocol.Article
}

func (f *fixedFetcher) Fetch(_ context.Context, _ string) (protocol.Article, error) {
	return f.article, nil
}

// TestRun_GateFailure_WithCategory_RoutesCorrectly verifies that the broker
// extracts X-Honeycomb-Gate-Categories from the gate result article and
// passes them to the route evaluator, so structural failures retry the same
// stage while functional failures route upstream.
func TestRun_GateFailure_WithCategory_RoutesCorrectly(t *testing.T) {
	stages := []protocol.Stage{protocol.StageImplement, protocol.StageReview}
	successors := map[protocol.Stage]protocol.Stage{
		protocol.StageImplement: protocol.StageReview,
	}

	// Each case runs against a fresh broker. The fetcher is pre-seeded with
	// the gate article before Run starts; the broker's goroutine only reads
	// it. The gate-attempt counter is atomic so the gate command can decide
	// whether to fail or pass without racing the test goroutine.
	run := func(t *testing.T, gateArticle protocol.Article, wantSecondReroute protocol.Stage) {
		t.Helper()

		procMgr := process.NewManager()
		poster := &mockPoster{}
		fetcher := &fixedFetcher{article: gateArticle}
		evaluator := &categoryMockEvaluator{}

		b := NewBroker(procMgr, stages).
			WithRepo("myrepo").
			WithSuccessors(successors).
			WithNNTPPoster(poster).
			WithNNTPFetcher(fetcher).
			WithRouteEvaluator(evaluator).
			WithMaxRetries(func(stage protocol.Stage) int { return 3 }).
			WithStagePrompt(func(stage protocol.Stage) string { return "stage.md" }).
			WithGatePrompt(func(stage protocol.Stage, gateIndex int) string { return "gate.md" }).
			WithStageRunner(func(stage protocol.Stage) string { return "claude" }).
			WithGateRunner(func(stage protocol.Stage, gateIndex int) string { return "claude" })

		dispatched := make(chan protocol.Stage, 16)
		b.WithStageCommand(func(stage protocol.Stage, _ string) (string, []string) {
			dispatched <- stage
			return "true", nil
		})

		var reviewAttempts int32
		b.WithGateCommand(func(stage protocol.Stage, _ int, _ string) (string, []string) {
			if stage == protocol.StageReview {
				if atomic.AddInt32(&reviewAttempts, 1) == 1 {
					return "false", nil // fail first review gate
				}
				return "true", nil // approve subsequent attempts
			}
			return "true", nil
		})

		_, err := b.Submit(context.Background(), "ticket-cat-test")
		require.NoError(t, err)

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		err = b.Run(ctx)
		assert.NoError(t, err)

		// Required first three dispatches: implement → review → <wantSecondReroute>.
		// The fourth dispatch (review again, after the reroute path completes)
		// is not asserted because the pipeline-completion ordering can vary.
		require.GreaterOrEqual(t, len(dispatched), 3, "expected at least 3 stage dispatches")
		assert.Equal(t, protocol.StageImplement, <-dispatched)
		assert.Equal(t, protocol.StageReview, <-dispatched)
		assert.Equal(t, wantSecondReroute, <-dispatched)
	}

	t.Run("StructuralFailure_RetriesReview", func(t *testing.T) {
		run(t, protocol.Article{
			Categories: []string{"verdict_inconsistent"},
			Body:       "VERDICT: FAIL",
		}, protocol.StageReview)
	})

	t.Run("FunctionalFailure_RoutesToImplement", func(t *testing.T) {
		run(t, protocol.Article{
			Categories: []string{"other_category"},
			Body:       "VERDICT: FAIL",
		}, protocol.StageImplement)
	})
}
