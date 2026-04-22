package broker

import (
	"context"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/theappiary/honeycomb/internal/broker/process"
	"github.com/theappiary/honeycomb/internal/broker/task"
	"github.com/theappiary/honeycomb/internal/protocol"
)

// categoryMockEvaluator routes review-stage gate failures based on category.
// Its structural category set mirrors the production rule in
// .honeycomb/pipeline.toml:
//
//	gate_category:verdict_inconsistent,dimensions_missing,lacks_specificity,superficial_review,lint_unreconciled
//
// — any of those routes back to review (structural failure); any other
// non-zero exit routes back to implement (functional failure).
type categoryMockEvaluator struct{}

var structuralReviewCategories = []string{
	"verdict_inconsistent",
	"dimensions_missing",
	"lacks_specificity",
	"superficial_review",
	"lint_unreconciled",
}

func (e *categoryMockEvaluator) Evaluate(stage protocol.Stage, exitCode int, categories []string) (protocol.Stage, string, bool) {
	if stage == protocol.StageReview {
		for _, sc := range structuralReviewCategories {
			if slices.Contains(categories, sc) {
				return protocol.StageReview, "structural failure", true
			}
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

// FetchRecentKnowledge satisfies NNTPFetcher for category-routing tests,
// which never exercise the knowledge fetch path.
func (f *fixedFetcher) FetchRecentKnowledge(_ context.Context, _ string, _ int, _ []string) ([]protocol.Article, error) {
	return nil, nil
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

	// lint_unreconciled is emitted by review-gate.md when the reviewer
	// copies the Pre-Lint findings into ### Lint Results but fails to map
	// them into the dimension sections. It is a reviewer-quality failure,
	// so it must retry review — not fall through to implement.
	t.Run("StructuralFailure_LintUnreconciled_RetriesReview", func(t *testing.T) {
		run(t, protocol.Article{
			Categories: []string{"lint_unreconciled"},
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

// producedGateArticle mirrors cmd/hc/agent.go's postResult exactly: it parses
// CATEGORIES: out of the body, sets it on a fully-populated Article, runs it
// through FormatArticle, and parses the wire text back with ParseArticle.
//
// This is the contract real gate producers go through: body → Article +
// header → NNTP wire text → Article on the broker side. Any drift between
// producer and consumer (missing helper call, missing header, header name
// mismatch) would surface here — unlike a test that just hand-builds a
// protocol.Article with Categories set.
func producedGateArticle(t *testing.T, body string) protocol.Article {
	t.Helper()
	raw := protocol.Article{
		From:       fmt.Sprintf("hc-agent-%s@%s", protocol.StageReview, protocol.MessageIDDomain),
		Newsgroups: protocol.Newsgroup("myrepo", protocol.StageReview),
		Subject:    "[review] run-test complete",
		MessageID:  "<gate-test@honeycomb.local>",
		Date:       time.Now().Format(time.RFC1123Z),
		Stage:      protocol.StageReview,
		RunID:      "run-test",
		TicketID:   "ticket-test",
		Status:     protocol.StatusComplete,
		Repo:       "myrepo",
		Categories: protocol.ParseCategoriesFromBody(body),
		Body:       body,
	}
	formatted, err := protocol.FormatArticle(raw)
	require.NoError(t, err)
	parsed, err := protocol.ParseArticle(formatted)
	require.NoError(t, err)
	return parsed
}

// TestRun_GateFailure_FromRealProducerBody verifies the end-to-end producer
// contract: a review-gate body with a CATEGORIES: line produces an article
// whose round-tripped Categories drive the routing evaluator back to review.
//
// Unlike TestRun_GateFailure_WithCategory_RoutesCorrectly, this test does NOT
// hand-build Article.Categories — it relies on the same helper
// (ParseCategoriesFromBody) and wire format (FormatArticle/ParseArticle) the
// real cmd/hc/agent.go postResult path uses. If a producer forgets to set
// Categories or the wire header is dropped, this test fails even though the
// hand-built one would still pass.
func TestRun_GateFailure_FromRealProducerBody(t *testing.T) {
	stages := []protocol.Stage{protocol.StageImplement, protocol.StageReview}
	successors := map[protocol.Stage]protocol.Stage{
		protocol.StageImplement: protocol.StageReview,
	}

	run := func(t *testing.T, body string, wantCategory string, wantSecondReroute protocol.Stage) {
		t.Helper()
		gateArticle := producedGateArticle(t, body)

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
					return "false", nil
				}
				return "true", nil
			}
			return "true", nil
		})

		_, err := b.Submit(context.Background(), "ticket-cat-real")
		require.NoError(t, err)

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		err = b.Run(ctx)
		assert.NoError(t, err)

		require.GreaterOrEqual(t, len(dispatched), 3, "expected at least 3 stage dispatches")
		assert.Equal(t, protocol.StageImplement, <-dispatched)
		assert.Equal(t, protocol.StageReview, <-dispatched)
		assert.Equal(t, wantSecondReroute, <-dispatched)

		// Sanity-check the wire contract: the gate article actually
		// surfaced the expected category after the round trip. Without
		// this the test could pass for the wrong reason (e.g. evaluator
		// falling through to the exit:nonzero default).
		assert.Contains(t, gateArticle.Categories, wantCategory,
			"gate article should carry %q after FormatArticle/ParseArticle", wantCategory)
	}

	t.Run("StructuralBody_RetriesReview", func(t *testing.T) {
		run(t,
			"VERDICT: FAIL\nCATEGORIES: verdict_inconsistent\n",
			"verdict_inconsistent",
			protocol.StageReview)
	})

	t.Run("StructuralBody_WithDeficiencies_RetriesReview", func(t *testing.T) {
		// Real review-gate output includes a Deficiencies section after the
		// CATEGORIES line. ParseCategoriesFromBody should still pick up the
		// first CATEGORIES line regardless of what follows.
		run(t,
			"VERDICT: FAIL\nCATEGORIES: lacks_specificity, superficial_review\n\n## Deficiencies\n\n### Specificity\nNeeds file:line cites.\n",
			"lacks_specificity",
			protocol.StageReview)
	})

	// End-to-end producer contract for lint_unreconciled: the gate body
	// names the category, ParseCategoriesFromBody extracts it, FormatArticle
	// puts it on the wire, ParseArticle recovers it, and the evaluator must
	// route back to review (not fall through to implement).
	t.Run("StructuralBody_LintUnreconciled_RetriesReview", func(t *testing.T) {
		run(t,
			"VERDICT: FAIL\nCATEGORIES: lint_unreconciled\n\n## Deficiencies\n\n### Lint Reconciliation\nPre-Lint findings were copied verbatim but not mapped into Style.\n",
			"lint_unreconciled",
			protocol.StageReview)
	})
}

// capturingEvaluator records the categories argument it was called with so
// tests can assert the broker actually threaded the fetched article's
// categories through, rather than calling Evaluate(..., nil).
type capturingEvaluator struct {
	target        protocol.Stage
	reason        string
	matched       bool
	gotCategories []string
}

func (c *capturingEvaluator) Evaluate(_ protocol.Stage, _ int, categories []string) (protocol.Stage, string, bool) {
	c.gotCategories = categories
	return c.target, c.reason, c.matched
}

// TestRequestChanges_PassesFetchedCategoriesToEvaluator pins the /changes
// path's producer-to-evaluator wiring: when the operator feedback article
// on the gate slot carries X-Honeycomb-Gate-Categories, broker.RequestChanges
// must fetch it and pass the parsed list to RouteEvaluator.Evaluate — not
// nil, which would make gate_category: rules inert on the manual path.
//
// This directly regresses the bug the previous review flagged:
// internal/broker/broker.go was calling Evaluate(..., nil) in the operator
// path, so /changes could never match structural rules even though the
// automated reject path could.
func TestRequestChanges_PassesFetchedCategoriesToEvaluator(t *testing.T) {
	procMgr := process.NewManager()
	b := NewBroker(procMgr, []protocol.Stage{protocol.StageRefine, protocol.StageAnalyze, protocol.StageReview})
	b = b.WithMaxRetries(func(_ protocol.Stage) int { return 2 })

	evaluator := &capturingEvaluator{
		target:  protocol.StageReview,
		reason:  "structural failure",
		matched: true,
	}
	b = b.WithRouteEvaluator(evaluator)

	// The TUI produces the operator feedback article via
	// protocol.ParseCategoriesFromBody → FormatArticle; the broker fetches
	// it via ParseArticle. Use the same wire round-trip here so the test
	// can only pass when every leg of the chain wires categories through.
	gateID := "<operator-feedback@honeycomb.local>"
	body := "VERDICT: FAIL\nCATEGORIES: verdict_inconsistent\n\nReview keeps contradicting itself."
	raw := protocol.Article{
		From:       "operator@honeycomb.local",
		Newsgroups: protocol.Newsgroup("myrepo", protocol.StageReview),
		Subject:    "[review] run-x gate-review",
		MessageID:  gateID,
		Date:       time.Now().Format(time.RFC1123Z),
		Stage:      protocol.StageReview,
		RunID:      "run-x",
		TicketID:   "ticket-x",
		Status:     protocol.StatusComplete,
		Repo:       "myrepo",
		Categories: protocol.ParseCategoriesFromBody(body),
		Body:       body,
	}
	wire, err := protocol.FormatArticle(raw)
	require.NoError(t, err)
	parsed, err := protocol.ParseArticle(wire)
	require.NoError(t, err)

	b = b.WithNNTPFetcher(&fixedFetcher{article: parsed})

	ctx := context.Background()
	taskID, err := b.Submit(ctx, "ticket-x")
	require.NoError(t, err)

	// Advance through refine → analyze → review so the gate slot sits on
	// review and the evaluator sees a realistic source stage.
	b.mu.Lock()
	tsk := b.tasks[taskID]
	tsk.Transition(task.EventStageStarted)  //nolint:errcheck
	tsk.Transition(task.EventStageComplete) //nolint:errcheck
	tsk.Transition(task.EventStageStarted)  //nolint:errcheck
	tsk.Transition(task.EventStageComplete) //nolint:errcheck
	tsk.Transition(task.EventStageStarted)  //nolint:errcheck
	tsk.Transition(task.EventStageComplete) //nolint:errcheck
	b.gateResultIDs[taskID] = gateID
	b.mu.Unlock()

	err = b.RequestChanges(ctx, taskID)
	require.NoError(t, err)

	assert.Equal(t, []string{"verdict_inconsistent"}, evaluator.gotCategories,
		"RequestChanges must fetch the feedback article and pass its Categories to Evaluate (was nil pre-fix)")
}
