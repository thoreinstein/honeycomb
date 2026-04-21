package engine

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/theappiary/honeycomb/internal/protocol"
)

func TestMatchCondition(t *testing.T) {
	tests := []struct {
		name       string
		condition  string
		exitCode   int
		categories []string
		label      string
		want       bool
	}{
		// Wildcard
		{name: "wildcard matches any exit code", condition: "*", exitCode: 0, label: "", want: true},
		{name: "wildcard matches nonzero exit code", condition: "*", exitCode: 1, label: "", want: true},
		{name: "wildcard matches with label", condition: "*", exitCode: 5, label: "approved", want: true},

		// exit:nonzero
		{name: "exit:nonzero matches exit 1", condition: "exit:nonzero", exitCode: 1, label: "", want: true},
		{name: "exit:nonzero matches exit 42", condition: "exit:nonzero", exitCode: 42, label: "", want: true},
		{name: "exit:nonzero does not match exit 0", condition: "exit:nonzero", exitCode: 0, label: "", want: false},

		// exit:N exact
		{name: "exit:1 matches exit 1", condition: "exit:1", exitCode: 1, label: "", want: true},
		{name: "exit:0 matches exit 0", condition: "exit:0", exitCode: 0, label: "", want: true},
		{name: "exit:2 does not match exit 1", condition: "exit:2", exitCode: 1, label: "", want: false},
		{name: "exit:0 does not match exit 1", condition: "exit:0", exitCode: 1, label: "", want: false},

		// exit:abc invalid (non-integer N) — treated as no match
		{name: "exit:abc invalid does not match", condition: "exit:abc", exitCode: 0, label: "", want: false},
		{name: "exit:abc invalid does not match nonzero", condition: "exit:abc", exitCode: 1, label: "", want: false},

		// Label match
		{name: "label match when label equals condition", condition: "approved", exitCode: 0, label: "approved", want: true},
		{name: "label mismatch when label differs", condition: "approved", exitCode: 0, label: "rejected", want: false},
		// Label no match when label is empty
		{name: "label no match when label is empty", condition: "approved", exitCode: 0, label: "", want: false},

		// gate_category
		{name: "gate_category match", condition: "gate_category:a,b", exitCode: 1, categories: []string{"b"}, want: true},
		{name: "gate_category match multiple", condition: "gate_category:a,b", exitCode: 1, categories: []string{"c", "a"}, want: true},
		{name: "gate_category mismatch", condition: "gate_category:a,b", exitCode: 1, categories: []string{"c"}, want: false},
		{name: "gate_category empty categories", condition: "gate_category:a,b", exitCode: 1, categories: nil, want: false},
		{name: "gate_category with spaces", condition: "gate_category: a , b ", exitCode: 1, categories: []string{"b"}, want: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := matchCondition(tc.condition, tc.exitCode, tc.categories, tc.label)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestRuleEvaluator_Evaluate(t *testing.T) {
	stages := map[protocol.Stage]StageConfig{
		"review": {
			ExitCodes: map[int]string{
				0:  "approved",
				1:  "needs-changes",
				42: "escalate",
			},
			Routing: []RoutingRule{
				// Mirrors the production rule in .honeycomb/pipeline.toml:
				// five review-format categories route back to review; any
				// other non-zero exit falls through to the needs-changes
				// label (→ implement).
				{Condition: "gate_category:verdict_inconsistent,dimensions_missing,lacks_specificity,superficial_review,lint_unreconciled", Target: "review", Reason: "structural review failure, retrying review stage"},
				{Condition: "approved", Target: "compound", Reason: "review approved"},
				{Condition: "needs-changes", Target: "implement", Reason: "needs more work"},
				{Condition: "*", Target: "compound", Reason: "catch-all"},
			},
		},
		"implement": {
			ExitCodes: map[int]string{
				1: "needs-changes",
			},
			Routing: []RoutingRule{
				{Condition: "exit:nonzero", Target: "review", Reason: "nonzero exit"},
			},
		},
		"analyze": {
			// No exit_codes map, only routing by exit code
			Routing: []RoutingRule{
				{Condition: "exit:nonzero", Target: "refine", Reason: "analysis failed"},
			},
		},
		"refine": {
			// Stage with no routing rules
			Routing: []RoutingRule{},
		},
		"compound": {
			// Terminal stage, no routing
			Routing: []RoutingRule{},
		},
	}

	re := &ruleEvaluator{stages: stages}

	tests := []struct {
		name        string
		stage       protocol.Stage
		exitCode    int
		categories  []string
		wantTarget  protocol.Stage
		wantReason  string
		wantMatched bool
	}{
		{
			name:        "label match via exit_codes map",
			stage:       "review",
			exitCode:    1,
			wantTarget:  "implement",
			wantReason:  "needs more work",
			wantMatched: true,
		},
		// Each of the four review-format categories must route back to
		// review individually. This mirrors the full vocabulary emitted by
		// internal/defaults/prompts/review-gate.md and the rule configured
		// in .honeycomb/pipeline.toml, so drift in either side is caught.
		{
			name:        "gate_category: verdict_inconsistent routes to review",
			stage:       "review",
			exitCode:    1,
			categories:  []string{"verdict_inconsistent"},
			wantTarget:  "review",
			wantReason:  "structural review failure, retrying review stage",
			wantMatched: true,
		},
		{
			name:        "gate_category: dimensions_missing routes to review",
			stage:       "review",
			exitCode:    1,
			categories:  []string{"dimensions_missing"},
			wantTarget:  "review",
			wantReason:  "structural review failure, retrying review stage",
			wantMatched: true,
		},
		{
			name:        "gate_category: lacks_specificity routes to review",
			stage:       "review",
			exitCode:    1,
			categories:  []string{"lacks_specificity"},
			wantTarget:  "review",
			wantReason:  "structural review failure, retrying review stage",
			wantMatched: true,
		},
		{
			name:        "gate_category: superficial_review routes to review",
			stage:       "review",
			exitCode:    1,
			categories:  []string{"superficial_review"},
			wantTarget:  "review",
			wantReason:  "structural review failure, retrying review stage",
			wantMatched: true,
		},
		{
			// lint_unreconciled is a reviewer-quality failure (the reviewer
			// left Pre-Lint findings unmapped), so it must retry review —
			// otherwise it falls through to needs-changes and routes to
			// implement, which cannot fix a review-stage defect.
			name:        "gate_category: lint_unreconciled routes to review",
			stage:       "review",
			exitCode:    1,
			categories:  []string{"lint_unreconciled"},
			wantTarget:  "review",
			wantReason:  "structural review failure, retrying review stage",
			wantMatched: true,
		},
		{
			// Non-structural category (e.g. tests_skipped, flags_unaddressed)
			// must NOT match the structural rule — it falls through to the
			// needs-changes label and routes back to implement.
			name:        "gate_category: tests_skipped falls through to needs-changes",
			stage:       "review",
			exitCode:    1,
			categories:  []string{"tests_skipped"},
			wantTarget:  "implement",
			wantReason:  "needs more work",
			wantMatched: true,
		},
		{
			name:        "gate_category: flags_unaddressed falls through to needs-changes",
			stage:       "review",
			exitCode:    1,
			categories:  []string{"flags_unaddressed"},
			wantTarget:  "implement",
			wantReason:  "needs more work",
			wantMatched: true,
		},
		{
			name:        "first match wins: exit 0 maps to approved before catch-all",
			stage:       "review",
			exitCode:    0,
			wantTarget:  "compound",
			wantReason:  "review approved",
			wantMatched: true,
		},
		{
			name:        "catch-all fires for unmapped exit code",
			stage:       "review",
			exitCode:    42,
			wantTarget:  "compound",
			wantReason:  "catch-all",
			wantMatched: true,
		},
		{
			name:        "exit:nonzero without exit_codes map",
			stage:       "analyze",
			exitCode:    2,
			wantTarget:  "refine",
			wantReason:  "analysis failed",
			wantMatched: true,
		},
		{
			name:        "no match on exit 0 without exit_codes and no wildcard",
			stage:       "analyze",
			exitCode:    0,
			wantMatched: false,
		},
		{
			name:        "unknown stage returns no match",
			stage:       "nonexistent",
			exitCode:    1,
			wantMatched: false,
		},
		{
			name:        "stage with no routing rules returns no match",
			stage:       "refine",
			exitCode:    1,
			wantMatched: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			target, reason, matched := re.Evaluate(tc.stage, tc.exitCode, tc.categories)
			assert.Equal(t, tc.wantMatched, matched)
			if tc.wantMatched {
				assert.Equal(t, tc.wantTarget, target)
				assert.Equal(t, tc.wantReason, reason)
			}
		})
	}
}
