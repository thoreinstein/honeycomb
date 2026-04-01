package engine

import (
	"strconv"
	"strings"

	"github.com/theappiary/honeycomb/internal/broker"
	"github.com/theappiary/honeycomb/internal/protocol"
)

// matchCondition reports whether a routing rule condition matches the given
// exit code and optional label (resolved from ExitCodes map by the caller).
//
// Condition forms:
//
//	"*"           — wildcard, matches anything
//	"exit:nonzero"— matches any non-zero exit code
//	"exit:N"      — matches exact integer exit code N; invalid N never matches
//	anything else — label match: true iff label == condition
func matchCondition(condition string, exitCode int, label string) bool {
	switch {
	case condition == "*":
		return true
	case condition == "exit:nonzero":
		return exitCode != 0
	case strings.HasPrefix(condition, "exit:"):
		n, err := strconv.Atoi(strings.TrimPrefix(condition, "exit:"))
		if err != nil {
			return false
		}
		return exitCode == n
	default:
		return label == condition
	}
}

// ruleEvaluator implements broker.RouteEvaluator using the routing rules
// defined in each stage's StageConfig. It evaluates rules in order and
// returns the first match.
type ruleEvaluator struct {
	stages map[protocol.Stage]StageConfig
}

// Evaluate looks up the routing rules for the given stage, resolves the exit
// code to a label via the stage's ExitCodes map (if present), and returns the
// first matching rule's target and reason. Returns matched=false if the stage
// is unknown, has no rules, or no rule matches.
func (r *ruleEvaluator) Evaluate(stage protocol.Stage, exitCode int) (target protocol.Stage, reason string, matched bool) {
	sc, ok := r.stages[stage]
	if !ok {
		return "", "", false
	}

	// Resolve exit code to a label if an ExitCodes map exists.
	label := ""
	if sc.ExitCodes != nil {
		label = sc.ExitCodes[exitCode]
	}

	for _, rule := range sc.Routing {
		if matchCondition(rule.Condition, exitCode, label) {
			return rule.Target, rule.Reason, true
		}
	}

	return "", "", false
}

// RouteEvaluator returns a broker.RouteEvaluator that evaluates the routing
// rules from the given PipelineConfig. Follows the same pattern as StageCommand.
func (e *Engine) RouteEvaluator(pc *PipelineConfig) broker.RouteEvaluator {
	return &ruleEvaluator{stages: pc.Stages}
}
