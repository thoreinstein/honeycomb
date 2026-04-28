package broker

import (
	"context"
	"errors"
	"fmt"
	"strings"
)

// AdaptedCheckFixTriager bridges any comment-style Triager (Genkit,
// ClaudeCLI, the conservative DeferTriager) to the CheckFixTriager
// interface so the PRCheckFixAgent can reuse the same LLM wiring the
// PRCommentsAgent uses. The adapter renders a CheckFixTriageRequest
// into a synthetic TriageRequest whose CommentBody carries the failing
// check name + conclusion + truncated failed-job logs, calls
// Triager.TriageBatch with a single-element slice, and maps the first
// resulting TriageVerdict back into a CheckFixVerdict.
//
// Design notes:
//
//   - Reuses the existing pr-comment triage prompt deliberately. The
//     prompt's APPLY/REPLY/DEFER/DROP rubric — "concrete code change",
//     "context the agent should explain", "out-of-scope follow-up",
//     "non-actionable" — translates cleanly to a CI failure: a real bug
//     surfaced by a failing test maps to APPLY, an infra hiccup maps to
//     DROP, an unrelated regression maps to DEFER. A bespoke prompt
//     would be marginally better but would also be a second prompt to
//     keep in sync with the comment agent's; a single shared rubric
//     keeps operator overrides ergonomic.
//
//   - REPLY verdicts have no in-thread target for a status-check event
//     (the event carries no comment ID), so they coerce to DEFER. The
//     reply body becomes the defer body so the operator-facing ticket
//     keeps the LLM's reasoning rather than dropping it on the floor.
//
//   - A nil Triager makes the adapter return ("", error) on every
//     call. Production wiring routes through the conservative
//     DeferCheckFixTriager fallback in that case; tests that pass nil
//     surface the misconfiguration directly.
//
// Failure mode: any error from the underlying Triager is surfaced
// unwrapped to the agent, which logs it at WARN and lets the next
// poller tick retry. The agent itself contains the per-check budget
// guard, so a runaway failure can't loop indefinitely.
type AdaptedCheckFixTriager struct {
	// Inner is the comment-style triager whose Triage method we
	// delegate to. Required.
	Inner Triager
	// SyntheticAuthor is the "comment author" string the adapter
	// stamps into the synthetic TriageRequest. Defaults to
	// "github-actions[bot]" when empty so the LLM sees a clear "this
	// came from CI, not a human reviewer" signal — important because
	// pr-comment.md's prompt explicitly mentions bot-from-bot loops
	// and prefers DEFER/REPLY for bot-authored content. Operators
	// running self-hosted CI under a different bot identity can
	// override.
	SyntheticAuthor string
}

// TriageCheckFailure builds a synthetic TriageRequest from req,
// delegates to t.Inner.TriageBatch with a single-element slice, and
// maps the resulting TriageVerdict back to a CheckFixVerdict. See
// type doc for the action mapping. We use TriageBatch (not a
// per-request Triage call) because TriageBatch is the only method on
// the Triager interface — every concrete triager already implements
// it, including DeferTriager (single-element batches degenerate to
// the same shape as the per-request path).
func (t *AdaptedCheckFixTriager) TriageCheckFailure(ctx context.Context, req CheckFixTriageRequest) (CheckFixVerdict, error) {
	if t.Inner == nil {
		return CheckFixVerdict{}, errors.New("adapted check-fix triager: inner triager is nil")
	}
	tr := TriageRequest{
		RunID:         req.RunID,
		TicketID:      req.TicketID,
		PRNumber:      req.PRNumber,
		Branch:        req.Branch,
		CommentAuthor: t.author(),
		CommentBody:   t.composeCommentBody(req),
	}
	verdicts, err := t.Inner.TriageBatch(ctx, []TriageRequest{tr})
	if err != nil {
		return CheckFixVerdict{}, fmt.Errorf("adapted check-fix triage: %w", err)
	}
	if len(verdicts) != 1 {
		return CheckFixVerdict{}, fmt.Errorf(
			"adapted check-fix triage: expected exactly 1 verdict, got %d", len(verdicts))
	}
	return mapVerdict(req, verdicts[0]), nil
}

// author returns the configured SyntheticAuthor or the default
// github-actions[bot] string. Centralised so the default is testable
// in isolation.
func (t *AdaptedCheckFixTriager) author() string {
	if strings.TrimSpace(t.SyntheticAuthor) != "" {
		return t.SyntheticAuthor
	}
	return "github-actions[bot]"
}

// composeCommentBody renders the CI failure as a synthetic comment
// body the comment-style prompt can triage. The body is structured so
// the LLM sees:
//
//  1. A one-line header naming the check + conclusion + Actions run id.
//  2. The DetailsURL (so the LLM can mention it in DEFER bodies).
//  3. A fenced "failed-job logs" block carrying the truncated payload.
//
// Keeping the format stable means the existing pr-comment prompt's
// "quote back the specific concern" guideline produces sensible
// outputs without bespoke templating.
//
// Run identifier handling: the prompt names the GitHub Actions run id
// (req.ActionsRunID), NOT the Honeycomb pipeline run id. The two are
// orthogonal — the Actions id is the one operators paste into
// `gh run view`, and the LLM is expected to mention it back when it
// proposes DEFER tickets so a human can pivot to manual triage. An
// earlier version rendered req.RunID here, which silently sent the
// LLM the wrong id whenever the Honeycomb run id and the Actions id
// differed. When ActionsRunID is empty (e.g. a defensive caller
// outside the agent's normal path) we render "<unknown>" rather than
// fall back to a misleading id.
func (t *AdaptedCheckFixTriager) composeCommentBody(req CheckFixTriageRequest) string {
	var sb strings.Builder
	actionsRef := strings.TrimSpace(req.ActionsRunID)
	if actionsRef == "" {
		actionsRef = "<unknown>"
	}
	fmt.Fprintf(&sb, "GitHub Actions check `%s` failed with conclusion `%s` on PR #%d (Actions run `%s`).\n\n",
		req.CheckName, req.Conclusion, req.PRNumber, actionsRef)
	if strings.TrimSpace(req.DetailsURL) != "" {
		fmt.Fprintf(&sb, "Details: %s\n\n", req.DetailsURL)
	}
	if strings.TrimSpace(req.FailedLogs) == "" {
		// The agent's empty-logs branch normally short-circuits before
		// the adapter is reached, but mirror gh's contract here too in
		// case a future caller routes an empty body through the
		// adapter directly — the prompt still gets a clear "no logs"
		// signal rather than silently rendering an empty fence.
		sb.WriteString("Failed-job logs: _(no payload returned by gh)_\n")
		return sb.String()
	}
	fence := "```"
	if strings.Contains(req.FailedLogs, "```") {
		fence = "~~~"
	}
	sb.WriteString("Failed-job logs (tail, ANSI-stripped):\n\n")
	sb.WriteString(fence)
	sb.WriteString("\n")
	sb.WriteString(req.FailedLogs)
	if !strings.HasSuffix(req.FailedLogs, "\n") {
		sb.WriteString("\n")
	}
	sb.WriteString(fence)
	sb.WriteString("\n")
	return sb.String()
}

// mapVerdict converts a comment-side TriageVerdict into a
// CheckFixVerdict. APPLY/DEFER/DROP map directly. REPLY coerces to
// DEFER because a status-check event has no in-thread reply target;
// the reply body is salvaged into the defer body so the LLM's
// reasoning is preserved in the follow-up ticket. Any other action
// (a future enum value the adapter doesn't know) coerces to DEFER
// with a generic title — the caller's safer default than dropping the
// failure on the floor.
func mapVerdict(req CheckFixTriageRequest, v TriageVerdict) CheckFixVerdict {
	out := CheckFixVerdict{
		Reason: v.Reason,
	}
	switch v.Action {
	case TriageApply:
		out.Action = TriageApply
		out.FixPrompt = v.FixPrompt
		// If the LLM omitted FixPrompt but provided ReplyBody (mis-
		// formatted output), fall back to ReplyBody as the prompt so
		// the dispatch layer's "empty prompt" guard is the last line
		// of defence rather than the only one.
		if strings.TrimSpace(out.FixPrompt) == "" {
			out.FixPrompt = strings.TrimSpace(v.ReplyBody)
		}
	case TriageDefer:
		out.Action = TriageDefer
		out.DeferTitle = v.DeferTitle
		out.DeferLabels = append([]string(nil), v.DeferLabels...)
		// Use the LLM's reply body as the defer body when present so
		// the follow-up ticket has the human-facing context the LLM
		// produced. Fall back to a synthesized body when ReplyBody is
		// empty so the ticket isn't blank.
		if rb := strings.TrimSpace(v.ReplyBody); rb != "" {
			out.DeferBody = v.ReplyBody
		} else {
			out.DeferBody = fmt.Sprintf(
				"Triage classified the CI failure as out-of-scope for an automatic fix. "+
					"Reason: %s",
				strings.TrimSpace(v.Reason),
			)
		}
		if strings.TrimSpace(out.DeferTitle) == "" {
			out.DeferTitle = fmt.Sprintf("CI: %s failed on PR #%d", req.CheckName, req.PRNumber)
		}
	case TriageDrop:
		out.Action = TriageDrop
	case TriageReply:
		// REPLY coerces to DEFER. The status-check event carries no
		// comment ID, so an in-thread reply has no target. Salvage the
		// reply body as the defer body so the operator-facing ticket
		// keeps the LLM's reasoning.
		out.Action = TriageDefer
		out.DeferTitle = fmt.Sprintf("CI: %s failed on PR #%d (LLM proposed reply)", req.CheckName, req.PRNumber)
		if rb := strings.TrimSpace(v.ReplyBody); rb != "" {
			out.DeferBody = v.ReplyBody
		} else {
			out.DeferBody = fmt.Sprintf(
				"Triage proposed a REPLY action, which has no in-thread target for a status-check event. "+
					"Coerced to DEFER. Reason: %s",
				strings.TrimSpace(v.Reason),
			)
		}
	default:
		// Unknown action: coerce to DEFER with a synthesized title.
		// Same posture as the agent's own default branch in
		// handleEvent — never drop the failure silently.
		out.Action = TriageDefer
		out.DeferTitle = fmt.Sprintf("CI: %s failed on PR #%d (unrecognised triage action)", req.CheckName, req.PRNumber)
		out.DeferBody = fmt.Sprintf(
			"Triage returned an unrecognised action (%q). Coerced to DEFER. Reason: %s",
			string(v.Action), strings.TrimSpace(v.Reason),
		)
	}
	return out
}
