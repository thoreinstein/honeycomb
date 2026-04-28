package broker

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeBatchTriager is a Triager whose TriageBatch returns canned
// verdicts (one per input request). Captures invocations for
// assertion. Mirrors the fakeCheckFixTriager pattern but on the
// comment-side Triager interface so we can drive AdaptedCheckFixTriager.
type fakeBatchTriager struct {
	mu       sync.Mutex
	verdicts []TriageVerdict
	err      error
	calls    [][]TriageRequest
}

func (f *fakeBatchTriager) TriageBatch(_ context.Context, reqs []TriageRequest) ([]TriageVerdict, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	cp := make([]TriageRequest, len(reqs))
	copy(cp, reqs)
	f.calls = append(f.calls, cp)
	if f.err != nil {
		return nil, f.err
	}
	if len(f.verdicts) == 0 {
		// Default to a DEFER per request so a misconfigured fixture
		// produces a recognisable verdict rather than nil.
		out := make([]TriageVerdict, len(reqs))
		for i := range reqs {
			out[i] = TriageVerdict{Action: TriageDefer, Reason: "default fake verdict"}
		}
		return out, nil
	}
	return f.verdicts, nil
}

// TestAdaptedCheckFixTriager_DelegatesToBatchTriager pins the happy
// path: a single CheckFix request is converted into a single-element
// TriageBatch call, and the returned verdict's Action mirrors APPLY.
//
// The synthetic CommentBody given to the LLM must name the GitHub
// Actions run id (the id operators paste into `gh run view` and the
// LLM is expected to mention back in DEFER tickets), NOT the
// Honeycomb pipeline run id. The two ids are set to deliberately
// different shapes so a regression that swaps the slots fails here
// rather than silently misleading the LLM.
func TestAdaptedCheckFixTriager_DelegatesToBatchTriager(t *testing.T) {
	inner := &fakeBatchTriager{
		verdicts: []TriageVerdict{
			{
				Action:    TriageApply,
				Reason:    "real bug surfaced by failing test",
				FixPrompt: "Add a nil check on cfg.Endpoint before dereferencing.",
			},
		},
	}
	adapter := &AdaptedCheckFixTriager{Inner: inner}

	v, err := adapter.TriageCheckFailure(t.Context(), CheckFixTriageRequest{
		RunID:        "run-honeycomb-abc",
		ActionsRunID: "987654321",
		TicketID:     "ticket-1",
		PRNumber:     7,
		CheckName:    "build",
		Conclusion:   "FAILURE",
		FailedLogs:   "FAIL: assertion at line 42",
	})
	require.NoError(t, err)
	assert.Equal(t, TriageApply, v.Action)
	assert.Equal(t, "Add a nil check on cfg.Endpoint before dereferencing.", v.FixPrompt)
	assert.Equal(t, "real bug surfaced by failing test", v.Reason)

	require.Len(t, inner.calls, 1, "inner triager must be called exactly once")
	require.Len(t, inner.calls[0], 1, "single-element batch only")
	got := inner.calls[0][0]
	assert.Equal(t, "run-honeycomb-abc", got.RunID)
	assert.Equal(t, "ticket-1", got.TicketID)
	assert.Equal(t, 7, got.PRNumber)
	assert.Equal(t, "github-actions[bot]", got.CommentAuthor,
		"synthetic author defaults to github-actions[bot] so the LLM treats this as bot-from-CI")
	assert.Contains(t, got.CommentBody, "FAIL: assertion at line 42",
		"failing-job log tail must reach the inner triager via CommentBody")
	assert.Contains(t, got.CommentBody, "build")
	assert.Contains(t, got.CommentBody, "FAILURE")
	assert.Contains(t, got.CommentBody, "Actions run `987654321`",
		"synthetic prompt must name the Actions run id (the one tied to gh run view)")
	assert.NotContains(t, got.CommentBody, "Actions run `run-honeycomb-abc`",
		"the Honeycomb run id must never be rendered as if it were the Actions run id in the LLM prompt")
}

// TestAdaptedCheckFixTriager_ComposeBodyUsesActionsRunID is a focused
// unit test for composeCommentBody: when ActionsRunID and RunID
// disagree, the rendered body must use ActionsRunID. This pins the
// regression at the function-call layer so future refactors that
// route the field through helpers still trip the right assertion.
func TestAdaptedCheckFixTriager_ComposeBodyUsesActionsRunID(t *testing.T) {
	adapter := &AdaptedCheckFixTriager{}
	body := adapter.composeCommentBody(CheckFixTriageRequest{
		RunID:        "run-honeycomb-1",
		ActionsRunID: "1122334455",
		PRNumber:     7,
		CheckName:    "build",
		Conclusion:   "FAILURE",
	})
	assert.Contains(t, body, "Actions run `1122334455`",
		"composeCommentBody must render req.ActionsRunID as the Actions run id")
	assert.NotContains(t, body, "Actions run `run-honeycomb-1`",
		"composeCommentBody must NOT render req.RunID where the Actions run id belongs")
}

// TestAdaptedCheckFixTriager_ComposeBodyHandlesMissingActionsID covers
// the defensive fallback when ActionsRunID is empty (defensive caller,
// or a future code path that constructs a request without parsing the
// URL): the body must render "<unknown>" rather than fall back to the
// Honeycomb run id.
func TestAdaptedCheckFixTriager_ComposeBodyHandlesMissingActionsID(t *testing.T) {
	adapter := &AdaptedCheckFixTriager{}
	body := adapter.composeCommentBody(CheckFixTriageRequest{
		RunID:      "run-honeycomb-1",
		PRNumber:   7,
		CheckName:  "build",
		Conclusion: "FAILURE",
	})
	assert.Contains(t, body, "Actions run `<unknown>`",
		"missing ActionsRunID must render as <unknown>, never as a stand-in for the Honeycomb run id")
	assert.NotContains(t, body, "Actions run `run-honeycomb-1`",
		"the Honeycomb run id must never be rendered as if it were the Actions run id")
}

// TestAdaptedCheckFixTriager_ReplyCoercesToDefer confirms that REPLY
// verdicts (the LLM proposed an in-thread reply) are rewritten to
// DEFER for status-check events, with the reply body salvaged into
// the defer body so the LLM's reasoning is preserved in the
// follow-up ticket.
func TestAdaptedCheckFixTriager_ReplyCoercesToDefer(t *testing.T) {
	inner := &fakeBatchTriager{
		verdicts: []TriageVerdict{
			{
				Action:    TriageReply,
				Reason:    "reviewer wants context",
				ReplyBody: "This failure is documented in the design notes; see analyze.md.",
			},
		},
	}
	adapter := &AdaptedCheckFixTriager{Inner: inner}

	v, err := adapter.TriageCheckFailure(t.Context(), CheckFixTriageRequest{
		RunID:     "run-abc",
		PRNumber:  7,
		CheckName: "build",
	})
	require.NoError(t, err)
	assert.Equal(t, TriageDefer, v.Action,
		"REPLY verdicts must coerce to DEFER because status-check events have no comment thread to reply to")
	assert.Contains(t, v.DeferTitle, "build")
	assert.Contains(t, v.DeferBody, "design notes",
		"the LLM's reply body must be salvaged into the defer body so the reasoning isn't lost")
}

// TestAdaptedCheckFixTriager_DeferReplyBodyBecomesDeferBody covers the
// "LLM returned DEFER with an explanatory ReplyBody but no DeferBody"
// case: the adapter must use ReplyBody as the ticket body rather than
// dropping it.
func TestAdaptedCheckFixTriager_DeferReplyBodyBecomesDeferBody(t *testing.T) {
	inner := &fakeBatchTriager{
		verdicts: []TriageVerdict{
			{
				Action:     TriageDefer,
				Reason:     "out of scope",
				ReplyBody:  "Track the e2e flake separately; it's unrelated to this PR.",
				DeferTitle: "Investigate flaky e2e",
			},
		},
	}
	adapter := &AdaptedCheckFixTriager{Inner: inner}

	v, err := adapter.TriageCheckFailure(t.Context(), CheckFixTriageRequest{
		RunID: "run-abc", PRNumber: 7, CheckName: "e2e",
	})
	require.NoError(t, err)
	assert.Equal(t, TriageDefer, v.Action)
	assert.Equal(t, "Investigate flaky e2e", v.DeferTitle)
	assert.Contains(t, v.DeferBody, "Track the e2e flake separately",
		"the LLM's explanatory ReplyBody must populate the ticket body when DeferBody is empty")
}

// TestAdaptedCheckFixTriager_ApplyFallsBackToReplyBody covers the
// degenerate "LLM returned APPLY with no FixPrompt but a ReplyBody"
// case: the adapter salvages ReplyBody into FixPrompt so the agent's
// own empty-prompt guard is the last line of defence rather than the
// only one.
func TestAdaptedCheckFixTriager_ApplyFallsBackToReplyBody(t *testing.T) {
	inner := &fakeBatchTriager{
		verdicts: []TriageVerdict{
			{
				Action:    TriageApply,
				ReplyBody: "Add the missing nil guard before line 42.",
			},
		},
	}
	adapter := &AdaptedCheckFixTriager{Inner: inner}

	v, err := adapter.TriageCheckFailure(t.Context(), CheckFixTriageRequest{
		RunID: "run-abc", PRNumber: 7, CheckName: "build",
	})
	require.NoError(t, err)
	assert.Equal(t, TriageApply, v.Action)
	assert.Contains(t, v.FixPrompt, "missing nil guard",
		"a misformatted APPLY verdict should still produce a usable FixPrompt by falling back to ReplyBody")
}

// TestAdaptedCheckFixTriager_DropPassesThrough confirms DROP verdicts
// pass through unchanged — no fixer call, no ticket, just the reason
// preserved for the audit log.
func TestAdaptedCheckFixTriager_DropPassesThrough(t *testing.T) {
	inner := &fakeBatchTriager{
		verdicts: []TriageVerdict{
			{Action: TriageDrop, Reason: "transient registry hiccup"},
		},
	}
	adapter := &AdaptedCheckFixTriager{Inner: inner}

	v, err := adapter.TriageCheckFailure(t.Context(), CheckFixTriageRequest{
		RunID: "run-abc", PRNumber: 7, CheckName: "build",
	})
	require.NoError(t, err)
	assert.Equal(t, TriageDrop, v.Action)
	assert.Equal(t, "transient registry hiccup", v.Reason)
}

// TestAdaptedCheckFixTriager_NilInnerErrors confirms construction
// safety: a nil Inner triager surfaces an error on every call rather
// than panicking. Production callers route through a fallback when
// they encounter this; tests calling adapter.TriageCheckFailure
// directly see the misconfiguration immediately.
func TestAdaptedCheckFixTriager_NilInnerErrors(t *testing.T) {
	adapter := &AdaptedCheckFixTriager{Inner: nil}
	_, err := adapter.TriageCheckFailure(t.Context(), CheckFixTriageRequest{})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "inner triager is nil")
}

// TestAdaptedCheckFixTriager_BatchErrorWraps confirms a TriageBatch
// failure is surfaced wrapped (not swallowed) so the agent's WARN
// log carries the underlying cause.
func TestAdaptedCheckFixTriager_BatchErrorWraps(t *testing.T) {
	inner := &fakeBatchTriager{err: errors.New("upstream 5xx")}
	adapter := &AdaptedCheckFixTriager{Inner: inner}
	_, err := adapter.TriageCheckFailure(t.Context(), CheckFixTriageRequest{
		RunID: "run-abc", PRNumber: 7, CheckName: "build",
	})
	require.Error(t, err)
	assert.ErrorContains(t, err, "upstream 5xx")
	assert.ErrorContains(t, err, "adapted check-fix triage")
}

// TestAdaptedCheckFixTriager_BatchCountMismatchErrors confirms a
// degenerate inner triager that returns the wrong number of verdicts
// surfaces as an error rather than a silent panic.
func TestAdaptedCheckFixTriager_BatchCountMismatchErrors(t *testing.T) {
	inner := &fakeBatchTriager{
		verdicts: []TriageVerdict{
			{Action: TriageDefer},
			{Action: TriageDrop}, // extra: the adapter sent 1 request
		},
	}
	adapter := &AdaptedCheckFixTriager{Inner: inner}
	_, err := adapter.TriageCheckFailure(t.Context(), CheckFixTriageRequest{
		RunID: "run-abc", PRNumber: 7, CheckName: "build",
	})
	require.Error(t, err)
	assert.ErrorContains(t, err, "expected exactly 1 verdict")
}

// TestAdaptedCheckFixTriager_ComposeBodyHandlesEmptyLogs confirms the
// "no payload" rendering: when FailedLogs is empty the body still
// names the check + conclusion + run so the LLM has SOMETHING to
// reason about (the agent's own empty-logs branch normally short-
// circuits before this point, but the adapter is defensive).
func TestAdaptedCheckFixTriager_ComposeBodyHandlesEmptyLogs(t *testing.T) {
	adapter := &AdaptedCheckFixTriager{}
	body := adapter.composeCommentBody(CheckFixTriageRequest{
		RunID: "run-abc", PRNumber: 7, CheckName: "build", Conclusion: "FAILURE",
	})
	assert.Contains(t, body, "build")
	assert.Contains(t, body, "FAILURE")
	assert.Contains(t, body, "no payload returned by gh")
}

// TestAdaptedCheckFixTriager_CustomAuthor confirms the override hook:
// operators running self-hosted CI under a different bot identity can
// stamp their own SyntheticAuthor so the comment-style prompt's
// "is this from a bot?" heuristics still apply.
func TestAdaptedCheckFixTriager_CustomAuthor(t *testing.T) {
	inner := &fakeBatchTriager{}
	adapter := &AdaptedCheckFixTriager{
		Inner:           inner,
		SyntheticAuthor: "buildbot[bot]",
	}
	_, err := adapter.TriageCheckFailure(t.Context(), CheckFixTriageRequest{
		RunID: "run-abc", PRNumber: 7, CheckName: "build", FailedLogs: "FAIL",
	})
	require.NoError(t, err)
	require.Len(t, inner.calls, 1)
	require.Len(t, inner.calls[0], 1)
	assert.Equal(t, "buildbot[bot]", inner.calls[0][0].CommentAuthor)
}

// TestMapVerdict_UnknownActionCoercesToDefer confirms an enum the
// adapter doesn't know about lands as DEFER with a synthesized title
// rather than dropping the failure on the floor.
func TestMapVerdict_UnknownActionCoercesToDefer(t *testing.T) {
	v := mapVerdict(
		CheckFixTriageRequest{PRNumber: 7, CheckName: "build"},
		TriageVerdict{Action: TriageAction("WHAT_IS_THIS")},
	)
	assert.Equal(t, TriageDefer, v.Action)
	assert.Contains(t, v.DeferTitle, "build")
	assert.Contains(t, v.DeferTitle, "unrecognised")
}
