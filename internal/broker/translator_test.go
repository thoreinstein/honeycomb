package broker

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/theappiary/honeycomb/internal/ticket/github"
)

// fixedClock returns a Translator whose timestamps are deterministic.
// Every test uses the same "now" so event ordering and timestamp
// fields can be compared byte-for-byte.
func fixedClock(t *testing.T) (*Translator, time.Time) {
	t.Helper()
	now := time.Date(2026, 4, 22, 11, 0, 0, 0, time.UTC)
	return NewTranslator().WithClock(func() time.Time { return now }), now
}

// basePRSnapshot is the prototype used across tests; individual tests
// clone it and override specific fields so the common shape stays
// DRY. Mirrors basePR() in the poller tests.
func basePRSnapshot() github.PRSnapshot {
	updated := time.Date(2026, 4, 22, 10, 0, 0, 0, time.UTC)
	return github.PRSnapshot{
		Number:      42,
		State:       github.PRStateOpen,
		Title:       "Add feature",
		HeadRefName: "honeycomb/run-abc",
		Author:      "alice",
		URL:         "https://example/pull/42",
		CreatedAt:   updated.Add(-time.Hour),
		UpdatedAt:   updated,
	}
}

func TestTranslator_ColdStart_EmitsLifecycleAndCohort(t *testing.T) {
	// On cold-start the translator emits EventPROpened plus a cohort-
	// flagged event per snapshot comment / review. Status-check events
	// stay suppressed (the cutoff gate doesn't generalise to check
	// rollups). Every emitted event carries `BaselineResetCohort=true`
	// so the agent's cutoff gate can decide whether to drop them by
	// age — see hc-4ni.20.
	translator, now := fixedClock(t)
	snap := basePRSnapshot()
	snap.Comments = []github.PRComment{{ID: "IC_1", Author: "x"}}
	snap.Reviews = []github.PRReview{{ID: "PRR_100", Author: "y", State: github.PRReviewApproved}}
	snap.StatusChecks = []github.PRStatusCheck{{Name: "build", Conclusion: github.PRCheckSuccess}}

	events, next := translator.Translate("run-abc", github.PRPersistedState{}, snap)

	// Expect EventPROpened + one comment + one review; no status-check.
	require.Len(t, events, 3)
	assert.Equal(t, EventPROpened, events[0].Type)
	assert.Equal(t, "run-abc", events[0].TaskID)
	assert.Equal(t, 42, events[0].PRNumber)
	assert.Equal(t, "https://example/pull/42", events[0].PRURL)
	assert.True(t, now.Equal(events[0].Timestamp))
	assert.True(t, events[0].BaselineResetCohort,
		"lifecycle event on baseline reset must carry the cohort flag for consistency across the pass")

	for _, ev := range events {
		assert.NotEqual(t, EventPRStatusCheck, ev.Type,
			"status-check events stay suppressed on baseline reset")
		assert.True(t, ev.BaselineResetCohort,
			"every event emitted during a baseline-reset pass must carry the cohort flag (event=%s)", ev.Type)
	}

	// Baseline must include every existing comment / review / check so
	// future polls don't mistakenly re-emit them as fresh activity.
	assert.Equal(t, []string{"IC_1"}, next.SeenCommentIDs)
	assert.Equal(t, []string{"PRR_100"}, next.SeenReviewIDs)
	assert.Equal(t, []string{"build"}, next.CompletedCheckNames)
	assert.Equal(t, github.PRStateOpen, next.LastState)
}

func TestTranslator_NoChanges_EmitsNothing(t *testing.T) {
	// Same snapshot observed twice in a row → zero events, persisted
	// state equals the prior state modulo ordering.
	translator, _ := fixedClock(t)
	snap := basePRSnapshot()
	snap.Comments = []github.PRComment{{ID: "IC_1"}}

	prior := github.PRPersistedState{
		PRNumber:          snap.Number,
		LastState:         snap.State,
		LastObservedUpdAt: snap.UpdatedAt,
		SeenCommentIDs:    []string{"IC_1"},
	}

	events, _ := translator.Translate("run-abc", prior, snap)
	assert.Empty(t, events, "steady state should emit no events")
}

func TestTranslator_LifecycleTransitions(t *testing.T) {
	// Table-driven coverage of every lifecycle arc the spec's Mapping
	// table expects.
	tests := []struct {
		name        string
		prior       github.PRState
		current     github.PRState
		wantType    BrokerEventType
		wantNoEvent bool
	}{
		{name: "open→merged", prior: github.PRStateOpen, current: github.PRStateMerged, wantType: EventPRMerged},
		{name: "open→closed", prior: github.PRStateOpen, current: github.PRStateClosed, wantType: EventPRClosed},
		{name: "closed→open (reopen)", prior: github.PRStateClosed, current: github.PRStateOpen, wantType: EventPRReopened},
		{name: "open→open (no arc)", prior: github.PRStateOpen, current: github.PRStateOpen, wantNoEvent: true},
		{name: "merged→merged (no arc)", prior: github.PRStateMerged, current: github.PRStateMerged, wantNoEvent: true},
		{name: "merged→open (impossible, no arc)", prior: github.PRStateMerged, current: github.PRStateOpen, wantNoEvent: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			translator, _ := fixedClock(t)
			snap := basePRSnapshot()
			snap.State = tt.current

			prior := github.PRPersistedState{
				PRNumber:          snap.Number,
				LastState:         tt.prior,
				LastObservedUpdAt: snap.UpdatedAt.Add(-time.Hour),
			}

			events, _ := translator.Translate("run-abc", prior, snap)
			var types []BrokerEventType
			for _, ev := range events {
				types = append(types, ev.Type)
			}
			if tt.wantNoEvent {
				assert.Empty(t, types, "arc %s should emit no event", tt.name)
				return
			}
			assert.Contains(t, types, tt.wantType)
		})
	}
}

func TestTranslator_MergedCarriesMergeCommitOID(t *testing.T) {
	// EventPRMerged must surface the merge commit SHA so downstream
	// consumers (worktree reaper, compound stage) don't have to
	// re-fetch the PR or derive the OID from the moving branch tip.
	translator, _ := fixedClock(t)
	snap := basePRSnapshot()
	snap.State = github.PRStateMerged
	snap.MergeCommitOID = "deadbeefcafe1234"
	prior := github.PRPersistedState{
		PRNumber:  snap.Number,
		LastState: github.PRStateOpen,
	}

	events, _ := translator.Translate("run-abc", prior, snap)
	var merged *BrokerEvent
	for i := range events {
		if events[i].Type == EventPRMerged {
			merged = &events[i]
		}
	}
	require.NotNil(t, merged, "open→merged must emit EventPRMerged")
	assert.Equal(t, "deadbeefcafe1234", merged.PRMergeCommitOID)
}

func TestTranslator_NewComments_EmitsPerID(t *testing.T) {
	// Comments not in prior.SeenCommentIDs must each fire an
	// EventPRCommented; existing IDs must not re-emit.
	translator, _ := fixedClock(t)
	snap := basePRSnapshot()
	snap.Comments = []github.PRComment{
		{ID: "IC_1", Author: "a"},
		{ID: "IC_2", Author: "b"}, // new
		{ID: "IC_3", Author: "c"}, // new
	}
	prior := github.PRPersistedState{
		PRNumber:       snap.Number,
		LastState:      snap.State,
		SeenCommentIDs: []string{"IC_1"},
	}

	events, next := translator.Translate("run-abc", prior, snap)

	var got []string
	for _, ev := range events {
		if ev.Type == EventPRCommented {
			got = append(got, ev.PRCommentID)
		}
	}
	assert.ElementsMatch(t, []string{"IC_2", "IC_3"}, got)
	assert.Equal(t, []string{"IC_1", "IC_2", "IC_3"}, next.SeenCommentIDs)
}

func TestTranslator_InlineReviewCommentMetadataPropagates(t *testing.T) {
	// Path / Line / InReplyTo from PRComment round-trip onto the
	// EventPRCommented payload for inline review comments, AND so do
	// the numeric REST ids (RESTID / InReplyToRESTID). The REST ids
	// are what the comment agent passes to AddReply for GitHub's
	// documented `/replies` endpoint — losing them here would put us
	// back in the broken-write-path state hc-4ni.17 review feedback
	// caught. Issue comments (empty Path) leave the inline fields and
	// the REST ids zero so the agent's shouldInlineReply branch is
	// safe.
	translator, _ := fixedClock(t)
	snap := basePRSnapshot()
	snap.Comments = []github.PRComment{
		{ID: "IC_1", Author: "alice", Body: "top-level issue comment"},
		{ID: "PRRC_2", RESTID: 200, Author: "bob", Body: "inline nit", Path: "internal/foo.go", Line: 42},
		{ID: "PRRC_3", RESTID: 201, Author: "carol", Body: "reply", Path: "internal/foo.go", Line: 42, InReplyTo: "PRRC_2", InReplyToRESTID: 200},
	}
	prior := github.PRPersistedState{
		PRNumber:  snap.Number,
		LastState: snap.State,
	}

	events, _ := translator.Translate("run-abc", prior, snap)
	byID := make(map[string]BrokerEvent)
	for _, ev := range events {
		if ev.Type == EventPRCommented {
			byID[ev.PRCommentID] = ev
		}
	}

	// Issue comment: no inline metadata, no REST ids.
	issue := byID["IC_1"]
	assert.Empty(t, issue.PRCommentPath)
	assert.Zero(t, issue.PRCommentLine)
	assert.Empty(t, issue.PRCommentInReplyTo)
	assert.Zero(t, issue.PRCommentRESTID,
		"issue comments leave PRCommentRESTID zero; the agent must fall back to gh pr comment for them")
	assert.Zero(t, issue.PRCommentInReplyToRESTID)

	// Inline top-level comment: Path + Line + own REST id, no parent.
	inline := byID["PRRC_2"]
	assert.Equal(t, "internal/foo.go", inline.PRCommentPath)
	assert.Equal(t, 42, inline.PRCommentLine)
	assert.Empty(t, inline.PRCommentInReplyTo)
	assert.Equal(t, int64(200), inline.PRCommentRESTID,
		"inline review comment must carry its numeric REST id so AddReply can hit the documented /replies endpoint")
	assert.Zero(t, inline.PRCommentInReplyToRESTID,
		"top-level inline comment has no parent REST id")

	// Reply: parent node-ID and REST id both threaded through.
	reply := byID["PRRC_3"]
	assert.Equal(t, "internal/foo.go", reply.PRCommentPath)
	assert.Equal(t, "PRRC_2", reply.PRCommentInReplyTo)
	assert.Equal(t, int64(201), reply.PRCommentRESTID)
	assert.Equal(t, int64(200), reply.PRCommentInReplyToRESTID,
		"thread reply must carry the parent's REST id; AddReply uses this as the integer comment_id in the URL path")
}

// TestTranslator_CommentAuthorBodyPropagate pins the body-plumbing
// fix: the PR Comments Agent's LLM-backed triager needs the
// reviewer's text to classify feedback. Pre-fix, the translator
// discarded PRComment.Author / PRComment.Body even though the
// github.Client already populates them from gh's response, and the
// agent's commentAuthorFor / commentBodyFor helpers returned "". The
// LLM was classifying every live comment against an empty body,
// which made the triager unreliable for any request that didn't fit
// the DEFER shape. This test anchors the round-trip so the Author
// and Body fields can't silently drop out of BrokerEvent again.
func TestTranslator_CommentAuthorBodyPropagate(t *testing.T) {
	translator, _ := fixedClock(t)
	snap := basePRSnapshot()
	snap.Comments = []github.PRComment{
		{ID: "IC_1", Author: "alice", Body: "please rename this variable"},
		{ID: "PRRC_2", Author: "bob", Body: "inline nit: spacing", Path: "pkg/x.go", Line: 7},
	}
	prior := github.PRPersistedState{
		PRNumber:  snap.Number,
		LastState: snap.State,
	}

	events, _ := translator.Translate("run-abc", prior, snap)
	byID := make(map[string]BrokerEvent)
	for _, ev := range events {
		if ev.Type == EventPRCommented {
			byID[ev.PRCommentID] = ev
		}
	}

	issue := byID["IC_1"]
	assert.Equal(t, "alice", issue.PRCommentAuthor,
		"issue-comment author must round-trip onto the event")
	assert.Equal(t, "please rename this variable", issue.PRCommentBody,
		"issue-comment body must round-trip so the triager has text to classify")

	inline := byID["PRRC_2"]
	assert.Equal(t, "bob", inline.PRCommentAuthor)
	assert.Equal(t, "inline nit: spacing", inline.PRCommentBody,
		"inline-comment body must round-trip alongside Path/Line")
}

// TestTranslator_ReviewAuthorBodyPropagate mirrors the comment test
// for EventPRReviewed. A review summary body is often empty (the
// signal lives in attached inline comments) but when present it
// MUST reach the agent so the triager can classify against the
// reviewer's framing. An empty body is a valid outcome, not a bug,
// and the triager's fallback (DeferTriager) handles that case.
func TestTranslator_ReviewAuthorBodyPropagate(t *testing.T) {
	translator, _ := fixedClock(t)
	snap := basePRSnapshot()
	snap.Reviews = []github.PRReview{
		{ID: "PRR_100", Author: "carol", State: github.PRReviewChangesRequested, Body: "several concerns listed below"},
		{ID: "PRR_101", Author: "dave", State: github.PRReviewApproved}, // empty body is legal
	}
	prior := github.PRPersistedState{
		PRNumber:  snap.Number,
		LastState: snap.State,
	}

	events, _ := translator.Translate("run-abc", prior, snap)
	byID := make(map[string]BrokerEvent)
	for _, ev := range events {
		if ev.Type == EventPRReviewed {
			byID[ev.PRReviewID] = ev
		}
	}

	changes := byID["PRR_100"]
	assert.Equal(t, "carol", changes.PRReviewAuthor)
	assert.Equal(t, "several concerns listed below", changes.PRReviewBody,
		"review body must reach the triager when the reviewer wrote one")

	approved := byID["PRR_101"]
	assert.Equal(t, "dave", approved.PRReviewAuthor)
	assert.Empty(t, approved.PRReviewBody,
		"empty review body is valid (signal lives in inline comments); no fabrication")
}

func TestTranslator_NewReviews_EmitsPerID(t *testing.T) {
	translator, _ := fixedClock(t)
	snap := basePRSnapshot()
	snap.Reviews = []github.PRReview{
		{ID: "PRR_100", Author: "a", State: github.PRReviewCommented},
		{ID: "PRR_101", Author: "b", State: github.PRReviewApproved}, // new
	}
	prior := github.PRPersistedState{
		PRNumber:      snap.Number,
		LastState:     snap.State,
		SeenReviewIDs: []string{"PRR_100"},
	}

	events, next := translator.Translate("run-abc", prior, snap)

	var reviewEvents []BrokerEvent
	for _, ev := range events {
		if ev.Type == EventPRReviewed {
			reviewEvents = append(reviewEvents, ev)
		}
	}
	require.Len(t, reviewEvents, 1)
	assert.Equal(t, "PRR_101", reviewEvents[0].PRReviewID)
	assert.Equal(t, "APPROVED", reviewEvents[0].PRReviewState,
		"review state string round-trips gh's uppercase label so observers can gate on APPROVED / CHANGES_REQUESTED")

	assert.Equal(t, []string{"PRR_100", "PRR_101"}, next.SeenReviewIDs)
}

func TestTranslator_StatusCheck_EmitsOnFirstTerminal(t *testing.T) {
	translator, _ := fixedClock(t)
	snap := basePRSnapshot()
	completedAt := time.Date(2026, 4, 22, 10, 30, 0, 0, time.UTC)
	snap.StatusChecks = []github.PRStatusCheck{
		{Name: "build", Conclusion: github.PRCheckSuccess, DetailsURL: "https://ci/1", CompletedAt: completedAt},
		{Name: "test", Conclusion: ""}, // still in flight — no emit
	}
	prior := github.PRPersistedState{
		PRNumber:  snap.Number,
		LastState: snap.State,
	}

	events, next := translator.Translate("run-abc", prior, snap)

	var checks []BrokerEvent
	for _, ev := range events {
		if ev.Type == EventPRStatusCheck {
			checks = append(checks, ev)
		}
	}
	require.Len(t, checks, 1)
	assert.Equal(t, "build", checks[0].PRCheckName)
	assert.Equal(t, "SUCCESS", checks[0].PRCheckConclusion)
	assert.Equal(t, "https://ci/1", checks[0].PRCheckDetailsURL)
	assert.True(t, completedAt.Equal(checks[0].Timestamp),
		"event timestamp should track CompletedAt when present (not translator 'now')")

	assert.Equal(t, []string{"build"}, next.CompletedCheckNames,
		"only terminal checks belong in the dedup set")
}

func TestTranslator_StatusCheck_DedupesAcrossPolls(t *testing.T) {
	translator, _ := fixedClock(t)
	snap := basePRSnapshot()
	snap.StatusChecks = []github.PRStatusCheck{
		{Name: "build", Conclusion: github.PRCheckSuccess},
	}
	prior := github.PRPersistedState{
		PRNumber:            snap.Number,
		LastState:           snap.State,
		CompletedCheckNames: []string{"build"}, // already emitted
	}

	events, _ := translator.Translate("run-abc", prior, snap)
	for _, ev := range events {
		assert.NotEqual(t, EventPRStatusCheck, ev.Type,
			"already-emitted terminal check must not re-emit")
	}
}

func TestTranslator_StatusCheck_RerunResetsDedup(t *testing.T) {
	// A check that flips back to in-flight (empty Conclusion after a
	// rerun) must drop out of the persisted set so the next terminal
	// conclusion fires the event again. No event on the flip-back
	// itself; the flip-back is just a state update.
	translator, _ := fixedClock(t)
	snap := basePRSnapshot()
	snap.StatusChecks = []github.PRStatusCheck{
		{Name: "build", Conclusion: ""}, // back to in-flight
	}
	prior := github.PRPersistedState{
		PRNumber:            snap.Number,
		LastState:           snap.State,
		CompletedCheckNames: []string{"build"},
	}

	events, next := translator.Translate("run-abc", prior, snap)

	for _, ev := range events {
		assert.NotEqual(t, EventPRStatusCheck, ev.Type,
			"flip-back to in-flight must not emit a status-check event")
	}
	assert.Empty(t, next.CompletedCheckNames,
		"a re-running check drops out of the dedup set so a future terminal conclusion fires again")
}

func TestTranslator_StatusCheck_CompletedAtZeroFallsBackToNow(t *testing.T) {
	// Legacy commit statuses don't carry CompletedAt; the event
	// timestamp falls back to the translator's clock.
	translator, now := fixedClock(t)
	snap := basePRSnapshot()
	snap.StatusChecks = []github.PRStatusCheck{
		{Name: "legacy/lint", Conclusion: github.PRCheckFailure, DetailsURL: "https://legacy"},
	}
	prior := github.PRPersistedState{PRNumber: snap.Number, LastState: snap.State}

	events, _ := translator.Translate("run-abc", prior, snap)

	var ev *BrokerEvent
	for i := range events {
		if events[i].Type == EventPRStatusCheck {
			ev = &events[i]
		}
	}
	require.NotNil(t, ev)
	assert.True(t, now.Equal(ev.Timestamp),
		"zero CompletedAt must fall back to the clock for stable event ordering")
}

func TestTranslator_BaselineReset_FlagsAndCapturesCohort(t *testing.T) {
	// Cold-start with comments / reviews / checks already present:
	// hc-4ni.20 changed the contract — the translator now emits
	// per-item events for the snapshot's existing comments/reviews
	// with `BaselineResetCohort = true` (the agent's cutoff gate
	// decides whether to drop them by age) and the lifecycle event
	// also carries the flag for consistency. Status-check events stay
	// suppressed because the cutoff-gate doesn't generalise to check
	// rollups. The dedup baseline captures every snapshot ID
	// regardless so future polls aren't poisoned by the cohort.
	translator, _ := fixedClock(t)
	snap := basePRSnapshot()
	snap.Comments = []github.PRComment{{ID: "IC_1"}, {ID: "IC_2"}}
	snap.Reviews = []github.PRReview{{ID: "PRR_100", State: github.PRReviewApproved}}
	snap.StatusChecks = []github.PRStatusCheck{
		{Name: "build", Conclusion: github.PRCheckSuccess},
	}

	events, next := translator.Translate("run-abc", github.PRPersistedState{}, snap)

	// Lifecycle + 2 comments + 1 review; no status-check event.
	require.Len(t, events, 4)
	assert.Equal(t, EventPROpened, events[0].Type)
	for _, ev := range events {
		assert.True(t, ev.BaselineResetCohort,
			"every event emitted during baseline reset must carry the cohort flag (event=%s)", ev.Type)
		assert.NotEqual(t, EventPRStatusCheck, ev.Type,
			"status-check events stay suppressed on baseline reset")
	}

	// But the baseline still captures everything so future polls dedup.
	assert.Equal(t, []string{"IC_1", "IC_2"}, next.SeenCommentIDs)
	assert.Equal(t, []string{"PRR_100"}, next.SeenReviewIDs)
	assert.Equal(t, []string{"build"}, next.CompletedCheckNames)
}

// TestTranslator_BaselineReset_PropagatesActivityTimestamp pins the
// timestamp posture: cohort-flagged comment events use PRComment.CreatedAt
// (and review events use PRReview.SubmittedAt) as the wire timestamp, not
// the translator clock, so the agent's cutoff gate can compare the
// activity's actual age against its process start. A zero CreatedAt /
// SubmittedAt — gh occasionally omits these for very old payloads —
// falls back to the translator clock so the gate still has a usable
// timestamp; the cohort flag does the routing.
func TestTranslator_BaselineReset_PropagatesActivityTimestamp(t *testing.T) {
	translator, now := fixedClock(t)
	snap := basePRSnapshot()
	commentTs := time.Date(2026, 4, 1, 9, 0, 0, 0, time.UTC)
	reviewTs := time.Date(2026, 4, 2, 9, 0, 0, 0, time.UTC)
	snap.Comments = []github.PRComment{
		{ID: "IC_1", Author: "x", CreatedAt: commentTs},
		{ID: "IC_zero"}, // missing CreatedAt → fall back to translator clock
	}
	snap.Reviews = []github.PRReview{
		{ID: "PRR_100", Author: "y", State: github.PRReviewApproved, SubmittedAt: reviewTs},
		{ID: "PRR_zero", State: github.PRReviewCommented}, // missing SubmittedAt
	}

	events, _ := translator.Translate("run-abc", github.PRPersistedState{}, snap)

	commentByID := make(map[string]BrokerEvent)
	reviewByID := make(map[string]BrokerEvent)
	for _, ev := range events {
		switch ev.Type {
		case EventPRCommented:
			commentByID[ev.PRCommentID] = ev
		case EventPRReviewed:
			reviewByID[ev.PRReviewID] = ev
		}
	}

	require.Contains(t, commentByID, "IC_1")
	assert.True(t, commentTs.Equal(commentByID["IC_1"].Timestamp),
		"cohort comment event Timestamp must be PRComment.CreatedAt")
	assert.True(t, now.Equal(commentByID["IC_zero"].Timestamp),
		"cohort comment without CreatedAt falls back to translator clock")

	require.Contains(t, reviewByID, "PRR_100")
	assert.True(t, reviewTs.Equal(reviewByID["PRR_100"].Timestamp),
		"cohort review event Timestamp must be PRReview.SubmittedAt")
	assert.True(t, now.Equal(reviewByID["PRR_zero"].Timestamp),
		"cohort review without SubmittedAt falls back to translator clock")
}

// TestTranslator_NormalPolls_DoNotFlagCohort pins the inverse contract:
// outside a baseline-reset pass, comment / review events MUST NOT carry
// the cohort flag — otherwise the agent would drop genuinely-new
// activity that happened to land at the same poll cadence.
func TestTranslator_NormalPolls_DoNotFlagCohort(t *testing.T) {
	translator, _ := fixedClock(t)
	snap := basePRSnapshot()
	snap.Comments = []github.PRComment{{ID: "IC_2", Author: "alice"}}
	snap.Reviews = []github.PRReview{{ID: "PRR_200", Author: "bob", State: github.PRReviewApproved}}
	prior := github.PRPersistedState{
		PRNumber:       snap.Number,
		LastState:      snap.State,
		SeenCommentIDs: []string{"IC_1"},
		SeenReviewIDs:  []string{"PRR_100"},
	}

	events, _ := translator.Translate("run-abc", prior, snap)
	require.NotEmpty(t, events)
	for _, ev := range events {
		assert.False(t, ev.BaselineResetCohort,
			"non-reset polls must not flag events as cohort (event=%s id=%s)",
			ev.Type, ev.PRCommentID+ev.PRReviewID)
	}
}

func TestTranslator_LegacyIDFormat_TriggersBaselineReset(t *testing.T) {
	// hc-4ni.17 follow-up: a row decoded from the pre-flip int64-keyed
	// JSON encoding raises LegacyIDFormat on PRPersistedState. The
	// stringified-numeric IDs ("101", "102") in that row can NEVER
	// match a fresh GraphQL node-ID snapshot ("IC_kwDO_..."), so
	// without a baseline reset the broker would re-emit every
	// historical comment / review event on the first post-upgrade
	// poll. The translator must therefore treat LegacyIDFormat as a
	// reset trigger — same posture as the cold-start and PR-retarget
	// paths — and capture the snapshot's IDs as the new dedup
	// baseline without firing per-item events.
	//
	// The PR number is unchanged across the transition (42 → 42); only
	// LegacyIDFormat distinguishes the migration from steady state.
	// After this single poll, fromPollerState drops the flag and the
	// row is rewritten in pure node-ID form, so subsequent polls fall
	// through the normal dedup path.
	translator, _ := fixedClock(t)
	prior := github.PRPersistedState{
		PRNumber:            42,
		LastState:           github.PRStateOpen,
		SeenCommentIDs:      []string{"101", "102"}, // legacy stringified numerics
		SeenReviewIDs:       []string{"200"},
		CompletedCheckNames: []string{"build"},
		LegacyIDFormat:      true,
	}

	snap := basePRSnapshot()
	// Snapshot carries node-IDs that DO NOT match any prior entry.
	// Without a baseline reset, every one of these would emit a fresh
	// EventPRCommented / EventPRReviewed event — exactly the bug.
	snap.Comments = []github.PRComment{
		{ID: "IC_kwDO_alpha", Author: "a"},
		{ID: "IC_kwDO_beta", Author: "b"},
	}
	snap.Reviews = []github.PRReview{
		{ID: "PRR_kwDO_gamma", State: github.PRReviewApproved},
	}
	snap.StatusChecks = []github.PRStatusCheck{
		{Name: "build", Conclusion: github.PRCheckSuccess},
	}

	events, next := translator.Translate("run-abc", prior, snap)

	// Lifecycle + per-item cohort events. Status-check stays
	// suppressed. Every event carries the cohort flag so the
	// downstream gate can decide by age.
	require.NotEmpty(t, events)
	assert.Equal(t, EventPROpened, events[0].Type,
		"baseline reset always surfaces as EventPROpened regardless of cause")
	for _, ev := range events {
		assert.True(t, ev.BaselineResetCohort,
			"legacy-format reset events must carry the cohort flag (event=%s)", ev.Type)
		assert.NotEqual(t, EventPRStatusCheck, ev.Type,
			"status-check events stay suppressed on baseline reset")
	}

	// New dedup baseline reflects the snapshot's node-IDs, NOT the
	// prior numeric strings.
	assert.Equal(t, []string{"IC_kwDO_alpha", "IC_kwDO_beta"}, next.SeenCommentIDs,
		"post-reset dedup set must be the snapshot's node-IDs, not the legacy stringified numerics")
	assert.Equal(t, []string{"PRR_kwDO_gamma"}, next.SeenReviewIDs)
	assert.Equal(t, []string{"build"}, next.CompletedCheckNames)
}

func TestTranslator_RetargetsToDifferentPR(t *testing.T) {
	// A run's branch now maps to a different PR number than prior.
	// The translator must treat the new PR as a baseline reset:
	//
	//   - emit exactly one EventPROpened for the new PR
	//   - not emit comment / review / status-check events for the new
	//     PR's existing activity
	//   - replace the dedup sets with the new PR's IDs (prior's IDs
	//     must NOT bleed through and cause later real activity on the
	//     new PR to be mis-deduped)
	translator, _ := fixedClock(t)
	prior := github.PRPersistedState{
		PRNumber:            42,
		LastState:           github.PRStateClosed,
		SeenCommentIDs:      []string{"IC_1", "IC_2", "IC_3"},
		SeenReviewIDs:       []string{"PRR_100"},
		CompletedCheckNames: []string{"build"},
	}

	snap := basePRSnapshot()
	snap.Number = 99 // different PR
	snap.Comments = []github.PRComment{
		// Shared IDs with the old PR would silently dedup if we
		// failed to reset; keeping one here pins the contract.
		{ID: "IC_1", Author: "a"},
		{ID: "IC_5", Author: "b"},
	}
	snap.Reviews = []github.PRReview{{ID: "PRR_100", State: github.PRReviewApproved}}
	snap.StatusChecks = []github.PRStatusCheck{
		{Name: "build", Conclusion: github.PRCheckSuccess},
	}

	events, next := translator.Translate("run-abc", prior, snap)

	require.NotEmpty(t, events)
	assert.Equal(t, EventPROpened, events[0].Type)
	assert.Equal(t, 99, events[0].PRNumber, "opened event must carry the NEW PR number")
	for _, ev := range events {
		assert.True(t, ev.BaselineResetCohort,
			"retarget events must carry the cohort flag (event=%s)", ev.Type)
		assert.NotEqual(t, EventPRStatusCheck, ev.Type,
			"status-check events stay suppressed on baseline reset")
	}

	assert.Equal(t, 99, next.PRNumber)
	assert.Equal(t, []string{"IC_1", "IC_5"}, next.SeenCommentIDs,
		"dedup set must reflect the new PR, not the old one")
	assert.Equal(t, []string{"PRR_100"}, next.SeenReviewIDs)
	assert.Equal(t, []string{"build"}, next.CompletedCheckNames)
}

func TestTranslator_StableOrdering(t *testing.T) {
	// Regression guard: the same (prior, snapshot) input produces the
	// same next.SeenCommentIDs / SeenReviewIDs / CompletedCheckNames
	// byte-for-byte across runs. Map iteration is randomised in Go,
	// so the translator must sort its output. Use lexically ordered
	// IDs (the GraphQL node-ID prefix is stable; only the suffix
	// drives ordering) so the assertion mirrors the on-disk layout.
	translator, _ := fixedClock(t)
	snap := basePRSnapshot()
	snap.Comments = []github.PRComment{
		{ID: "IC_3"}, {ID: "IC_1"}, {ID: "IC_2"},
	}
	snap.Reviews = []github.PRReview{
		{ID: "PRR_300", State: github.PRReviewApproved},
		{ID: "PRR_100", State: github.PRReviewCommented},
	}
	snap.StatusChecks = []github.PRStatusCheck{
		{Name: "zeta", Conclusion: github.PRCheckSuccess},
		{Name: "alpha", Conclusion: github.PRCheckSuccess},
	}

	_, next := translator.Translate("run-abc", github.PRPersistedState{}, snap)
	assert.Equal(t, []string{"IC_1", "IC_2", "IC_3"}, next.SeenCommentIDs)
	assert.Equal(t, []string{"PRR_100", "PRR_300"}, next.SeenReviewIDs)
	assert.Equal(t, []string{"alpha", "zeta"}, next.CompletedCheckNames)
}

func TestTranslator_ZeroValueDefaultsToTimeNow(t *testing.T) {
	// A Translator{} literal (no NewTranslator) should still work —
	// Translate falls back to time.Now() if the clock is nil. Locks
	// the "no configuration required" ergonomics so callers can
	// instantiate directly without shaking a chain of builders.
	snap := basePRSnapshot()
	translator := &Translator{}
	events, _ := translator.Translate("run-abc", github.PRPersistedState{}, snap)
	require.Len(t, events, 1)
	assert.False(t, events[0].Timestamp.IsZero(),
		"zero-value Translator should stamp events with the real clock")
}

func TestTranslator_EmptySnapshotComments_NoPanic(t *testing.T) {
	// Empty slices must not panic; the translator should produce the
	// correct baseline state with no activity events.
	translator, _ := fixedClock(t)
	snap := basePRSnapshot()

	events, next := translator.Translate("run-abc", github.PRPersistedState{}, snap)
	require.Len(t, events, 1)
	assert.Equal(t, EventPROpened, events[0].Type)
	assert.Empty(t, next.SeenCommentIDs)
	assert.Empty(t, next.SeenReviewIDs)
	assert.Empty(t, next.CompletedCheckNames)
}
