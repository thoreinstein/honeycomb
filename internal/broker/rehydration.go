package broker

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	hclog "github.com/theappiary/honeycomb/internal/log"
	"github.com/theappiary/honeycomb/internal/ticket/github"
)

// PRStateViewer is the narrow contract the rehydrator uses to query the
// current GitHub state of a single PR by number. The production
// implementation is *github.Client; tests supply a recorder. Defined
// here so internal/broker doesn't widen its github dependency beyond
// the concrete method it needs.
type PRStateViewer interface {
	ViewPR(ctx context.Context, number int) (github.PRSnapshot, error)
}

// RehydrateOptions configures a single rehydration pass.
type RehydrateOptions struct {
	// Repo is the short newsgroup-slug repo name. Used for logging
	// context only; rehydration does not post to NNTP itself.
	Repo string
	// Viewer is required: without a PR viewer the rehydrator has
	// nothing to check. A nil viewer returns a validation error so a
	// misconfigured daemon fails fast at boot.
	Viewer PRStateViewer
	// Store is required. Rehydration reads RunsNeedingCleanup and
	// writes SetPRState for merged runs it discovers.
	Store RunStore
	// PerPRTimeout bounds each ViewPR call. Zero falls back to
	// defaultRehydratePerPRTimeout.
	PerPRTimeout time.Duration
}

// defaultRehydratePerPRTimeout caps each ViewPR call during boot so a
// wedged gh invocation cannot block daemon startup indefinitely. 15s
// is generous — `gh pr view` over a warm network typically returns in
// under a second — but leaves headroom for a slow auth handshake.
const defaultRehydratePerPRTimeout = 15 * time.Second

// RehydrateResult reports what Rehydrate did on a single pass. Exposed
// for tests and for the daemon's boot log; callers should treat the
// fields as informational.
type RehydrateResult struct {
	// Inspected is the number of runs that passed the eligibility
	// filter (non-Complete cleanup state + non-zero PR number +
	// LastState != "merged") and had ViewPR called for them.
	Inspected int
	// Promoted is the subset of Inspected where ViewPR returned
	// state=="merged" and SetPRState was called successfully. These
	// are the runs whose MergeCleanupAgent will resume cleanup on
	// the next reprocessStuck tick.
	Promoted int
	// Errored counts runs where ViewPR or SetPRState failed. Each
	// failure is logged at WARN inside Rehydrate; the count lets the
	// caller decide whether to surface a boot-time warning.
	Errored int
}

// Rehydrate does a single-shot reconciliation between the RunStore's
// view of pending cleanup and GitHub's current reality. It is intended
// to run once at daemon startup so runs whose PRs merged while the
// daemon was offline get their PRState promoted to "merged" — the only
// signal the MergeCleanupAgent's retry loop checks before re-driving
// cleanup.
//
// The walk is deliberately narrow: it only touches runs that are
// already persisted as needing cleanup AND have a PR number on record.
// Runs whose pipelines never reached the PR-opening stage are left
// alone; runs whose PR is already "merged" on disk are left alone (the
// cleanup agent picks them up on its own ticker). This keeps the boot
// cost proportional to the in-flight cleanup backlog, not to total
// run history.
//
// Errors from individual PR views are logged and swallowed — a single
// flaky gh call shouldn't block the rest of the rehydration. The top-
// level error return covers "couldn't list runs at all", which is
// symptomatic of a Dolt outage the daemon needs to surface.
func Rehydrate(ctx context.Context, opts RehydrateOptions) (RehydrateResult, error) {
	if err := validateRehydrateOptions(opts); err != nil {
		return RehydrateResult{}, err
	}

	perPR := opts.PerPRTimeout
	if perPR <= 0 {
		perPR = defaultRehydratePerPRTimeout
	}

	logger := hclog.FromContext(ctx).With("repo", opts.Repo)

	records, err := opts.Store.RunsNeedingCleanup(ctx)
	if err != nil {
		return RehydrateResult{}, fmt.Errorf("rehydrate: list runs needing cleanup: %w", err)
	}

	var result RehydrateResult
	for _, r := range records {
		if ctx.Err() != nil {
			// Cooperative cancellation: caller is shutting down before
			// rehydration finished. Return what we have — the next
			// daemon boot will pick up the rest.
			logger.InfoContext(ctx, "rehydrate: cancelled mid-walk", hclog.KeyError, ctx.Err(),
				"inspected", result.Inspected, "promoted", result.Promoted, "errored", result.Errored)
			return result, ctx.Err()
		}
		if !eligibleForRehydration(r) {
			continue
		}
		result.Inspected++

		runLogger := logger.With(hclog.KeyRunID, r.RunID, hclog.KeyTicketID, r.TicketID,
			"pr_number", r.PRState.PRNumber)

		viewCtx, cancel := context.WithTimeout(ctx, perPR)
		snap, err := opts.Viewer.ViewPR(viewCtx, r.PRState.PRNumber)
		cancel()
		if err != nil {
			// Advisory: a missing PR (deleted, repo moved) or a
			// transient gh failure should not abort the rest of the
			// pass. The MergeCleanupAgent's ticker retries indefinitely
			// once the daemon is running.
			runLogger.WarnContext(ctx, "rehydrate: view pr failed; leaving state alone",
				hclog.KeyError, err)
			result.Errored++
			continue
		}

		if snap.State != github.PRStateMerged {
			runLogger.DebugContext(ctx, "rehydrate: pr not yet merged",
				"pr_state", string(snap.State))
			continue
		}

		if err := opts.Store.SetPRState(ctx, r.RunID, snap.Number, string(snap.State)); err != nil {
			if errors.Is(err, ErrRunNotFound) {
				// Race: run was pruned between the list and the write.
				// Not an error we can act on.
				runLogger.DebugContext(ctx, "rehydrate: run disappeared between list and write")
				continue
			}
			runLogger.WarnContext(ctx, "rehydrate: persist merged state failed",
				hclog.KeyError, err)
			result.Errored++
			continue
		}
		result.Promoted++
		runLogger.InfoContext(ctx, "rehydrate: promoted pr state to merged; cleanup agent will resume")
	}

	logger.InfoContext(ctx, "rehydrate: pass complete",
		"inspected", result.Inspected,
		"promoted", result.Promoted,
		"errored", result.Errored)
	return result, nil
}

// validateRehydrateOptions enforces the required-field contract so
// callers get a named error instead of a nil-deref deeper in the walk.
func validateRehydrateOptions(opts RehydrateOptions) error {
	if opts.Store == nil {
		return errors.New("rehydrate: store is required")
	}
	if opts.Viewer == nil {
		return errors.New("rehydrate: viewer is required")
	}
	if strings.TrimSpace(opts.Repo) == "" {
		return errors.New("rehydrate: repo is required")
	}
	return nil
}

// eligibleForRehydration reports whether a run record is a candidate
// for the boot-time PR-state check. Split out so the filter is directly
// unit-testable without constructing a full rehydrator.
//
// The eligibility rules mirror the MergeCleanupAgent's retry filter
// inverted: we care about runs the agent CAN'T yet process because
// their PRState.LastState hasn't been promoted to "merged". A run with
// MergeCleanupState == Complete is already done; a run with PRNumber
// == 0 has never opened a PR and nothing for us to check; a run whose
// LastState is already "merged" will be picked up by the agent's own
// ticker — no need to touch it here.
func eligibleForRehydration(r RunRecord) bool {
	if strings.TrimSpace(r.RunID) == "" {
		return false
	}
	if r.MergeCleanupState == CleanupStateComplete {
		return false
	}
	if r.PRState.PRNumber == 0 {
		return false
	}
	if r.PRState.LastState == string(github.PRStateMerged) {
		return false
	}
	return true
}
