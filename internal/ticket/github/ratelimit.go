package github

import (
	"context"
	"encoding/json"
	"fmt"
	"time"
)

// RateLimit is the broker-visible portion of GitHub's rate_limit
// response — the headroom information operators need to spot a
// pending exhaustion before it becomes a hard failure. We surface
// only the "core" REST bucket today because the PR poller's gh calls
// (`pr list/view`) bill against it; future additions (e.g. graphql
// for advanced queries) would require an additional resource entry
// here.
//
// ResetAt is the wall-clock instant the bucket refills, derived from
// gh's epoch-second `reset` field. Callers (the broker log) format it
// in operator-friendly RFC3339 to make the heartbeat readable.
type RateLimit struct {
	// Resource is the GitHub bucket name (e.g. "core", "graphql"). The
	// default probe reports "core" because that's where `gh pr` calls
	// bill; a future probe could report a different resource by
	// pointing at gh's `--jq` selector.
	Resource string
	// Limit is the total bucket size for the authenticated identity.
	// Stays roughly constant per token; surfaced so operators can spot
	// when a refresh changes the budget.
	Limit int
	// Remaining is the bucket headroom right now.
	Remaining int
	// ResetAt is when the bucket refills.
	ResetAt time.Time
}

// RateLimitProbe shells out to `gh api rate_limit` to fetch the
// authenticated identity's REST headroom. Constructed via
// NewRateLimitProbe; the broker's PRRateLimitProbe interface is
// satisfied by *RateLimitProbe so callers can plug it straight into
// WithPRPollProbe.
//
// The probe is a thin shim over a CommandRunner — same testability
// pattern as Client. A test that wants to assert on log cadence
// without shelling out to gh injects a custom runner via
// WithRateLimitRunner.
type RateLimitProbe struct {
	runner CommandRunner
}

// RateLimitProbeOption configures a RateLimitProbe.
type RateLimitProbeOption func(*RateLimitProbe)

// WithRateLimitRunner overrides the CommandRunner used by the probe
// (test-only). Production callers leave this unset and the probe
// uses the package's defaultRunner.
func WithRateLimitRunner(r CommandRunner) RateLimitProbeOption {
	return func(p *RateLimitProbe) { p.runner = r }
}

// NewRateLimitProbe returns a probe ready to call `gh api rate_limit`.
// gh authentication is taken from the environment (`gh auth status`);
// the probe inherits whichever identity the surrounding gh
// invocations use.
func NewRateLimitProbe(opts ...RateLimitProbeOption) *RateLimitProbe {
	p := &RateLimitProbe{runner: defaultRunner}
	for _, opt := range opts {
		opt(p)
	}
	return p
}

// ghRateLimitResponse is the JSON shape `gh api rate_limit` returns.
// We model only the "core" entry (the bucket the PR poller bills
// against); a full mirror of every resource would be wasted bytes.
type ghRateLimitResponse struct {
	Resources struct {
		Core struct {
			Limit     int   `json:"limit"`
			Remaining int   `json:"remaining"`
			Reset     int64 `json:"reset"`
		} `json:"core"`
	} `json:"resources"`
}

// RateLimit invokes `gh api rate_limit` and returns the parsed core
// REST budget. Any I/O or parse failure is wrapped with context so
// the broker log can attribute the failure cleanly. The returned
// RateLimit is the zero value on error — callers should check err
// before reading fields.
func (p *RateLimitProbe) RateLimit(ctx context.Context) (RateLimit, error) {
	out, err := p.runner(ctx, "gh", "api", "rate_limit")
	if err != nil {
		return RateLimit{}, fmt.Errorf("github rate_limit: %w", err)
	}
	var raw ghRateLimitResponse
	if err := json.Unmarshal(out, &raw); err != nil {
		return RateLimit{}, fmt.Errorf("github rate_limit: parse: %w", err)
	}
	return RateLimit{
		Resource:  "core",
		Limit:     raw.Resources.Core.Limit,
		Remaining: raw.Resources.Core.Remaining,
		ResetAt:   time.Unix(raw.Resources.Core.Reset, 0).UTC(),
	}, nil
}
