package broker

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/theappiary/honeycomb/internal/broker/process"
	hclog "github.com/theappiary/honeycomb/internal/log"
	"github.com/theappiary/honeycomb/internal/protocol"
)

// fakeProbe is a manually-driven PRRateLimitProbe for the rate-limit
// log tests. RateLimit(ctx) records the number of invocations so the
// test can assert call cadence; an optional scripted error exercises
// the WARN-on-probe-failure path. Subsequent calls return whatever
// the test most recently wrote into rl/rlErr — this lets a single
// test thread the probe through multiple states (e.g. "remaining
// dips below floor, then recovers, then dips again") without
// constructing a new probe per tick.
type fakeProbe struct {
	mu     sync.Mutex
	calls  int
	rl     PRRateLimit
	rlErr  error
	delay  time.Duration // optional: simulate slow probe
	cancel chan struct{} // optional: signal that ctx was cancelled mid-probe
}

func (f *fakeProbe) RateLimit(ctx context.Context) (PRRateLimit, error) {
	f.mu.Lock()
	f.calls++
	rl, rlErr, delay := f.rl, f.rlErr, f.delay
	cancel := f.cancel
	f.mu.Unlock()
	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			if cancel != nil {
				close(cancel)
			}
			return PRRateLimit{}, ctx.Err()
		}
	}
	return rl, rlErr
}

func (f *fakeProbe) Calls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

// setRL atomically rewrites what the next probe call will return.
// Used by hysteresis tests that walk Remaining down through the
// floor and back up.
func (f *fakeProbe) setRL(rl PRRateLimit) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.rl = rl
}

// captureLogs builds a context whose hclog.FromContext returns a
// logger writing every level (DEBUG and up) to the returned buffer
// in slog text format. The text format prefixes every line with
// `level=...` so tests can assert which level a record was emitted
// at by simple string matching — no need to plug in a custom
// slog.Handler just to read the level.
func captureLogs(t *testing.T) (context.Context, *bytes.Buffer) {
	t.Helper()
	var buf bytes.Buffer
	logger := hclog.New(&buf, hclog.Options{Level: slog.LevelDebug})
	return hclog.NewContext(t.Context(), logger), &buf
}

// countLines returns how many times s appears as a substring in
// haystack — counted by scanning each newline-delimited line so a
// single line containing s twice still counts as one occurrence.
// Tests use this to assert "the WARN fired exactly once across N
// ticks" without depending on exact log formatting.
func countLines(haystack, s string) int {
	n := 0
	for line := range strings.SplitSeq(haystack, "\n") {
		if strings.Contains(line, s) {
			n++
		}
	}
	return n
}

// brokerWithProbe constructs a broker wired to the given probe with
// the bare-minimum configuration the rate-limit tests need (a single
// stage entry). The other knobs are left at their zero values so each
// test can dial them in explicitly — making the test's assumptions
// about cadence/floor visible at the call site.
func brokerWithProbe(probe PRRateLimitProbe) *Broker {
	procMgr := process.NewManager()
	return NewBroker(procMgr, []protocol.Stage{protocol.StageRefine}).
		WithPRPollProbe(probe)
}

func TestMaybeLogRateLimit_NoProbe_NoOp(t *testing.T) {
	// No probe configured — the heartbeat must do nothing even if
	// RateLimitLogEvery is set. Otherwise a misconfigured deployment
	// would log "probe nil" warnings on every tick.
	procMgr := process.NewManager()
	b := NewBroker(procMgr, []protocol.Stage{protocol.StageRefine}).
		WithPRPollRateLimitLogEvery(1)
	b.prPollTickCount = 1

	ctx, buf := captureLogs(t)
	require.NotPanics(t, func() { b.maybeLogRateLimit(ctx) })
	assert.Empty(t, buf.String(), "no probe wired ⇒ no log output at any level")
}

func TestMaybeLogRateLimit_DebugOnEveryTick_NoInfoByDefault(t *testing.T) {
	// With the new defaults (LogEvery=0, probe wired), the broker
	// must emit a DEBUG heartbeat every tick — and zero INFO lines.
	// This pins the operator-visible behaviour the design demotes:
	// before this change the same path emitted INFO every tick.
	probe := &fakeProbe{rl: PRRateLimit{Resource: "core", Remaining: 4500, Limit: 5000}}

	b := brokerWithProbe(probe).
		WithPRPollRateLimitLogEvery(0)

	ctx, buf := captureLogs(t)
	for tick := 1; tick <= 5; tick++ {
		b.prPollTickCount = tick
		b.maybeLogRateLimit(ctx)
	}

	out := buf.String()
	assert.Equal(t, 5, probe.Calls(), "probe must fire every tick so the threshold WARN can monitor headroom continuously")
	assert.Equal(t, 5, countLines(out, "level=DEBUG"), "one DEBUG heartbeat per tick")
	assert.Equal(t, 5, countLines(out, "msg=\"pr poll rate-limit\""), "five DEBUG heartbeat records")
	assert.NotContains(t, out, "level=INFO", "INFO heartbeat must be off when LogEvery=0")
	assert.NotContains(t, out, "level=WARN", "no WARN expected — headroom is well above the auto-derived floor")
}

func TestMaybeLogRateLimit_InfoFiresOnConfiguredCadence(t *testing.T) {
	// LogEvery=3 ⇒ INFO heartbeat on tick counts 3, 6, 9, …; DEBUG
	// heartbeat still on every tick. The legacy knob must keep
	// working for operators who want a periodic INFO trace.
	probe := &fakeProbe{rl: PRRateLimit{Resource: "core", Remaining: 4500, Limit: 5000}}

	b := brokerWithProbe(probe).
		WithPRPollRateLimitLogEvery(3)

	ctx, buf := captureLogs(t)
	for tick := 1; tick <= 10; tick++ {
		b.prPollTickCount = tick
		b.maybeLogRateLimit(ctx)
	}

	out := buf.String()
	assert.Equal(t, 10, probe.Calls(), "probe fires every tick regardless of INFO cadence")
	assert.Equal(t, 10, countLines(out, "level=DEBUG"), "DEBUG heartbeat fires every tick")
	// INFO should fire on ticks 3, 6, 9 — three times.
	assert.Equal(t, 3, countLines(out, "level=INFO"),
		"INFO heartbeat must fire only on tick counts that are multiples of LogEvery")
}

func TestMaybeLogRateLimit_ProbeErrorWarns_NoHeartbeatLines(t *testing.T) {
	// A probe failure surfaces as a WARN ("probe failed"), and
	// MUST NOT emit the routine DEBUG/INFO heartbeat for that tick
	// — there's no PRRateLimit struct to log. Subsequent ticks
	// must still call the probe (no latch on errors).
	probe := &fakeProbe{rlErr: errors.New("gh api blew up")}

	b := brokerWithProbe(probe).
		WithPRPollRateLimitLogEvery(1)

	ctx, buf := captureLogs(t)
	b.prPollTickCount = 1
	require.NotPanics(t, func() { b.maybeLogRateLimit(ctx) })
	b.prPollTickCount = 2
	b.maybeLogRateLimit(ctx)

	assert.Equal(t, 2, probe.Calls(), "probe failures must not stop subsequent ticks from probing")
	out := buf.String()
	assert.Equal(t, 2, countLines(out, "msg=\"pr poll rate-limit probe failed\""),
		"each failed probe must surface its own WARN")
	assert.NotContains(t, out, "level=DEBUG", "no DEBUG heartbeat when the probe didn't return a PRRateLimit")
	assert.NotContains(t, out, "level=INFO", "no INFO heartbeat when the probe didn't return a PRRateLimit")
}

func TestMaybeLogRateLimit_ThresholdWarn_AutoFloor_FiresOnceBelow100(t *testing.T) {
	// With Limit=5000 (GitHub default) and no explicit floor, the
	// auto-derived floor is max(100, 0.02*5000) = 100. Walk
	// Remaining below 100 across multiple ticks; assert the WARN
	// fires exactly once (one-shot hysteresis), not once per tick.
	probe := &fakeProbe{rl: PRRateLimit{Resource: "core", Remaining: 50, Limit: 5000}}

	b := brokerWithProbe(probe) // LogEvery defaults to 0

	ctx, buf := captureLogs(t)
	for tick := 1; tick <= 5; tick++ {
		b.prPollTickCount = tick
		b.maybeLogRateLimit(ctx)
	}

	out := buf.String()
	warns := countLines(out, "msg=\"pr poll rate-limit headroom low\"")
	assert.Equal(t, 1, warns, "WARN must fire exactly once per downward crossing, not every tick")
	assert.Contains(t, out, "headroom_floor=100", "auto floor must resolve to 100 for the GitHub default 5000-token bucket")
	assert.Contains(t, out, "remaining=50", "WARN must surface the observed Remaining for ops triage")
}

func TestMaybeLogRateLimit_ThresholdWarn_RecoversAndRefires(t *testing.T) {
	// The whole point of clearing the warned latch on recovery: a
	// rate-limit window that dips, recovers, and dips again must
	// produce two WARNs. Otherwise an operator only learns about
	// the first low-quota window in a long-running broker.
	probe := &fakeProbe{rl: PRRateLimit{Resource: "core", Remaining: 50, Limit: 5000}}

	b := brokerWithProbe(probe)

	ctx, buf := captureLogs(t)

	// Tick 1: below floor ⇒ WARN.
	b.prPollTickCount = 1
	b.maybeLogRateLimit(ctx)

	// Tick 2: still below floor ⇒ no new WARN (latch holds).
	b.prPollTickCount = 2
	b.maybeLogRateLimit(ctx)

	// Tick 3: recover to a healthy value ⇒ no WARN, latch clears.
	probe.setRL(PRRateLimit{Resource: "core", Remaining: 4500, Limit: 5000})
	b.prPollTickCount = 3
	b.maybeLogRateLimit(ctx)

	// Tick 4: dip below floor again ⇒ fresh WARN.
	probe.setRL(PRRateLimit{Resource: "core", Remaining: 25, Limit: 5000})
	b.prPollTickCount = 4
	b.maybeLogRateLimit(ctx)

	// Tick 5: still below floor ⇒ latch holds again, no new WARN.
	b.prPollTickCount = 5
	b.maybeLogRateLimit(ctx)

	out := buf.String()
	warns := countLines(out, "msg=\"pr poll rate-limit headroom low\"")
	assert.Equal(t, 2, warns, "exactly one WARN per downward crossing of the floor")
}

func TestMaybeLogRateLimit_ThresholdWarn_ExplicitFloor(t *testing.T) {
	// An explicit headroom floor must take precedence over the
	// auto-derivation. Set floor=500 with Limit=5000 (auto would
	// pick 100); assert the WARN fires when Remaining=400, since
	// 400 < 500. Also asserts that the WARN log surfaces the
	// configured floor in `headroom_floor`, not the auto value.
	probe := &fakeProbe{rl: PRRateLimit{Resource: "core", Remaining: 400, Limit: 5000}}

	b := brokerWithProbe(probe).
		WithPRPollRateLimitHeadroomFloor(500)

	ctx, buf := captureLogs(t)
	b.prPollTickCount = 1
	b.maybeLogRateLimit(ctx)

	out := buf.String()
	assert.Equal(t, 1, countLines(out, "msg=\"pr poll rate-limit headroom low\""))
	assert.Contains(t, out, "headroom_floor=500", "explicit floor must win over auto-derivation")
}

func TestMaybeLogRateLimit_ThresholdWarn_AutoFloorTwoPercent(t *testing.T) {
	// Custom large bucket: Limit=20000, no explicit floor. Auto
	// floor should resolve to max(100, 0.02*20000)=400. Remaining
	// 350 < 400 ⇒ WARN; Remaining 450 > 400 ⇒ no WARN.
	probe := &fakeProbe{rl: PRRateLimit{Resource: "graphql", Remaining: 350, Limit: 20000}}

	b := brokerWithProbe(probe)

	ctx, buf := captureLogs(t)
	b.prPollTickCount = 1
	b.maybeLogRateLimit(ctx)

	out := buf.String()
	assert.Equal(t, 1, countLines(out, "msg=\"pr poll rate-limit headroom low\""))
	assert.Contains(t, out, "headroom_floor=400", "auto floor on a 20000-token bucket must be 2% (=400)")
}

func TestMaybeLogRateLimit_ThresholdWarn_NoFireWhenAtFloor(t *testing.T) {
	// At-the-floor headroom must NOT trigger a WARN — the contract
	// is `Remaining < floor`, not `<=`. Pinning this off-by-one
	// because flipping it would silently widen the WARN window
	// and produce noise on operators who set floor exactly equal
	// to their alarm threshold.
	probe := &fakeProbe{rl: PRRateLimit{Resource: "core", Remaining: 100, Limit: 5000}}

	b := brokerWithProbe(probe)

	ctx, buf := captureLogs(t)
	b.prPollTickCount = 1
	b.maybeLogRateLimit(ctx)

	out := buf.String()
	assert.NotContains(t, out, "msg=\"pr poll rate-limit headroom low\"",
		"Remaining == floor must NOT fire WARN — only strictly below")
	// And the DEBUG heartbeat must still appear.
	assert.Contains(t, out, "level=DEBUG")
}

func TestMaybeLogRateLimit_ThresholdWarn_ZeroLimitSuppressesAuto(t *testing.T) {
	// Pathological case: probe returns Limit=0 (shouldn't happen
	// from gh, but a bug or a custom probe could). The auto-floor
	// derivation needs Limit; with Limit<=0 we MUST NOT divide by
	// zero or warn against a zero floor (every Remaining would
	// satisfy Remaining < 0). Suppress the WARN entirely in this
	// case — the DEBUG heartbeat still records the anomaly so an
	// operator chasing it down has the data.
	probe := &fakeProbe{rl: PRRateLimit{Resource: "core", Remaining: 0, Limit: 0}}

	b := brokerWithProbe(probe)

	ctx, buf := captureLogs(t)
	b.prPollTickCount = 1
	require.NotPanics(t, func() { b.maybeLogRateLimit(ctx) })

	out := buf.String()
	assert.NotContains(t, out, "msg=\"pr poll rate-limit headroom low\"",
		"Limit<=0 must suppress the auto-floor WARN to avoid divide-by-zero / spurious alerts")
	assert.Contains(t, out, "level=DEBUG", "DEBUG heartbeat must still record the probe result")
}

func TestPRRateLimitProbeAdapter_NilProbeReturnsError(t *testing.T) {
	a := NewPRRateLimitProbeAdapter(nil)
	_, err := a.RateLimit(t.Context())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "nil")
}

func TestWithPRPollRateLimitHeadroomFloor_NegativeCoerced(t *testing.T) {
	// Setter must coerce negatives to zero so a typo in TOML
	// (or future env binding) can't poison the floor with a
	// nonsensical value that disables the WARN entirely.
	procMgr := process.NewManager()
	b := NewBroker(procMgr, []protocol.Stage{protocol.StageRefine}).
		WithPRPollRateLimitHeadroomFloor(-50)
	assert.Equal(t, 0, b.prPollRateLimitHeadroomFloor,
		"negative floor must be coerced to 0 (auto)")
}
