package broker

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/theappiary/honeycomb/internal/broker/process"
	"github.com/theappiary/honeycomb/internal/protocol"
)

// fakeProbe is a manually-driven PRRateLimitProbe for the rate-limit
// log tests. RateLimit(ctx) records the number of invocations so the
// test can assert the log cadence; an optional scripted error
// exercises the WARN path.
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
	f.mu.Unlock()
	if f.delay > 0 {
		select {
		case <-time.After(f.delay):
		case <-ctx.Done():
			if f.cancel != nil {
				close(f.cancel)
			}
			return PRRateLimit{}, ctx.Err()
		}
	}
	return f.rl, f.rlErr
}

func (f *fakeProbe) Calls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func TestNextPollDelay_NoJitter(t *testing.T) {
	// With prPollJitter == 0, every call must return the base interval
	// unchanged. The whole point of "no jitter" is determinism.
	procMgr := process.NewManager()
	b := NewBroker(procMgr, []protocol.Stage{protocol.StageRefine})
	for range 5 {
		assert.Equal(t, 30*time.Second, b.nextPollDelay(30*time.Second))
	}
}

func TestNextPollDelay_JitterClampedToBase(t *testing.T) {
	// A jitter larger than the base must not push the next delay past
	// 2× the base — protects against an operator typing the wrong
	// units (e.g. "60" thinking minutes when the field is seconds)
	// and getting an unbounded wait.
	procMgr := process.NewManager()
	b := NewBroker(procMgr, []protocol.Stage{protocol.StageRefine}).
		WithPRPollJitter(time.Hour) // far larger than base

	base := 5 * time.Second
	for range 50 {
		got := b.nextPollDelay(base)
		assert.GreaterOrEqual(t, got, base)
		assert.Less(t, got, 2*base, "jitter must be clamped to <= base")
	}
}

func TestNextPollDelay_DeterministicWithSeededPRNG(t *testing.T) {
	// Seeded generator should produce a reproducible jitter sequence.
	// Two brokers seeded identically must agree call-by-call so
	// jitter is testable without resorting to flake-prone wall-clock
	// inspection.
	procMgr := process.NewManager()
	b1 := NewBroker(procMgr, []protocol.Stage{protocol.StageRefine}).
		WithPRPollJitter(2 * time.Second).
		WithPRPollRand(rand.New(rand.NewPCG(7, 7)))
	b2 := NewBroker(procMgr, []protocol.Stage{protocol.StageRefine}).
		WithPRPollJitter(2 * time.Second).
		WithPRPollRand(rand.New(rand.NewPCG(7, 7)))

	base := 10 * time.Second
	for i := range 5 {
		assert.Equal(t, b1.nextPollDelay(base), b2.nextPollDelay(base),
			"seeded brokers should produce identical jitter at call %d", i)
	}
}

func TestNextPollDelay_NegativeJitterCoerced(t *testing.T) {
	// Setter should refuse negative jitter; verifies the coercion.
	procMgr := process.NewManager()
	b := NewBroker(procMgr, []protocol.Stage{protocol.StageRefine}).
		WithPRPollJitter(-1 * time.Second)
	assert.Equal(t, 5*time.Second, b.nextPollDelay(5*time.Second),
		"negative jitter must be treated as zero")
}

func TestMaybeLogRateLimit_NoProbe_NoOp(t *testing.T) {
	// No probe configured — the heartbeat must do nothing even if
	// RateLimitLogEvery is set. Otherwise a misconfigured deployment
	// would log "probe nil" warnings on every tick.
	procMgr := process.NewManager()
	b := NewBroker(procMgr, []protocol.Stage{protocol.StageRefine}).
		WithPRPollRateLimitLogEvery(1)
	b.prPollTickCount = 1

	// Should return without panic and without invoking anything.
	b.maybeLogRateLimit(t.Context())
}

func TestMaybeLogRateLimit_LogEveryZero_NoProbe(t *testing.T) {
	// RateLimitLogEvery == 0 disables the heartbeat even when a
	// probe is wired. The probe call has a measurable cost (one
	// extra `gh api rate_limit` per tick) and operators who don't
	// want it should not pay it.
	probe := &fakeProbe{rl: PRRateLimit{Resource: "core", Remaining: 4500, Limit: 5000}}

	procMgr := process.NewManager()
	b := NewBroker(procMgr, []protocol.Stage{protocol.StageRefine}).
		WithPRPollProbe(probe).
		WithPRPollRateLimitLogEvery(0)
	b.prPollTickCount = 5

	b.maybeLogRateLimit(t.Context())
	assert.Equal(t, 0, probe.Calls(), "probe must NOT be called when log cadence is zero")
}

func TestMaybeLogRateLimit_FiresOnConfiguredCadence(t *testing.T) {
	// With LogEvery=3, the probe should fire on tick counts 3, 6, 9, …
	// and NOT on intermediate counts. Pin the tick count manually
	// rather than driving the broker so the test is deterministic.
	probe := &fakeProbe{rl: PRRateLimit{Resource: "core", Remaining: 4500, Limit: 5000}}

	procMgr := process.NewManager()
	b := NewBroker(procMgr, []protocol.Stage{protocol.StageRefine}).
		WithPRPollProbe(probe).
		WithPRPollRateLimitLogEvery(3)

	for tick := 1; tick <= 10; tick++ {
		b.prPollTickCount = tick
		b.maybeLogRateLimit(t.Context())
	}
	// Calls expected on tick counts 3, 6, 9 — three total.
	assert.Equal(t, 3, probe.Calls(),
		"probe should fire only on tick counts that are multiples of LogEvery")
}

func TestMaybeLogRateLimit_ProbeErrorDoesNotPanic(t *testing.T) {
	// A probe failure must surface as a WARN log, not a panic, and
	// must not block subsequent ticks.
	probe := &fakeProbe{rlErr: errors.New("gh api blew up")}

	procMgr := process.NewManager()
	b := NewBroker(procMgr, []protocol.Stage{protocol.StageRefine}).
		WithPRPollProbe(probe).
		WithPRPollRateLimitLogEvery(1)

	b.prPollTickCount = 1
	require.NotPanics(t, func() { b.maybeLogRateLimit(t.Context()) })
	// And the next tick should still call the probe again.
	b.prPollTickCount = 2
	b.maybeLogRateLimit(t.Context())
	assert.Equal(t, 2, probe.Calls())
}

func TestPRRateLimitProbeAdapter_NilProbeReturnsError(t *testing.T) {
	a := NewPRRateLimitProbeAdapter(nil)
	_, err := a.RateLimit(t.Context())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "nil")
}
