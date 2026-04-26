package broker

import (
	"math/rand/v2"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/theappiary/honeycomb/internal/broker/process"
	"github.com/theappiary/honeycomb/internal/protocol"
)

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
