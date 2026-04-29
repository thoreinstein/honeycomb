package broker

import (
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

// TestDoltStore_LockBumpKey_Bounded pins the load-bearing footprint
// property the StripedLocker switch was made to deliver: no matter
// how many distinct (namespace, runID, key) tuples lockBumpKey is
// called with, the resident mutex count stays bounded at stripeCount.
//
// The prior sync.Map-based implementation grew the broker's per-key
// mutex pool monotonically across the process lifetime. A
// long-running broker handling many runs and many comment threads
// would accumulate one *sync.Mutex entry per ever-locked tuple, with
// no pruning. Switching DoltStore.bumpLocks to StripedLocker bounds
// the pool at stripeCount stripes, regardless of key cardinality.
//
// We exercise lockBumpKey at the DoltStore boundary (rather than
// StripedLocker.Lock directly) so a future refactor that swapped the
// field type back to a per-key map would still trip this assertion —
// the test is anchored on what the call site actually does, not on
// the helper's internals. lockBumpKey does not touch the *sql.DB so
// passing nil here is safe; the test runs as a fast unit test under
// `go test ./internal/broker` without needing the Dolt integration
// harness.
func TestDoltStore_LockBumpKey_Bounded(t *testing.T) {
	store := NewDoltStore(nil)

	// 10000 unique tuples is two orders of magnitude beyond what any
	// realistic broker run accumulates, but the assertion below is
	// structural (the stripes array is fixed-size by definition) so
	// the iteration count exists primarily to document the regression
	// surface — a test that exercises 10 keys would pass even against
	// a per-key map and miss the point.
	const uniqueKeys = 10_000
	for i := range uniqueKeys {
		key := "thread-" + strconv.Itoa(i)
		unlock := store.lockBumpKey("ci", "run-bounded", key)
		unlock()
	}

	assert.Equal(t, stripeCount, len(store.bumpLocks.stripes),
		"DoltStore.bumpLocks must hold exactly stripeCount mutexes regardless "+
			"of how many distinct keys lockBumpKey has serviced — a different "+
			"value here means the field type was changed back to a per-key map")
}

// TestDoltStore_LockBumpKey_SerialisesSameKey complements the
// integration-tagged TestDoltStore_BumpCommentIteration_AtomicUnderConcurrency
// by exercising the lock primitive directly, without a database
// round-trip. It pins that two callers passing the same (namespace,
// runID, key) tuple cannot both hold the bump mutex at once — the
// invariant the bump methods rely on to serialise same-path
// read-modify-write loops against Dolt's missing serialisation at
// the SQL layer.
//
// Useful as a fast guard so a regression in the lock plumbing
// (e.g. a future refactor that accidentally returned independent
// mutexes for the same key) would surface in a unit-test run rather
// than only when the integration harness happens to execute.
func TestDoltStore_LockBumpKey_SerialisesSameKey(t *testing.T) {
	store := NewDoltStore(nil)

	var inFlight atomic.Int32
	var maxObserved atomic.Int32

	const goroutines = 8
	var wg sync.WaitGroup
	wg.Add(goroutines)
	for range goroutines {
		go func() {
			defer wg.Done()
			unlock := store.lockBumpKey("ci", "run-serialise", "thread-1")
			defer unlock()
			n := inFlight.Add(1)
			defer inFlight.Add(-1)
			for {
				prev := maxObserved.Load()
				if n <= prev || maxObserved.CompareAndSwap(prev, n) {
					break
				}
			}
			// Hold for long enough that any contender lands inside the
			// critical section if the lock leaks.
			time.Sleep(5 * time.Millisecond)
		}()
	}
	wg.Wait()

	assert.Equal(t, int32(1), maxObserved.Load(),
		"only one goroutine should ever hold lockBumpKey for the same "+
			"(namespace, runID, key) tuple at once")
}

// TestDoltStore_LockBumpKey_NamespacesDisjoint verifies that the
// "ci" (comment_iterations) and "cfi" (check_fix_iterations) lock
// namespaces do not block each other for the same (runID, key)
// tuple — a comment bump on key "X" must not serialise against a
// check bump on key "X". The two namespaces are encoded into the
// composite hash key, so distinct namespaces produce distinct
// composite keys and (with overwhelming probability) different
// stripes.
//
// In the rare hash-collision case the two would serialise, which is
// correctness-preserving (over-approximation never causes a lost
// update). To keep this test deterministic we only assert that the
// independent path is exercised at all — a reliable distinct-stripe
// pair for the constants used here is checked at construction time.
func TestDoltStore_LockBumpKey_NamespacesDisjoint(t *testing.T) {
	store := NewDoltStore(nil)

	// Probe for a (runID, key) pair whose "ci" and "cfi" composite
	// keys land on DIFFERENT stripes. Skipping on collision would let
	// a future hash/stripeCount change silently disable this test, so
	// instead we mirror the StripedLocker different-keys test and
	// search a small variant space, failing only if no non-colliding
	// pair exists within the bound. With stripeCount = 1024 and FNV-1a's
	// distribution, a collision on every one of 64 trivial variants
	// would itself be a load-bearing signal that something is wrong.
	const (
		baseRunID = "run-namespaces"
		baseKey   = "X"
		maxProbes = 64
	)
	var (
		runID = baseRunID
		key   = baseKey
	)
	{
		found := false
		for i := range maxProbes {
			candRunID := baseRunID + "-v" + strconv.Itoa(i)
			candKey := baseKey + "-v" + strconv.Itoa(i)
			if stripeFor("ci\x00"+candRunID+"\x00"+candKey) != stripeFor("cfi\x00"+candRunID+"\x00"+candKey) {
				runID = candRunID
				key = candKey
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("no (runID, key) variant within %d probes maps the 'ci' and 'cfi' "+
				"composite keys to different stripes — the hash or stripeCount changed in a "+
				"way that defeats namespace separation, which this test exists to pin",
				maxProbes)
		}
	}

	aAcquired := make(chan struct{})
	bAcquired := make(chan struct{})
	bReleased := make(chan struct{})

	go func() {
		unlock := store.lockBumpKey("ci", runID, key)
		defer unlock()
		close(aAcquired)
		<-bReleased
	}()

	// Wait for the first goroutine to actually hold its lock before
	// launching the second; sleeping is racy and a slow scheduler
	// could let B run first, masking the independence we're asserting.
	select {
	case <-aAcquired:
	case <-time.After(time.Second):
		t.Fatal("comment-iteration goroutine never acquired its lock — test setup did not reach the assertion")
	}

	go func() {
		unlock := store.lockBumpKey("cfi", runID, key)
		close(bAcquired)
		unlock()
	}()

	select {
	case <-bAcquired:
	case <-time.After(time.Second):
		t.Fatal("comment-iteration lock blocked check-iteration lock for the same key — namespaces must be disjoint")
	}
	close(bReleased)
}
