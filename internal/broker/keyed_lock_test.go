package broker

import (
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

// TestKeyedLocker_SerialisesSameKey confirms that two goroutines
// holding Lock(key) for the same key cannot run their critical
// sections concurrently. Without serialisation, two PRCommentsAgent
// and PRCheckFixAgent flushes targeting the same run could interleave
// `git commit` / `git push` operations on the same worktree — the
// shape this lock exists to prevent.
func TestKeyedLocker_SerialisesSameKey(t *testing.T) {
	lk := NewKeyedLocker()
	var inFlight atomic.Int32
	var maxObserved atomic.Int32

	const goroutines = 8
	var wg sync.WaitGroup
	wg.Add(goroutines)
	for range goroutines {
		go func() {
			defer wg.Done()
			lk.Lock("run-1")
			defer lk.Unlock("run-1")
			n := inFlight.Add(1)
			defer inFlight.Add(-1)
			// Track the high-water mark of concurrent holders. If the
			// lock were broken this would exceed 1.
			for {
				prev := maxObserved.Load()
				if n <= prev || maxObserved.CompareAndSwap(prev, n) {
					break
				}
			}
			// Hold for long enough that a contending goroutine has a
			// real chance to land inside the critical section if the
			// lock leaks.
			time.Sleep(5 * time.Millisecond)
		}()
	}
	wg.Wait()

	assert.Equal(t, int32(1), maxObserved.Load(),
		"only one goroutine should ever hold Lock(key) for the same key at once")
}

// TestKeyedLocker_DifferentKeysIndependent confirms that two
// goroutines holding different keys do NOT block each other. A naive
// implementation that uses a single global mutex would still pass
// the same-key test but fail this one.
func TestKeyedLocker_DifferentKeysIndependent(t *testing.T) {
	lk := NewKeyedLocker()

	// Goroutine A holds key A indefinitely until B signals it can
	// release. If different keys serialised against each other,
	// goroutine B would never reach its release-signal Send because
	// it would be blocked waiting for A's mutex.
	bAcquired := make(chan struct{})
	bReleased := make(chan struct{})

	go func() {
		lk.Lock("a")
		defer lk.Unlock("a")
		<-bReleased
	}()

	// Give A a moment to take its lock.
	time.Sleep(5 * time.Millisecond)

	go func() {
		lk.Lock("b")
		close(bAcquired)
		lk.Unlock("b")
	}()

	select {
	case <-bAcquired:
	case <-time.After(time.Second):
		t.Fatal("Lock(\"b\") was blocked by Lock(\"a\") — keys must not share a mutex")
	}
	close(bReleased)
}

// TestKeyedLocker_ZeroValueUsable verifies the zero value of
// KeyedLocker accepts Lock/Unlock without an explicit
// NewKeyedLocker. This matters because the broker wires KeyedLocker
// as a struct field and a constructor-required type would force
// every test that builds an agent inline to call the constructor.
func TestKeyedLocker_ZeroValueUsable(t *testing.T) {
	var lk KeyedLocker
	lk.Lock("k")
	lk.Unlock("k")
	// Re-acquire to confirm the entry was created and is reusable.
	lk.Lock("k")
	lk.Unlock("k")
}

// TestStripedLocker_SerialisesSameKey is the StripedLocker counterpart
// to TestKeyedLocker_SerialisesSameKey: two goroutines holding
// Lock(key) for the same key must not run their critical sections
// concurrently. Because StripedLocker maps every key to a single
// stripe deterministically, the same-key case must serialise just as
// strictly as KeyedLocker does — the bumpLocks call sites in
// DoltStore depend on it.
func TestStripedLocker_SerialisesSameKey(t *testing.T) {
	sl := NewStripedLocker()
	var inFlight atomic.Int32
	var maxObserved atomic.Int32

	const goroutines = 8
	var wg sync.WaitGroup
	wg.Add(goroutines)
	for range goroutines {
		go func() {
			defer wg.Done()
			unlock := sl.Lock("run-1")
			defer unlock()
			n := inFlight.Add(1)
			defer inFlight.Add(-1)
			for {
				prev := maxObserved.Load()
				if n <= prev || maxObserved.CompareAndSwap(prev, n) {
					break
				}
			}
			time.Sleep(5 * time.Millisecond)
		}()
	}
	wg.Wait()

	assert.Equal(t, int32(1), maxObserved.Load(),
		"only one goroutine should ever hold Lock(key) for the same key at once")
}

// TestStripedLocker_DifferentKeysIndependent verifies that two keys
// which hash to DIFFERENT stripes do not block each other. We pick
// keys whose FNV-1a residues mod stripeCount are known-distinct so
// the test's correctness does not depend on a probabilistic argument.
//
// Note: this asserts non-blocking only for keys whose stripe indices
// differ. Two keys that happen to collide on the same stripe DO
// serialise against each other — that is the documented over-
// approximation of StripedLocker, not a bug.
func TestStripedLocker_DifferentKeysIndependent(t *testing.T) {
	sl := NewStripedLocker()

	// Find two keys with distinct stripe indices. Linear probe through
	// trivial keys until the residues differ — guaranteed to terminate
	// well within a handful of attempts because stripeCount is large
	// and FNV-1a has good distribution for short strings.
	keyA, keyB := "a", "b"
	for i := 0; stripeFor(keyA) == stripeFor(keyB); i++ {
		if i > 1000 {
			t.Fatalf("could not find two keys mapping to different stripes — hash distribution looks broken")
		}
		keyB = keyB + "x"
	}

	aAcquired := make(chan struct{})
	bAcquired := make(chan struct{})
	bReleased := make(chan struct{})

	go func() {
		unlock := sl.Lock(keyA)
		defer unlock()
		close(aAcquired)
		<-bReleased
	}()

	// Wait for A to actually hold its stripe before launching B; sleeping
	// is racy and a slow scheduler could let B run first, masking the
	// independence we are trying to assert.
	select {
	case <-aAcquired:
	case <-time.After(time.Second):
		t.Fatalf("goroutine A never acquired Lock(%q) — test setup did not reach the assertion", keyA)
	}

	go func() {
		unlock := sl.Lock(keyB)
		close(bAcquired)
		unlock()
	}()

	select {
	case <-bAcquired:
	case <-time.After(time.Second):
		t.Fatalf("Lock(%q) was blocked by Lock(%q) — keys with different stripes must not share a mutex",
			keyB, keyA)
	}
	close(bReleased)
}

// TestStripedLocker_ZeroValueUsable verifies that a zero-value
// StripedLocker is usable without calling NewStripedLocker; the
// pointer-receiver methods are reached via implicit address-of on the
// addressable local. This matters because DoltStore's zero value (e.g.
// constructed via &DoltStore{} in legacy tests rather than NewDoltStore)
// must remain usable for the bump path even though production callers
// go through the constructor.
func TestStripedLocker_ZeroValueUsable(t *testing.T) {
	var sl StripedLocker
	unlock := sl.Lock("k")
	unlock()
	// Re-acquire to confirm the stripe is reusable.
	unlock = sl.Lock("k")
	unlock()
}

// TestStripedLocker_BoundedGrowth pins the load-bearing property that
// distinguishes StripedLocker from KeyedLocker: the number of
// allocated mutexes is fixed at stripeCount, regardless of how many
// distinct keys the caller has ever locked. Without this guarantee the
// broker's bumpLocks would grow monotonically across a long-running
// process — exactly the unbounded-map behaviour the prior
// sync.Map-based implementation suffered from.
//
// The check is structural rather than statistical: the stripes array
// is fixed-size by definition, so `len` of it is the upper bound on
// allocated mutexes. We exercise 10000 unique keys to make the
// statement concrete (and to surface any future refactor that swapped
// the array for a map without updating this test).
func TestStripedLocker_BoundedGrowth(t *testing.T) {
	sl := NewStripedLocker()

	const uniqueKeys = 10_000
	for i := range uniqueKeys {
		key := "key-" + strconv.Itoa(i)
		unlock := sl.Lock(key)
		unlock()
	}

	assert.Equal(t, stripeCount, len(sl.stripes),
		"StripedLocker must hold exactly stripeCount mutexes regardless of key cardinality — "+
			"a different value here means a future refactor reintroduced unbounded per-key allocation")
}
