package broker

import (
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
