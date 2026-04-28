package broker

import "sync"

// KeyedLocker hands out one mutex per string key, lazily allocated on
// first use. Multiple agents that need to serialise per-run worktree
// access (PRCommentsAgent, PRCheckFixAgent) share a single
// *KeyedLocker so two agents racing on the same run's branch — both
// committing and pushing in the same worktree — can never interleave
// their git operations.
//
// Two callers asking for the same key see the same *sync.Mutex; two
// callers asking for different keys see independent mutexes and never
// block each other. The internal map grows monotonically: per-key
// mutexes are not garbage-collected when their last holder releases,
// because doing so safely would require a second layer of locking and
// a refcount on every Lock/Unlock pair. For the broker's working set
// (one entry per active run, bounded by the broker's run cohort) the
// resulting footprint is negligible.
//
// The zero value is usable: callers can declare `var lk KeyedLocker`
// and start invoking Lock/Unlock without an explicit constructor.
type KeyedLocker struct {
	mu    sync.Mutex
	locks map[string]*sync.Mutex
}

// NewKeyedLocker returns a fully-initialised *KeyedLocker. The zero
// value is also usable, but the constructor pre-allocates the
// internal map so the first Lock call doesn't pay the lazy-init cost.
func NewKeyedLocker() *KeyedLocker {
	return &KeyedLocker{locks: make(map[string]*sync.Mutex)}
}

// Lock blocks until the mutex for key is available, then returns. The
// mutex is allocated on first use — concurrent Lock(key) calls for the
// same key that arrive before any mutex exists for it will see the
// same allocated entry by virtue of the outer guard mutex.
//
// Pair every Lock(key) with Unlock(key) (typically via defer). An
// empty key is a valid (and shared) bucket — callers must not pass it
// expecting unique-per-call serialisation.
func (l *KeyedLocker) Lock(key string) {
	l.mutexFor(key).Lock()
}

// Unlock releases the mutex for key. Calling Unlock without a prior
// Lock on the same key panics on the underlying sync.Mutex, matching
// the contract of the standard library — callers should not invoke
// Unlock from a goroutine that did not hold the lock.
func (l *KeyedLocker) Unlock(key string) {
	l.mutexFor(key).Unlock()
}

// mutexFor returns the *sync.Mutex registered for key, allocating it
// on first use. The outer guard mutex serialises map mutations so two
// goroutines racing on a fresh key cannot each allocate their own
// mutex (which would let both proceed past Lock concurrently — the
// bug this helper exists to prevent).
func (l *KeyedLocker) mutexFor(key string) *sync.Mutex {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.locks == nil {
		l.locks = make(map[string]*sync.Mutex)
	}
	m, ok := l.locks[key]
	if !ok {
		m = &sync.Mutex{}
		l.locks[key] = m
	}
	return m
}
