package broker

import (
	"sync"
)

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

// stripeCount is the fixed number of mutexes a StripedLocker manages.
// Chosen to balance two competing forces:
//
//   - Memory footprint: every stripe is a sync.Mutex (~8 bytes on 64-bit
//     systems plus alignment), so 1024 stripes cost on the order of
//     16 KiB total — bounded and constant regardless of key cardinality,
//     which is the property the type exists to provide.
//   - Collision probability: with N concurrently-locked keys uniformly
//     distributed across 1024 stripes, the expected number of pairs
//     that share a stripe is N(N-1)/(2*1024). Honeycomb's broker
//     processes a small number of active runs at any one time (each run
//     touches a small number of distinct comment threads / CI checks),
//     so N is realistically in the tens to low hundreds, and the
//     collision rate stays well below the threshold where stripe
//     contention would matter.
//
// The constant is a power of two so the modulo operation could in
// principle be replaced with a bitmask; the compiler likely already
// performs that optimisation, but the choice keeps the door open.
const stripeCount = 1024

// stripeCount must be a power of two so that stripeFor can use a bitmask instead of modulo.
var _ [0]struct{} = [stripeCount & (stripeCount - 1)]struct{}{}

// StripedLocker hands out one mutex per string key by hashing the key
// into a fixed-size pool of stripes. Unlike KeyedLocker — which
// allocates a fresh mutex per distinct key and never reclaims them —
// StripedLocker's memory footprint is bounded by stripeCount and does
// not grow with the number of keys the caller has ever locked.
//
// The trade-off is collisions: two keys that hash to the same stripe
// will serialise against each other even though they are logically
// independent. With stripeCount = 1024 and the small working set the
// broker exhibits, collisions are rare and benign — a colliding caller
// blocks for at most the duration of the other holder's critical
// section, which for the bump-key call sites is a single SQL UPDATE.
//
// Keys are mapped to stripes via FNV-1a, a non-cryptographic hash with
// good distribution for the short composite keys this package uses
// (e.g. "ci\x00<run-id>\x00<thread-root>"). The 32-bit FNV-1a loop is
// inlined directly over the string's bytes in stripeFor, which keeps
// the hot path (Lock on every BumpCommentIteration /
// BumpCheckIteration call) allocation-free — no fnv.Hash32 instance
// and no []byte conversion of the key.
//
// The zero value is usable: all stripes are zero-valued sync.Mutex
// instances, which are valid in their unlocked state. Callers can
// therefore declare `var sl StripedLocker` without an explicit
// constructor.
type StripedLocker struct {
	stripes [stripeCount]sync.Mutex
}

// NewStripedLocker returns a *StripedLocker. The zero value is also
// usable — every sync.Mutex in the array starts in its unlocked state —
// but the constructor exists for symmetry with NewKeyedLocker and to
// give callers a clear allocation point in profiles.
func NewStripedLocker() *StripedLocker {
	return &StripedLocker{}
}

// Lock acquires the stripe mutex for key and returns a function that
// releases it. The returned closure exists so callers can `defer
// unlock()` at the call site without managing a separate Unlock call
// — matching the shape DoltStore.lockBumpKey already exposes to its
// callers.
//
// Two callers passing the same key always observe the same stripe
// (and therefore serialise against each other). Two callers passing
// different keys observe the same stripe with probability 1/stripeCount;
// in the colliding case they serialise as well, which is a
// correctness-preserving over-approximation, not a bug.
func (s *StripedLocker) Lock(key string) func() {
	mu := &s.stripes[stripeFor(key)]
	mu.Lock()
	return mu.Unlock
}

// stripeFor maps key to an index in the stripes array via FNV-1a.
// FNV-1a's output is well-distributed for the short composite keys
// used by lockBumpKey, and as a non-cryptographic hash it costs only
// a handful of XORs and multiplications per byte — well under the
// floor of a sync.Mutex acquisition.
//
// The hash is inlined over the string's bytes (rather than calling
// fnv.New32a + Hash32.Write([]byte(key))) so the hot path makes no
// heap allocations: indexing key[i] avoids the []byte conversion the
// hash/fnv API would otherwise force. The constants below are the
// standard FNV-1a 32-bit offset basis and prime; stripeCount is a
// power of two so the final modulo is folded to a bitmask.
func stripeFor(key string) uint32 {
	const (
		offset32 = 2166136261
		prime32  = 16777619
	)
	h := uint32(offset32)
	for i := 0; i < len(key); i++ {
		h ^= uint32(key[i])
		h *= prime32
	}
	return h & (stripeCount - 1)
}
