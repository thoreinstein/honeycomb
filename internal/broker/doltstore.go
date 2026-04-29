package broker

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"sort"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"

	"github.com/theappiary/honeycomb/internal/broker/task"
	"github.com/theappiary/honeycomb/internal/protocol"
)

// doltSerializationRetries bounds how many times the store will
// re-issue a single-statement write that Dolt aborted with a
// serialization failure (MySQL error 1213 / SQLSTATE 40001). Dolt uses
// optimistic concurrency control: two transactions that modify the
// same row both proceed, and the one that commits second is aborted
// with "serialization failure" so the client can retry on a fresh
// snapshot. For idempotent narrow setters (like SetPRState) a bounded
// retry is the standard recovery — the write is pure overwrite of the
// same two JSON keys, so replaying it on fresh state produces the
// intended effect without compound drift.
//
// Five attempts is ample for the expected contention surface: a single
// PRPollerSink goroutine racing a burst of PRAutoOpener completions,
// where the opener writes happen at most a few times per run. A higher
// cap would only matter under pathological test stress; production
// contention is nowhere near that busy.
const doltSerializationRetries = 5

// IsDoltSerializationFailure reports whether err is a retryable Dolt
// serialization failure. Dolt surfaces optimistic-commit conflicts as
// MySQL error 1213 with SQLSTATE 40001 — the same envelope MySQL's
// InnoDB engine uses for deadlock retries, so the driver's
// *mysql.MySQLError is the authoritative source. String matching on
// the message is deliberately avoided: the wording varies between
// Dolt versions ("serialization failure:", "transaction conflicts
// with a committed transaction", …) and errors.As keeps the check
// forward-compatible.
//
// Exported so the external-package concurrency integration test in
// doltstore_test.go (package broker_test) can classify store errors
// the same way production does rather than re-implementing a
// string-fragment check that would drift across Dolt versions.
func IsDoltSerializationFailure(err error) bool {
	var me *mysql.MySQLError
	if !errors.As(err, &me) {
		return false
	}
	if me.Number == 1213 {
		return true
	}
	// SQLSTATE 40001 is the SQL-standard class for transaction
	// serialization failures; keep the check as a belt-and-suspenders
	// match in case a future Dolt release changes the vendor error
	// number while keeping the SQLSTATE stable.
	return string(me.SQLState[:]) == "40001"
}

// DoltStore is a RunStore backed by a Dolt SQL database.
type DoltStore struct {
	db *sql.DB

	// bumpLocks serialises concurrent BumpCommentIteration /
	// BumpCheckIteration calls that target the same (runID, JSON path)
	// pair. The DB-level UPDATE that the bump methods issue is a single
	// statement that reads pre-UPDATE pr_state and writes the
	// incremented value, but Dolt does NOT serialise concurrent
	// auto-commit writes to the same JSON path: two transactions that
	// race the same (runID, key) both read the same pre-increment
	// value and both write n+1, dropping one increment. Explicit
	// SERIALIZABLE transactions and SELECT...FOR UPDATE produce the
	// same outcome — Dolt's optimistic-concurrency model surfaces
	// commit-time conflicts only for distinct-path JSON writes (which
	// it merges) and column-level conflicts on non-JSON columns; it
	// does not flag same-path read-modify-write loops.
	//
	// The application-level lock closes that window. Per-key
	// granularity matches the actual atomicity contract — concurrent
	// bumps on different (runID, path) pairs run in parallel.
	//
	// Implementation: a fixed-pool StripedLocker rather than a per-key
	// map. The prior sync.Map-based implementation grew monotonically
	// across the broker's lifetime — every distinct (namespace, runID,
	// key) tuple ever locked left a sync.Mutex resident, and a
	// long-running process processing many runs and comment threads
	// accumulated lock entries indefinitely. StripedLocker bounds the
	// memory footprint at stripeCount mutexes (a constant, ~16 KiB)
	// regardless of how many distinct keys have ever been locked.
	// Two keys that hash to the same stripe serialise against each
	// other when neither would in a per-key implementation; with
	// stripeCount = 1024 and the broker's small concurrent working
	// set the collision rate is negligible and a colliding caller
	// blocks for at most one bump's UPDATE round-trip.
	//
	// Honeycomb is documented as local-first / single-process
	// (CLAUDE.md: "Local-first — no K8s, no cloud, no managed
	// services"), so a process-local lock is sufficient. A future
	// multi-process deployment would need a database-level primitive
	// (a counters table with INSERT...ON DUPLICATE KEY UPDATE, an
	// advisory lock, or equivalent) — flagged here so the constraint
	// is explicit at the call site rather than buried in a design
	// note.
	bumpLocks StripedLocker
}

// NewDoltStore creates a DoltStore using the provided *sql.DB connection.
// The bumpLocks field is left as its zero value, which is a usable
// StripedLocker with all stripes in the unlocked state — no explicit
// initialisation is required.
func NewDoltStore(db *sql.DB) *DoltStore {
	return &DoltStore{db: db}
}

// lockBumpKey acquires the per-key bump mutex for (runID, key) and
// returns a function that releases it. Used by BumpCommentIteration
// and BumpCheckIteration to serialise concurrent bumps that target
// the same JSON path; see the bumpLocks field doc for the rationale.
//
// The namespace prefix (e.g. "ci" for comment_iterations, "cfi" for
// check_fix_iterations) keeps the lock space disjoint between the
// two bump methods at the hashing layer: the composite key
// "<namespace>\x00<runID>\x00<key>" hashes independently for the two
// namespaces, so a comment bump on key "X" and a check bump on key
// "X" map to (almost certainly) different stripes and do not
// serialise against each other. NUL bytes are used as separators
// because they cannot appear in any of the three components, so two
// distinct triples cannot collide into the same composite key.
func (s *DoltStore) lockBumpKey(namespace, runID, key string) func() {
	return s.bumpLocks.Lock(namespace + "\x00" + runID + "\x00" + key)
}

// iterationNamespace identifies which loop-guard counter
// atomicBumpIteration mutates. Encoding the path as a typed enum (rather
// than passing the JSON path as a string) keeps the SQL templates and
// per-namespace metadata in a single switch with a default that errors
// on unknown values, eliminating the dynamic-string-into-SQL surface
// that an earlier revision relied on. Every caller passes one of the
// pre-declared constants below; an unknown value at runtime is a
// programmer error and surfaces as a hard error rather than executing a
// mis-pathed UPDATE.
type iterationNamespace int

const (
	// iterationComments selects the per-thread comment-loop counter at
	// PRState.CommentIterations[threadRoot]. Used by BumpCommentIteration.
	iterationComments iterationNamespace = iota + 1

	// iterationChecks selects the per-check fix-loop counter at
	// PRState.CheckFixIterations[checkName]. Used by BumpCheckIteration.
	iterationChecks
)

// commentBumpQuery is the single-statement nested JSON_SET update that
// increments PRState.CommentIterations[<keyPath>] inside pr_state. The
// '$.comment_iterations' parent path is hardcoded — it is structural
// SQL that JSON_SET cannot accept as a bound parameter — and is byte-
// identical to the value the prior fmt.Sprintf-based revision
// interpolated. Pre-declaring the literal here removes the string-into-
// SQL step entirely so the query is constant at compile time; the only
// values the driver substitutes are bound parameters (the leaf JSON
// path bound twice as `?`, the timestamp, and the run_id).
const commentBumpQuery = `UPDATE pipeline_runs
SET pr_state = JSON_SET(
        COALESCE(pr_state, JSON_OBJECT()),
        '$.comment_iterations',
            COALESCE(JSON_EXTRACT(pr_state, '$.comment_iterations'), JSON_OBJECT()),
        ?,
            JSON_EXTRACT(
                CONCAT('[', COALESCE(CAST(JSON_EXTRACT(pr_state, ?) AS UNSIGNED), 0) + 1, ']'),
                '$[0]'
            )
    ),
    updated_at = ?
WHERE run_id = ?`

// checkBumpQuery is the CheckFixIterations counterpart to
// commentBumpQuery. Same shape, with '$.check_fix_iterations' as the
// hardcoded parent path. Kept as a separate constant rather than
// computed by string concatenation so a `git grep '$.check_fix_iterations'`
// surfaces every place the path appears.
const checkBumpQuery = `UPDATE pipeline_runs
SET pr_state = JSON_SET(
        COALESCE(pr_state, JSON_OBJECT()),
        '$.check_fix_iterations',
            COALESCE(JSON_EXTRACT(pr_state, '$.check_fix_iterations'), JSON_OBJECT()),
        ?,
            JSON_EXTRACT(
                CONCAT('[', COALESCE(CAST(JSON_EXTRACT(pr_state, ?) AS UNSIGNED), 0) + 1, ']'),
                '$[0]'
            )
    ),
    updated_at = ?
WHERE run_id = ?`

// atomicBumpIteration is the shared implementation behind
// BumpCommentIteration and BumpCheckIteration. The two methods only
// differ in which JSON path they target inside pr_state and the
// surrounding metadata (lock namespace prefix, error-message prefix);
// the rest (application-level mutex, nested JSON_SET increment,
// serialisation-retry loop, missing-row probe) is identical. Pulling
// that body into one place keeps the concurrency contract documented
// and verified once, so a fix or regression in either path (e.g.
// dropping the keyPath escape, missing a backoff branch) cannot diverge
// between the two surfaces.
//
// The namespace is a typed enum (iterationNamespace) and the
// per-namespace SQL template, lock prefix, parent JSON path, and error
// prefix are looked up by switch with a default that errors on unknown
// values. JSON path arguments to JSON_SET are structural and Dolt does
// not accept them as bound parameters, so an earlier revision
// interpolated the path with fmt.Sprintf — encoding the per-namespace
// SQL as constants here removes that dynamic-string-into-SQL surface
// entirely, and any future caller that forgets to register a namespace
// fails fast rather than producing a mis-pathed UPDATE.
//
// errPrefix appears in every wrapped error so the failing namespace is
// visible to operators without a stack trace (e.g. "doltstore bump
// comment_iterations <run-id>: ..."). lockNamespace is forwarded to
// lockBumpKey so the comment and check bump lock spaces stay disjoint.
//
// The SQL shape is the load-bearing concurrency primitive — see the
// BumpCommentIteration / BumpCheckIteration doc comments for why a
// single-statement nested JSON_SET (rather than SELECT-then-UPDATE) is
// required, and why the JSON_EXTRACT(CONCAT('[', expr, ']'), '$[0]')
// wrapper preserves the JSON integer type on Dolt.
func (s *DoltStore) atomicBumpIteration(ctx context.Context, ns iterationNamespace, runID, key string) error {
	var (
		query         string
		lockNamespace string
		parentPath    string
		errPrefix     string
	)
	switch ns {
	case iterationComments:
		query = commentBumpQuery
		lockNamespace = "ci"
		parentPath = `$.comment_iterations`
		errPrefix = "doltstore bump comment_iterations"
	case iterationChecks:
		query = checkBumpQuery
		lockNamespace = "cfi"
		parentPath = `$.check_fix_iterations`
		errPrefix = "doltstore bump check_fix_iterations"
	default:
		// Defensive — atomicBumpIteration is unexported and the only
		// callers are BumpCommentIteration / BumpCheckIteration, both of
		// which pass a constant. An unknown value here means a future
		// caller was added without updating this switch; surface it as a
		// hard error rather than executing a mis-pathed or empty UPDATE.
		return fmt.Errorf("doltstore bump iteration %s: unknown namespace %d", runID, ns)
	}

	// Serialise concurrent bumps targeting the same (lockNamespace,
	// runID, key). Dolt does not serialise same-path read-modify-write
	// at the SQL layer, so the application has to. See the
	// DoltStore.bumpLocks field doc for the full rationale.
	defer s.lockBumpKey(lockNamespace, runID, key)()

	// Build the leaf JSON path '<parentPath>."<escaped-key>"'. The
	// helper escapes embedded `\` and `"` so a pathological key cannot
	// produce an invalid path expression — current callers (PRCommentsAgent
	// thread roots, PRCheckFixAgent check names) do not contain those
	// characters but the escape is cheap and keeps the helper safe for
	// future callers. The result is bound as a `?` parameter twice (one
	// for the JSON_SET key argument, one for the JSON_EXTRACT path that
	// reads the prior count); binding keeps user-controlled key contents
	// out of the SQL text.
	keyPath := jsonPathQuotedKey(parentPath+`.`, key)

	var lastErr error
	for attempt := range doltSerializationRetries {
		if ctx.Err() != nil {
			return fmt.Errorf("%s %s: %w", errPrefix, runID, ctx.Err())
		}
		if attempt > 0 {
			ceiling := min(time.Duration(10*(1<<(attempt-1)))*time.Millisecond, 80*time.Millisecond)
			backoff := time.Duration(rand.Int64N(int64(ceiling)))
			select {
			case <-ctx.Done():
				return fmt.Errorf("%s %s: %w", errPrefix, runID, ctx.Err())
			case <-time.After(backoff):
			}
		}

		res, err := s.db.ExecContext(ctx, query, keyPath, keyPath, time.Now(), runID)
		if err != nil {
			if IsDoltSerializationFailure(err) {
				lastErr = err
				continue
			}
			return fmt.Errorf("%s %s: %w", errPrefix, runID, err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			return fmt.Errorf("%s %s: rows affected: %w", errPrefix, runID, err)
		}
		if n == 0 {
			// An increment never produces an identical blob (n+1 always
			// differs from n), so zero rows affected here can only mean
			// the row is missing. Probe to disambiguate from any
			// driver-specific RowsAffected oddity and surface
			// ErrRunNotFound for the missing-row case.
			var exists int
			probe := s.db.QueryRowContext(ctx, `SELECT 1 FROM pipeline_runs WHERE run_id = ?`, runID)
			if err := probe.Scan(&exists); err != nil {
				if errors.Is(err, sql.ErrNoRows) {
					return fmt.Errorf("%s %s: %w", errPrefix, runID, ErrRunNotFound)
				}
				return fmt.Errorf("%s %s: verify row: %w", errPrefix, runID, err)
			}
			// Row exists but the UPDATE reported zero rows affected.
			// This should not happen for a true increment; treat it as
			// transient and retry against a fresh snapshot rather than
			// silently claiming success.
			lastErr = fmt.Errorf("zero rows affected for existing run %s", runID)
			continue
		}
		return nil
	}
	return fmt.Errorf("%s %s: bump iteration failed after %d attempts: %w",
		errPrefix, runID, doltSerializationRetries, lastErr)
}

// Upsert inserts or updates the run record in the pipeline_runs table.
// CurrentStageResultID and CurrentGateResultID are persisted as nullable
// strings — empty Go strings round-trip as SQL NULL so callers can
// observe "no slot allocated" without a separate sentinel value.
//
// A zero-valued PRState marshals to SQL NULL on INSERT so a cold-start
// reader can distinguish "never polled" from "polled, nothing found".
// On UPDATE (the ON DUPLICATE KEY path), pr_state is preserved via
// COALESCE when the incoming value is NULL: Upsert is called from
// every broker write path (stage transitions, gate decisions, …), and
// most of those carry a zero PRState through the RunRecord. Without
// the COALESCE, every non-poller Upsert would clobber the poller's
// dedup/baseline snapshot, forcing the poller to re-emit historical
// comment/review/check events on the next tick. The PRPollerSink is
// the sole caller that intends a non-zero PRState, and its SaveState
// path explicitly reads-modifies-writes so the other fields round-trip
// untouched.
func (s *DoltStore) Upsert(ctx context.Context, r RunRecord) error {
	// merge_cleanup_state uses the same COALESCE(VALUES(col), col)
	// pattern as pr_state: Upsert is the common broker write path,
	// and most callers (stage transitions, gate decisions, poller
	// snapshots) carry an empty CleanupState through RunRecord. Without
	// the COALESCE a non-cleanup Upsert would clobber the agent's
	// progress marker and force the MergeCleanupAgent to redo phases it
	// had already completed. SetMergeCleanupState is the dedicated
	// setter that intends to write the column; Upsert only carries it
	// forward when the caller has explicitly populated the field.
	query := `INSERT INTO pipeline_runs (
	run_id, ticket_id, state, stage, gate_index, retry_count,
	current_stage_result_id, current_gate_result_id, pr_state,
	merge_cleanup_state, created_at, updated_at
)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON DUPLICATE KEY UPDATE state = VALUES(state), stage = VALUES(stage),
	gate_index = VALUES(gate_index), retry_count = VALUES(retry_count),
	current_stage_result_id = VALUES(current_stage_result_id),
	current_gate_result_id = VALUES(current_gate_result_id),
	pr_state = COALESCE(VALUES(pr_state), pr_state),
	merge_cleanup_state = COALESCE(VALUES(merge_cleanup_state), merge_cleanup_state),
	updated_at = VALUES(updated_at)`

	createdAt := r.CreatedAt
	updatedAt := r.UpdatedAt
	if updatedAt.IsZero() {
		updatedAt = time.Now()
	}
	if createdAt.IsZero() {
		createdAt = updatedAt
	}

	prStateJSON, err := marshalPRState(r.PRState)
	if err != nil {
		return fmt.Errorf("doltstore upsert: encode pr_state: %w", err)
	}

	_, err = s.db.ExecContext(ctx, query,
		r.RunID, r.TicketID, string(r.State), string(r.Stage),
		r.GateIndex, r.RetryCount,
		nullString(r.CurrentStageResultID), nullString(r.CurrentGateResultID),
		prStateJSON,
		nullString(string(r.MergeCleanupState)),
		createdAt, updatedAt,
	)
	if err != nil {
		return fmt.Errorf("doltstore upsert: %w", err)
	}
	return nil
}

// SetMergeCleanupState writes just the merge_cleanup_state column for
// a run. Used by the MergeCleanupAgent to advance its progress marker
// one phase at a time without a full RunRecord round-trip; the narrow
// update avoids clobbering fields the poller or broker may have
// written in between.
//
// Returns ErrRunNotFound (via errors.Is) when the run does not exist.
func (s *DoltStore) SetMergeCleanupState(ctx context.Context, runID string, state CleanupState) error {
	query := `UPDATE pipeline_runs SET merge_cleanup_state = ?, updated_at = ? WHERE run_id = ?`
	res, err := s.db.ExecContext(ctx, query, nullString(string(state)), time.Now(), runID)
	if err != nil {
		return fmt.Errorf("doltstore set merge_cleanup_state %s: %w", runID, err)
	}
	// RowsAffected is best-effort — Dolt's driver implements it, but
	// an Upsert path that didn't change any bytes still returns 0 here.
	// Distinguish "missing row" from "no-op write" via a follow-up read
	// only when rows==0, keeping the happy path to a single round-trip.
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("doltstore set merge_cleanup_state %s: rows affected: %w", runID, err)
	}
	if n == 0 {
		// Could be "no row" or "same value already persisted". A
		// cheap SELECT tells us which; ErrRunNotFound is the signal
		// the agent needs to abandon a stale run reference.
		var exists int
		row := s.db.QueryRowContext(ctx, `SELECT 1 FROM pipeline_runs WHERE run_id = ?`, runID)
		if err := row.Scan(&exists); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return fmt.Errorf("doltstore set merge_cleanup_state %s: %w", runID, ErrRunNotFound)
			}
			return fmt.Errorf("doltstore set merge_cleanup_state %s: verify row: %w", runID, err)
		}
	}
	return nil
}

// SetPRState writes just the pr_number and last_state keys inside the
// pr_state JSON blob for a run. Kept as a narrow setter (like
// SetMergeCleanupState) so the PRAutoOpener's one-shot write at
// PR-creation time cannot race a concurrent SetMergeCleanupState
// advance: the UPDATE SET clause only names pr_state and updated_at,
// so merge_cleanup_state is never read or written by this path.
//
// Implementation — atomic JSON_SET, NOT read-modify-write. A prior
// revision did a SELECT + UPDATE inside a transaction and merged the
// blob in Go. The reviewer flagged that a transaction alone does not
// prevent a concurrent poller Upsert from committing between the
// SELECT and the UPDATE, which would cause SeenCommentIDs / SeenReviewIDs
// / CompletedCheckNames / CommentIterations / LastObservedUpdAt to be
// reverted to the stale snapshot the setter had read. That critique is
// correct — MySQL REPEATABLE READ gives transaction A a consistent
// snapshot of rows it has already read but does not block a
// simultaneous write from transaction B landing between A's read and
// A's write. SELECT ... FOR UPDATE would close the gap by taking an
// X-lock on the row, but a single-statement JSON_SET update goes
// further: it eliminates the read-modify-write entirely. The poller's
// fields are never pulled into the broker's memory, so there is
// nothing stale to write back.
//
// JSON_SET(COALESCE(pr_state, JSON_OBJECT()), '$.pr_number', ?, …)
// mutates only the two target keys atomically on the server. Every
// other key in the blob (seen_comment_ids, seen_review_ids,
// completed_check_names, comment_iterations, last_observed_updated_at)
// is preserved by construction — JSON_SET writes back a NEW JSON value
// with just those two paths replaced, without reading or touching any
// other path. The COALESCE seeds an empty object for cold-start rows
// whose pr_state is still NULL; without it JSON_SET on NULL would
// return NULL and the two paths would not be created.
//
// An empty `state` string is the "do not touch LastState" signal: the
// two-argument JSON_SET (pr_number only) is used instead of the
// three-argument form. This lets the auto-opener's re-discovery branch
// pass through a zero value without downgrading an already-recorded
// LastState.
//
// Returns ErrRunNotFound (via errors.Is) when no row exists. A
// zero-rows-affected result is ambiguous with MySQL/Dolt's convention
// for "no change" idempotent writes, so a follow-up existence probe
// disambiguates missing-row from same-value no-ops — matching the
// pattern in SetMergeCleanupState.
func (s *DoltStore) SetPRState(ctx context.Context, runID string, number int, state string) error {
	var (
		query string
		args  []any
	)
	if state == "" {
		// Two-path JSON_SET: only pr_number is rewritten. last_state is
		// preserved exactly as persisted — or stays absent if the key
		// was never set.
		query = `UPDATE pipeline_runs
SET pr_state = JSON_SET(COALESCE(pr_state, JSON_OBJECT()), '$.pr_number', ?),
    updated_at = ?
WHERE run_id = ?`
		args = []any{number, nil, runID} // placeholder for updated_at, overwritten per attempt
	} else {
		// Three-path JSON_SET: both pr_number and last_state are
		// rewritten. Every other key in the JSON blob (poller-owned
		// dedup slices, timestamps, comment_iterations) is preserved
		// by JSON_SET's definition.
		query = `UPDATE pipeline_runs
SET pr_state = JSON_SET(COALESCE(pr_state, JSON_OBJECT()), '$.pr_number', ?, '$.last_state', ?),
    updated_at = ?
WHERE run_id = ?`
		args = []any{number, state, nil, runID} // placeholder for updated_at, overwritten per attempt
	}
	// Timestamp index is the second-to-last argument in both query
	// shapes; the retry loop refreshes it on every attempt so a retried
	// write reflects the actual wall-clock time it lands rather than
	// the time the first attempt started.
	tsIdx := len(args) - 2

	// Retry loop for Dolt's optimistic-serialization aborts. The write
	// is a single idempotent UPDATE — replaying it is always safe
	// because JSON_SET just rewrites the same two keys to the same
	// values regardless of what the intervening writer changed on the
	// other keys. Context cancellation is honoured between attempts so
	// a shutdown doesn't stretch the retry into a hang.
	//
	// A jittered backoff between retries keeps two goroutines that
	// serialisation-failed on each other from re-colliding in lockstep
	// on the very next attempt — a fixed-schedule backoff would have
	// each losing writer sleep the same duration and retry at the
	// same instant. The ceiling doubles per attempt (10ms, 20ms, 40ms,
	// 80ms) and the actual sleep is a uniform random draw in
	// [0, ceiling) so two retrying goroutines almost always pick
	// different wake-up points. Whole retry budget still clears in
	// well under a second even at the cap — acceptable for a write
	// that only fires at PR-open time.
	var lastErr error
	for attempt := range doltSerializationRetries {
		if ctx.Err() != nil {
			return fmt.Errorf("doltstore set pr_state %s: %w", runID, ctx.Err())
		}
		if attempt > 0 {
			ceiling := min(time.Duration(10*(1<<(attempt-1)))*time.Millisecond, 80*time.Millisecond)
			backoff := time.Duration(rand.Int64N(int64(ceiling)))
			select {
			case <-ctx.Done():
				return fmt.Errorf("doltstore set pr_state %s: %w", runID, ctx.Err())
			case <-time.After(backoff):
			}
		}
		args[tsIdx] = time.Now()
		res, err := s.db.ExecContext(ctx, query, args...)
		if err != nil {
			if IsDoltSerializationFailure(err) {
				lastErr = err
				continue
			}
			return fmt.Errorf("doltstore set pr_state %s: %w", runID, err)
		}
		// RowsAffected is best-effort — Dolt's driver reports the
		// matched row count, which can be 0 for a write whose JSON_SET
		// produced the same blob the column already held. Distinguish
		// "missing row" from "no-op write" via a follow-up existence
		// probe only when rows==0, matching the pattern in
		// SetMergeCleanupState.
		n, err := res.RowsAffected()
		if err != nil {
			return fmt.Errorf("doltstore set pr_state %s: rows affected: %w", runID, err)
		}
		if n == 0 {
			var exists int
			row := s.db.QueryRowContext(ctx, `SELECT 1 FROM pipeline_runs WHERE run_id = ?`, runID)
			if err := row.Scan(&exists); err != nil {
				if errors.Is(err, sql.ErrNoRows) {
					return fmt.Errorf("doltstore set pr_state %s: %w", runID, ErrRunNotFound)
				}
				return fmt.Errorf("doltstore set pr_state %s: verify row: %w", runID, err)
			}
		}
		return nil
	}
	return fmt.Errorf("doltstore set pr_state %s: serialization failure after %d attempts: %w",
		runID, doltSerializationRetries, lastErr)
}

// AppendSeenCommentIDs writes a deduplicated, sorted union of
// PRState.SeenCommentIDs and the supplied IDs back into the pr_state
// JSON blob in a single atomic round-trip. Used by the
// PRCommentsAgent's APPLY-batch flush to mark every comment in a
// successfully-applied batch as seen.
//
// Implementation — read-then-update with a serialisation-retry loop.
// We can't reuse SetPRState's pure single-statement JSON_SET because
// the new value depends on the previously-persisted slice contents
// (we have to dedupe and sort against whatever was there before).
// Instead, the loop reads the existing seen_comment_ids array, takes
// the sorted union with the supplied IDs, and rewrites just that
// JSON path via JSON_SET — every other key in pr_state is preserved
// by JSON_SET's definition, just like SetPRState. A concurrent poller
// Upsert that races between our read and our update produces a
// MySQL/Dolt serialisation failure (1213/40001), which the retry
// loop recovers by re-reading the latest snapshot.
//
// Empty / nil commentIDs is a successful no-op so the agent can call
// this unconditionally on a flush without first checking the batch
// size. A missing run returns ErrRunNotFound.
func (s *DoltStore) AppendSeenCommentIDs(ctx context.Context, runID string, commentIDs []string) error {
	if len(commentIDs) == 0 {
		return nil
	}

	// Single-statement UPDATE rewrites only the seen_comment_ids path.
	// Other PRState keys (seen_review_ids, completed_check_names,
	// comment_iterations, last_observed_updated_at, pr_number,
	// last_state) round-trip untouched because JSON_SET only mutates
	// the named paths; the rest of the blob is preserved as-is.
	query := `UPDATE pipeline_runs
SET pr_state = JSON_SET(COALESCE(pr_state, JSON_OBJECT()), '$.seen_comment_ids', CAST(? AS JSON)),
    updated_at = ?
WHERE run_id = ?`

	var lastErr error
	for attempt := range doltSerializationRetries {
		if ctx.Err() != nil {
			return fmt.Errorf("doltstore append seen_comment_ids %s: %w", runID, ctx.Err())
		}
		if attempt > 0 {
			ceiling := min(time.Duration(10*(1<<(attempt-1)))*time.Millisecond, 80*time.Millisecond)
			backoff := time.Duration(rand.Int64N(int64(ceiling)))
			select {
			case <-ctx.Done():
				return fmt.Errorf("doltstore append seen_comment_ids %s: %w", runID, ctx.Err())
			case <-time.After(backoff):
			}
		}

		// Read the current pr_state so we can compute the union
		// server-side. A missing row surfaces ErrRunNotFound here so
		// the caller can distinguish a pruned run from a transient
		// store failure without consulting RowsAffected later.
		var prStateRaw sql.NullString
		row := s.db.QueryRowContext(ctx, `SELECT pr_state FROM pipeline_runs WHERE run_id = ?`, runID)
		if err := row.Scan(&prStateRaw); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return fmt.Errorf("doltstore append seen_comment_ids %s: %w", runID, ErrRunNotFound)
			}
			return fmt.Errorf("doltstore append seen_comment_ids %s: read: %w", runID, err)
		}
		existing, err := unmarshalPRState(prStateRaw)
		if err != nil {
			return fmt.Errorf("doltstore append seen_comment_ids %s: decode: %w", runID, err)
		}

		// Union, dedupe, sort. The seen set is small (caps at the run's
		// PR comment count) so a map-backed dedupe is plenty fast and
		// keeps the resulting slice's encoding deterministic for
		// operator diffs.
		seen := make(map[string]struct{}, len(existing.SeenCommentIDs)+len(commentIDs))
		for _, id := range existing.SeenCommentIDs {
			seen[id] = struct{}{}
		}
		for _, id := range commentIDs {
			if id == "" {
				continue
			}
			seen[id] = struct{}{}
		}
		merged := make([]string, 0, len(seen))
		for id := range seen {
			merged = append(merged, id)
		}
		sort.Strings(merged)

		mergedJSON, err := json.Marshal(merged)
		if err != nil {
			return fmt.Errorf("doltstore append seen_comment_ids %s: encode: %w", runID, err)
		}

		res, err := s.db.ExecContext(ctx, query, string(mergedJSON), time.Now(), runID)
		if err != nil {
			if IsDoltSerializationFailure(err) {
				lastErr = err
				continue
			}
			return fmt.Errorf("doltstore append seen_comment_ids %s: %w", runID, err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			return fmt.Errorf("doltstore append seen_comment_ids %s: rows affected: %w", runID, err)
		}
		if n == 0 {
			// Either the row was deleted between our SELECT and our
			// UPDATE (rare — runs are not deleted under normal flow)
			// or the JSON write produced an identical blob (the supplied
			// IDs were already a subset of the persisted slice). Probe
			// existence to disambiguate, matching the SetPRState pattern.
			var exists int
			probe := s.db.QueryRowContext(ctx, `SELECT 1 FROM pipeline_runs WHERE run_id = ?`, runID)
			if err := probe.Scan(&exists); err != nil {
				if errors.Is(err, sql.ErrNoRows) {
					return fmt.Errorf("doltstore append seen_comment_ids %s: %w", runID, ErrRunNotFound)
				}
				return fmt.Errorf("doltstore append seen_comment_ids %s: verify row: %w", runID, err)
			}
		}
		return nil
	}
	return fmt.Errorf("doltstore append seen_comment_ids %s: serialization failure after %d attempts: %w",
		runID, doltSerializationRetries, lastErr)
}

// AppendSeenReviewIDs is the EventPRReviewed counterpart to
// AppendSeenCommentIDs. It rewrites only the seen_review_ids JSON
// path with the deduplicated, sorted union of the existing slice and
// the supplied IDs; every other PRState key is preserved by JSON_SET.
//
// The split is load-bearing: the translator dedups EventPRReviewed
// against PRState.SeenReviewIDs, so a batched APPLY verdict that
// originated from a formal review must land in this slice rather
// than seen_comment_ids — otherwise it would re-emit on every poll
// and the agent would loop on a review that has already been
// applied. See the AppendSeenReviewIDs doc comment on RunStore.
//
// Implementation notes mirror AppendSeenCommentIDs: a serialisation-
// retry loop around a single-row read-then-update so a concurrent
// poller Upsert is recovered automatically. Empty / nil reviewIDs
// is a successful no-op.
func (s *DoltStore) AppendSeenReviewIDs(ctx context.Context, runID string, reviewIDs []string) error {
	if len(reviewIDs) == 0 {
		return nil
	}

	query := `UPDATE pipeline_runs
SET pr_state = JSON_SET(COALESCE(pr_state, JSON_OBJECT()), '$.seen_review_ids', CAST(? AS JSON)),
    updated_at = ?
WHERE run_id = ?`

	var lastErr error
	for attempt := range doltSerializationRetries {
		if ctx.Err() != nil {
			return fmt.Errorf("doltstore append seen_review_ids %s: %w", runID, ctx.Err())
		}
		if attempt > 0 {
			ceiling := min(time.Duration(10*(1<<(attempt-1)))*time.Millisecond, 80*time.Millisecond)
			backoff := time.Duration(rand.Int64N(int64(ceiling)))
			select {
			case <-ctx.Done():
				return fmt.Errorf("doltstore append seen_review_ids %s: %w", runID, ctx.Err())
			case <-time.After(backoff):
			}
		}

		var prStateRaw sql.NullString
		row := s.db.QueryRowContext(ctx, `SELECT pr_state FROM pipeline_runs WHERE run_id = ?`, runID)
		if err := row.Scan(&prStateRaw); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return fmt.Errorf("doltstore append seen_review_ids %s: %w", runID, ErrRunNotFound)
			}
			return fmt.Errorf("doltstore append seen_review_ids %s: read: %w", runID, err)
		}
		existing, err := unmarshalPRState(prStateRaw)
		if err != nil {
			return fmt.Errorf("doltstore append seen_review_ids %s: decode: %w", runID, err)
		}

		seen := make(map[string]struct{}, len(existing.SeenReviewIDs)+len(reviewIDs))
		for _, id := range existing.SeenReviewIDs {
			seen[id] = struct{}{}
		}
		for _, id := range reviewIDs {
			if id == "" {
				continue
			}
			seen[id] = struct{}{}
		}
		merged := make([]string, 0, len(seen))
		for id := range seen {
			merged = append(merged, id)
		}
		sort.Strings(merged)

		mergedJSON, err := json.Marshal(merged)
		if err != nil {
			return fmt.Errorf("doltstore append seen_review_ids %s: encode: %w", runID, err)
		}

		res, err := s.db.ExecContext(ctx, query, string(mergedJSON), time.Now(), runID)
		if err != nil {
			if IsDoltSerializationFailure(err) {
				lastErr = err
				continue
			}
			return fmt.Errorf("doltstore append seen_review_ids %s: %w", runID, err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			return fmt.Errorf("doltstore append seen_review_ids %s: rows affected: %w", runID, err)
		}
		if n == 0 {
			var exists int
			probe := s.db.QueryRowContext(ctx, `SELECT 1 FROM pipeline_runs WHERE run_id = ?`, runID)
			if err := probe.Scan(&exists); err != nil {
				if errors.Is(err, sql.ErrNoRows) {
					return fmt.Errorf("doltstore append seen_review_ids %s: %w", runID, ErrRunNotFound)
				}
				return fmt.Errorf("doltstore append seen_review_ids %s: verify row: %w", runID, err)
			}
		}
		return nil
	}
	return fmt.Errorf("doltstore append seen_review_ids %s: serialization failure after %d attempts: %w",
		runID, doltSerializationRetries, lastErr)
}

// BumpCommentIteration atomically increments the per-thread loop-guard
// counter PRState.CommentIterations[threadRoot] for the given run.
// Used by PRCommentsAgent.bumpIteration to record that the agent has
// issued one more automated response on a thread; subsequent comments
// on the same thread compare against the resulting count to short-
// circuit further dispatch once the configured ceiling is reached.
//
// Implementation has two layers:
//
//  1. An application-level mutex on (runID, threadRoot) — see the
//     DoltStore.bumpLocks field doc — that serialises concurrent
//     bumps targeting the same JSON path within one Honeycomb
//     process. This is the load-bearing atomicity primitive: Dolt
//     does NOT serialise same-path read-modify-write at the SQL
//     layer, so the application has to. Empirically (verified in
//     TestDoltStore_BumpCommentIteration_AtomicUnderConcurrency)
//     two concurrent UPDATEs that read the same pre-increment value
//     both write n+1 and Dolt commits both without surfacing a
//     serialisation failure, so without this lock the increment
//     would silently lose updates. Honeycomb is documented as
//     local-first / single-process, so a process-local lock is
//     sufficient.
//  2. A single-statement UPDATE that performs the increment
//     server-side via nested JSON_SET. Once the lock is held no
//     other goroutine can race this row's same-path JSON value, but
//     the SQL is still expressed as a single UPDATE rather than a
//     SELECT-then-UPDATE so concurrent writes to OTHER paths in
//     the same row (sibling PRState fields a poller is appending to,
//     for example) are merged by Dolt's distinct-path JSON
//     concurrency rather than clobbered by a stale read-modify-write.
//
// JSON_SET inside the SET clause runs two path-value assignments
// left to right:
//
//  1. Ensure '$.comment_iterations' exists as an object, preserving
//     the prior contents if present and initialising to {} otherwise.
//     Required because the next assignment writes a member nested
//     inside it; JSON_SET only creates the rightmost path component,
//     so the parent object must already exist when we target a
//     child key.
//  2. Set '$.comment_iterations."<threadRoot>"' to the existing
//     count (read by JSON_EXTRACT against the pre-UPDATE pr_state)
//     plus one — or 1 if the key was absent.
//
// Other PRState keys (seen_comment_ids, seen_review_ids,
// completed_check_names, check_fix_iterations, last_observed_updated_at,
// pr_number, last_state) and every other column on the row
// (merge_cleanup_state, gate_index, stage, …) are preserved by the
// narrow UPDATE — JSON_SET only mutates the named paths and the SET
// clause names only pr_state and updated_at. See
// TestDoltStore_BumpCommentIteration for the narrowness assertions.
//
// Returns ErrRunNotFound when no row exists. An empty threadRoot is
// accepted; the caller's loop guard validates the namespace upstream.
//
// Delegates to atomicBumpIteration with the iterationComments
// namespace, which selects the "ci" lock prefix and the
// '$.comment_iterations' parent path from a constant table — see the
// commentBumpQuery / iterationNamespace declarations. The shared helper
// centralises the application-level mutex, the single-statement JSON_SET
// increment, and the serialisation-retry loop so the comment and check
// bump paths cannot drift in their concurrency contract.
func (s *DoltStore) BumpCommentIteration(ctx context.Context, runID, threadRoot string) error {
	return s.atomicBumpIteration(ctx, iterationComments, runID, threadRoot)
}

// BumpCheckIteration atomically increments the per-check loop-guard
// counter PRState.CheckFixIterations[checkName] for the given run.
// Used by PRCheckFixAgent.bumpCheckIteration to record that the agent
// has made one more remediation attempt for a CI check; subsequent
// terminal-failure events for the same check name compare against the
// resulting count to short-circuit further dispatch once the
// configured ceiling is reached.
//
// Implementation mirrors BumpCommentIteration: an application-level
// mutex on (runID, checkName) serialises concurrent bumps that target
// the same JSON path, layered over a single-statement UPDATE that
// performs the increment server-side via nested JSON_SET. See the
// BumpCommentIteration doc comment for the detailed concurrency
// rationale (in particular why the application lock is load-bearing
// rather than redundant with Dolt's MVCC) and
// TestDoltStore_BumpCheckIteration_AtomicUnderConcurrency for the
// regression pin.
//
// The two methods are kept separate (rather than collapsed into one
// parameterised path) so the call sites self-document which loop-guard
// namespace is being mutated and so test fakes can intercept each
// path independently. The shared SQL/concurrency machinery lives in
// atomicBumpIteration; BumpCheckIteration is the thin namespace-binding
// wrapper that selects iterationChecks — which resolves to the "cfi"
// lock prefix and the '$.check_fix_iterations' parent path via the
// constant switch in atomicBumpIteration.
func (s *DoltStore) BumpCheckIteration(ctx context.Context, runID, checkName string) error {
	return s.atomicBumpIteration(ctx, iterationChecks, runID, checkName)
}

// jsonPathQuotedKey builds a JSON path of the form
// `<prefix>"<escaped-key>"` suitable as the path argument to JSON_SET
// or JSON_EXTRACT. Keys are wrapped in double quotes so non-identifier
// characters that NNTP Message-IDs and CI check names commonly contain
// (`<`, `>`, `@`, `.`, `-`, `/`) are accepted. Embedded backslashes
// and double quotes are escaped per the JSON path grammar; this keeps
// the helper safe for arbitrary key contents the caller may produce
// in the future even though current callers (PRCommentsAgent and
// PRCheckFixAgent) supply keys without those characters.
//
// The returned string is passed as a bound parameter to the Dolt
// driver — it is not interpolated into SQL — so even the unescaped
// form would not be a SQL-injection vector. The escaping exists
// solely to keep the JSON path expression itself well-formed.
func jsonPathQuotedKey(prefix, key string) string {
	escaped := strings.ReplaceAll(key, `\`, `\\`)
	escaped = strings.ReplaceAll(escaped, `"`, `\"`)
	return prefix + `"` + escaped + `"`
}

// RunsNeedingCleanup returns runs whose merge_cleanup_state is not
// terminal (NULL/empty, "ticket_closed", or "knowledge_persisted").
// The MergeCleanupAgent's retry loop calls this periodically so runs
// stuck after a transient external failure — or runs that never saw a
// fresh EventPRMerged because the broker restarted past the
// OPEN -> MERGED edge — still get re-driven to completion.
//
// Rows with merge_cleanup_state = 'complete' are excluded because the
// agent has nothing left to do for them. Everything else is returned;
// callers (the retry loop in particular) filter further in Go on
// PRState.LastState so the tight filter stays alongside the event
// schema rather than leaking into SQL. Ordered by updated_at DESC so
// the most recently touched runs surface first.
func (s *DoltStore) RunsNeedingCleanup(ctx context.Context) ([]RunRecord, error) {
	// `merge_cleanup_state IS NULL OR != 'complete'` captures all three
	// non-terminal phases (pending/ticket_closed/knowledge_persisted).
	// NULL-safe compare is required because pending is encoded as SQL
	// NULL — see the nullString(string(state)) call in Upsert and
	// SetMergeCleanupState — not as an empty string.
	query := `SELECT ` + runRecordColumns + `
FROM pipeline_runs
WHERE merge_cleanup_state IS NULL OR merge_cleanup_state <> 'complete'
ORDER BY updated_at DESC`

	rows, err := s.db.QueryContext(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("doltstore runs needing cleanup: %w", err)
	}
	// rows.Close returns an error only from the underlying driver's
	// release path; scanRunRecords has already drained the cursor
	// (or returned an error we are about to propagate), so a Close
	// failure here would be spurious and mask the real result. This
	// matches the convention used by the other read queries in this
	// file (Active, Get, List) that all suppress Close's return.
	defer rows.Close() //nolint:errcheck // see comment above — spurious Close error would mask scan result

	records, err := scanRunRecords(rows)
	if err != nil {
		return nil, fmt.Errorf("doltstore runs needing cleanup: %w", err)
	}
	return records, nil
}

// RunsWithOpenPR returns runs that have reached the pull-request phase
// and whose PR is still active — i.e. PRState.PRNumber > 0 AND
// PRState.LastState IN ('open', 'closed'). A merged PR is excluded
// because the MergeCleanupAgent owns the post-merge lifecycle (via
// RunsNeedingCleanup), and the daemon's adoption pass would otherwise
// re-park a merged run in PendingMerge waiting for a transition that
// already fired.
//
// JSON_EXTRACT keys off the canonical pr_state shape persisted by
// SetPRState / Upsert (see PRState's JSON tags). A row whose pr_state
// is SQL NULL — every cold-start run that never reached the PR stage —
// makes JSON_EXTRACT return NULL, which fails both the > 0 numeric
// comparison and the IN-list string comparison, so those runs are
// excluded by construction. State is also constrained away from terminal
// values: a completed/cancelled run with a still-open PR is the
// MergeCleanupAgent's concern and re-adopting it as if its pipeline
// were live would wedge the daemon in StatePendingMerge.
//
// Ordered by updated_at DESC so the most recently active runs are
// adopted first; the daemon iterates the result in order and the
// deterministic ordering keeps test assertions stable.
func (s *DoltStore) RunsWithOpenPR(ctx context.Context) ([]RunRecord, error) {
	query := `SELECT ` + runRecordColumns + `
FROM pipeline_runs
WHERE state NOT IN ('completed', 'failed', 'cancelled')
  AND JSON_EXTRACT(pr_state, '$.pr_number') > 0
  AND JSON_UNQUOTE(JSON_EXTRACT(pr_state, '$.last_state')) IN ('open', 'closed')
ORDER BY updated_at DESC`

	rows, err := s.db.QueryContext(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("doltstore runs with open pr: %w", err)
	}
	defer rows.Close() //nolint:errcheck // see Active() — spurious Close error would mask scan result

	records, err := scanRunRecords(rows)
	if err != nil {
		return nil, fmt.Errorf("doltstore runs with open pr: %w", err)
	}
	return records, nil
}

// runRecordColumns is the SELECT list used by every read query so the
// scan order stays in lockstep with scanRunRecord.
const runRecordColumns = `run_id, ticket_id, state, stage, gate_index, retry_count,
	current_stage_result_id, current_gate_result_id, pr_state, merge_cleanup_state,
	created_at, updated_at`

// Active returns all runs not in a terminal state (completed, failed, or cancelled),
// ordered by most recently updated first.
func (s *DoltStore) Active(ctx context.Context) ([]RunRecord, error) {
	query := `SELECT ` + runRecordColumns + `
FROM pipeline_runs WHERE state NOT IN ('completed', 'failed', 'cancelled')
ORDER BY updated_at DESC`

	rows, err := s.db.QueryContext(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("doltstore active: %w", err)
	}
	defer rows.Close() //nolint:errcheck

	records, err := scanRunRecords(rows)
	if err != nil {
		return nil, fmt.Errorf("doltstore active: %w", err)
	}
	return records, nil
}

// Get returns the run record for the given run ID, or ErrRunNotFound when
// no row exists. Other errors are wrapped with context.
func (s *DoltStore) Get(ctx context.Context, runID string) (RunRecord, error) {
	query := `SELECT ` + runRecordColumns + `
FROM pipeline_runs WHERE run_id = ?`

	row := s.db.QueryRowContext(ctx, query, runID)
	r, err := scanRunRecord(row)
	if errors.Is(err, sql.ErrNoRows) {
		return RunRecord{}, fmt.Errorf("doltstore get %s: %w", runID, ErrRunNotFound)
	}
	if err != nil {
		return RunRecord{}, fmt.Errorf("doltstore get %s: %w", runID, err)
	}
	return r, nil
}

// List returns runs matching the filter, ordered by updated_at DESC.
// An empty filter returns every row. Each non-zero filter field is
// AND-combined into the WHERE clause; argument binding keeps user
// strings out of the SQL text.
func (s *DoltStore) List(ctx context.Context, filter RunFilter) ([]RunRecord, error) {
	var clauses []string
	var args []any

	if filter.TicketID != "" {
		clauses = append(clauses, "ticket_id = ?")
		args = append(args, filter.TicketID)
	}
	if len(filter.States) > 0 {
		placeholders := make([]string, len(filter.States))
		for i, st := range filter.States {
			placeholders[i] = "?"
			args = append(args, string(st))
		}
		clauses = append(clauses, "state IN ("+strings.Join(placeholders, ",")+")")
	}
	if filter.Stage != "" {
		clauses = append(clauses, "stage = ?")
		args = append(args, string(filter.Stage))
	}
	if !filter.SinceUpdated.IsZero() {
		clauses = append(clauses, "updated_at >= ?")
		args = append(args, filter.SinceUpdated)
	}

	query := `SELECT ` + runRecordColumns + ` FROM pipeline_runs`
	if len(clauses) > 0 {
		query += " WHERE " + strings.Join(clauses, " AND ")
	}
	query += " ORDER BY updated_at DESC"
	if filter.Limit > 0 {
		query += " LIMIT ?"
		args = append(args, filter.Limit)
	}

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("doltstore list: %w", err)
	}
	defer rows.Close() //nolint:errcheck

	records, err := scanRunRecords(rows)
	if err != nil {
		return nil, fmt.Errorf("doltstore list: %w", err)
	}
	return records, nil
}

// RecordStage appends a stage execution row to pipeline_stages. EndedAt
// is stored as SQL NULL when zero so consumers can distinguish in-flight
// dispatches from completed ones.
func (s *DoltStore) RecordStage(ctx context.Context, r StageRecord) error {
	query := `INSERT INTO pipeline_stages (
	run_id, stage, gate_index, result_message_id, exit_code,
	started_at, ended_at
)
VALUES (?, ?, ?, ?, ?, ?, ?)`

	startedAt := r.StartedAt
	if startedAt.IsZero() {
		startedAt = time.Now()
	}
	var endedAt any
	if !r.EndedAt.IsZero() {
		endedAt = r.EndedAt
	}

	_, err := s.db.ExecContext(ctx, query,
		r.RunID, string(r.Stage), r.GateIndex, r.ResultMessageID,
		r.ExitCode, startedAt, endedAt,
	)
	if err != nil {
		return fmt.Errorf("doltstore record stage: %w", err)
	}
	return nil
}

// StageHistory returns every stage execution row for a run, most recent
// first. An empty result is not an error — runs that never dispatched
// a stage (or whose history is from before the 0003 migration) simply
// return nil.
func (s *DoltStore) StageHistory(ctx context.Context, runID string) ([]StageRecord, error) {
	query := `SELECT run_id, stage, gate_index, result_message_id, exit_code,
		started_at, ended_at
FROM pipeline_stages WHERE run_id = ?
ORDER BY started_at DESC`

	rows, err := s.db.QueryContext(ctx, query, runID)
	if err != nil {
		return nil, fmt.Errorf("doltstore stage history: %w", err)
	}
	defer rows.Close() //nolint:errcheck

	var records []StageRecord
	for rows.Next() {
		var r StageRecord
		var stage string
		var endedAt sql.NullTime
		if err := rows.Scan(&r.RunID, &stage, &r.GateIndex, &r.ResultMessageID,
			&r.ExitCode, &r.StartedAt, &endedAt); err != nil {
			return nil, fmt.Errorf("doltstore stage history scan: %w", err)
		}
		r.Stage = protocol.Stage(stage)
		if endedAt.Valid {
			r.EndedAt = endedAt.Time
		}
		records = append(records, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("doltstore stage history: %w", err)
	}
	return records, nil
}

// RecordVerdict appends a gate verdict row to gate_verdicts.
func (s *DoltStore) RecordVerdict(ctx context.Context, v Verdict) error {
	query := `INSERT INTO gate_verdicts (
	run_id, stage, gate_index, result_message_id, result, rationale,
	recorded_at
)
VALUES (?, ?, ?, ?, ?, ?, ?)`

	recordedAt := v.RecordedAt
	if recordedAt.IsZero() {
		recordedAt = time.Now()
	}

	_, err := s.db.ExecContext(ctx, query,
		v.RunID, string(v.Stage), v.GateIndex, v.ResultMessageID,
		v.Result, v.Rationale, recordedAt,
	)
	if err != nil {
		return fmt.Errorf("doltstore record verdict: %w", err)
	}
	return nil
}

// GateVerdict returns the most recently recorded verdict for the given
// (RunID, Stage, GateIndex). Re-dispatched gates produce multiple rows;
// the latest by recorded_at wins.
func (s *DoltStore) GateVerdict(ctx context.Context, runID string, stage protocol.Stage, gateIndex int) (Verdict, error) {
	query := `SELECT run_id, stage, gate_index, result_message_id, result, rationale, recorded_at
FROM gate_verdicts
WHERE run_id = ? AND stage = ? AND gate_index = ?
ORDER BY recorded_at DESC LIMIT 1`

	row := s.db.QueryRowContext(ctx, query, runID, string(stage), gateIndex)
	var v Verdict
	var stageStr string
	err := row.Scan(&v.RunID, &stageStr, &v.GateIndex, &v.ResultMessageID,
		&v.Result, &v.Rationale, &v.RecordedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return Verdict{}, fmt.Errorf("doltstore gate verdict %s/%s/%d: %w",
			runID, stage, gateIndex, ErrVerdictNotFound)
	}
	if err != nil {
		return Verdict{}, fmt.Errorf("doltstore gate verdict %s/%s/%d: %w",
			runID, stage, gateIndex, err)
	}
	v.Stage = protocol.Stage(stageStr)
	return v, nil
}

// RunVerdicts returns every recorded verdict for a run, ordered by
// RecordedAt ascending. Re-dispatched gates surface multiple rows for
// the same (Stage, GateIndex); callers that need per-attempt binding
// (e.g. the diagnostic viewer) consume the chronological list directly,
// while GateVerdict remains the right call for single-tuple "latest
// state" lookups.
func (s *DoltStore) RunVerdicts(ctx context.Context, runID string) ([]Verdict, error) {
	query := `SELECT run_id, stage, gate_index, result_message_id, result, rationale, recorded_at
FROM gate_verdicts
WHERE run_id = ?
ORDER BY recorded_at ASC`

	rows, err := s.db.QueryContext(ctx, query, runID)
	if err != nil {
		return nil, fmt.Errorf("doltstore run verdicts %s: %w", runID, err)
	}
	defer rows.Close() //nolint:errcheck

	var verdicts []Verdict
	for rows.Next() {
		var v Verdict
		var stageStr string
		if err := rows.Scan(&v.RunID, &stageStr, &v.GateIndex, &v.ResultMessageID,
			&v.Result, &v.Rationale, &v.RecordedAt); err != nil {
			return nil, fmt.Errorf("doltstore run verdicts scan: %w", err)
		}
		v.Stage = protocol.Stage(stageStr)
		verdicts = append(verdicts, v)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("doltstore run verdicts %s: %w", runID, err)
	}
	return verdicts, nil
}

// scanRunRecord decodes a single pipeline_runs row from a *sql.Row.
// Kept private so the column order is enforced in one place; both Get
// and the row-iteration helpers read the same column layout.
func scanRunRecord(row *sql.Row) (RunRecord, error) {
	var r RunRecord
	var state, stage string
	var stageResultID, gateResultID, prStateRaw, cleanupStateRaw sql.NullString
	if err := row.Scan(&r.RunID, &r.TicketID, &state, &stage,
		&r.GateIndex, &r.RetryCount,
		&stageResultID, &gateResultID, &prStateRaw, &cleanupStateRaw,
		&r.CreatedAt, &r.UpdatedAt); err != nil {
		return RunRecord{}, err
	}
	r.State = task.State(state)
	r.Stage = protocol.Stage(stage)
	if stageResultID.Valid {
		r.CurrentStageResultID = stageResultID.String
	}
	if gateResultID.Valid {
		r.CurrentGateResultID = gateResultID.String
	}
	prState, err := unmarshalPRState(prStateRaw)
	if err != nil {
		return RunRecord{}, err
	}
	r.PRState = prState
	if cleanupStateRaw.Valid {
		r.MergeCleanupState = CleanupState(cleanupStateRaw.String)
	}
	return r, nil
}

// scanRunRecords iterates a *sql.Rows producing RunRecord values in the
// order returned by the query. Mirrors scanRunRecord's column layout.
func scanRunRecords(rows *sql.Rows) ([]RunRecord, error) {
	var records []RunRecord
	for rows.Next() {
		var r RunRecord
		var state, stage string
		var stageResultID, gateResultID, prStateRaw, cleanupStateRaw sql.NullString
		if err := rows.Scan(&r.RunID, &r.TicketID, &state, &stage,
			&r.GateIndex, &r.RetryCount,
			&stageResultID, &gateResultID, &prStateRaw, &cleanupStateRaw,
			&r.CreatedAt, &r.UpdatedAt); err != nil {
			return nil, fmt.Errorf("scan: %w", err)
		}
		r.State = task.State(state)
		r.Stage = protocol.Stage(stage)
		if stageResultID.Valid {
			r.CurrentStageResultID = stageResultID.String
		}
		if gateResultID.Valid {
			r.CurrentGateResultID = gateResultID.String
		}
		prState, err := unmarshalPRState(prStateRaw)
		if err != nil {
			return nil, err
		}
		r.PRState = prState
		if cleanupStateRaw.Valid {
			r.MergeCleanupState = CleanupState(cleanupStateRaw.String)
		}
		records = append(records, r)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return records, nil
}

// nullString converts an empty Go string into a SQL NULL via
// sql.NullString. Non-empty strings round-trip as VARCHAR values.
// Centralised here so every "empty means no value" column uses the same
// encoding rule.
func nullString(s string) sql.NullString {
	if s == "" {
		return sql.NullString{}
	}
	return sql.NullString{String: s, Valid: true}
}

// marshalPRState encodes a PRState into its SQL representation. A
// zero-valued state round-trips as SQL NULL (via sql.NullString{})
// so cold-start reads see "never polled" rather than an empty JSON
// object. Any populated state encodes to JSON.
func marshalPRState(p PRState) (any, error) {
	if p.IsZero() {
		// Return untyped nil so the driver binds SQL NULL. Using a typed
		// sql.NullString{} would do the same, but the untyped form avoids
		// the JSON driver quirking on nil-string vs empty-string.
		return nil, nil
	}
	b, err := json.Marshal(p)
	if err != nil {
		return nil, err
	}
	return string(b), nil
}

// unmarshalPRState decodes the pr_state column into a PRState value.
// A SQL NULL (Valid=false) produces a zero-valued PRState with no
// error — that's the expected state for rows written before the
// poller first ran.
func unmarshalPRState(raw sql.NullString) (PRState, error) {
	if !raw.Valid || raw.String == "" {
		return PRState{}, nil
	}
	var p PRState
	if err := json.Unmarshal([]byte(raw.String), &p); err != nil {
		return PRState{}, fmt.Errorf("decode pr_state: %w", err)
	}
	return p, nil
}
