package broker

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/theappiary/honeycomb/internal/broker/task"
	"github.com/theappiary/honeycomb/internal/protocol"
)

// DoltStore is a RunStore backed by a Dolt SQL database.
type DoltStore struct {
	db *sql.DB
}

// NewDoltStore creates a DoltStore using the provided *sql.DB connection.
func NewDoltStore(db *sql.DB) *DoltStore {
	return &DoltStore{db: db}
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

// SetPRState writes just the pr_state column for a run, merging the
// fresh PRNumber and LastState into whatever JSON blob is already
// persisted. Kept as a narrow setter (like SetMergeCleanupState) so
// the PRAutoOpener's one-shot write at PR-creation time cannot race
// a concurrent SetMergeCleanupState advance: the UPDATE SET clause
// only names pr_state and updated_at, so merge_cleanup_state is never
// read or written by this path. Previously persistPRState did a
// Get→Upsert through RunRecord, which carried a possibly-stale
// MergeCleanupState back through Upsert's ON DUPLICATE KEY UPDATE
// clause; the COALESCE guard in Upsert only fires for NULL incoming
// values, so a non-empty in-memory CleanupState would regress the DB
// value if the agent had advanced in between.
//
// The other pr_state fields — SeenCommentIDs, SeenReviewIDs,
// CompletedCheckNames, CommentIterations, LastObservedUpdAt — are
// preserved: the implementation reads the existing JSON blob inside
// the transaction, merges number/state, and writes back. An empty
// state string means "leave LastState untouched" so the caller can
// pass a zero value through the re-discovery branch without
// downgrading an already-recorded LastState.
//
// Returns ErrRunNotFound (via errors.Is) when no row exists.
func (s *DoltStore) SetPRState(ctx context.Context, runID string, number int, state string) error {
	// A transaction gives us a consistent read for the SELECT →
	// UPDATE pair: the SELECT establishes the baseline the UPDATE
	// merges into, and the transaction prevents a concurrent poller
	// write from racing in between (which would otherwise land a
	// partial merge where the poller's new SeenCommentIDs would
	// be lost when we write back our read-back blob).
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("doltstore set pr_state %s: begin tx: %w", runID, err)
	}
	// Rollback is a no-op after a successful Commit — it returns
	// sql.ErrTxDone which we deliberately discard so the happy path
	// stays lint-clean. The `_ =` form documents the intent without
	// needing a //nolint directive.
	defer func() { _ = tx.Rollback() }()

	var prStateRaw sql.NullString
	row := tx.QueryRowContext(ctx,
		`SELECT pr_state FROM pipeline_runs WHERE run_id = ?`, runID)
	if err := row.Scan(&prStateRaw); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("doltstore set pr_state %s: %w", runID, ErrRunNotFound)
		}
		return fmt.Errorf("doltstore set pr_state %s: select: %w", runID, err)
	}

	var current PRState
	if prStateRaw.Valid && prStateRaw.String != "" {
		if err := json.Unmarshal([]byte(prStateRaw.String), &current); err != nil {
			return fmt.Errorf("doltstore set pr_state %s: decode: %w", runID, err)
		}
	}
	current.PRNumber = number
	// Empty-state guard: leaves the persisted LastState untouched when
	// the caller passes "". The PRAutoOpener's existing-PR branch never
	// passes empty today, but keeping the guard here mirrors the
	// persistPRState contract and makes the setter safe for future
	// callers that only want to set PRNumber.
	if state != "" {
		current.LastState = state
	}

	encoded, err := marshalPRState(current)
	if err != nil {
		return fmt.Errorf("doltstore set pr_state %s: encode: %w", runID, err)
	}

	// Narrow UPDATE: only pr_state + updated_at are written. Nothing
	// else — merge_cleanup_state, state, stage, retry_count, the
	// result-id columns — is touched, so a concurrent setter on any
	// of those columns cannot be clobbered by our write.
	if _, err := tx.ExecContext(ctx,
		`UPDATE pipeline_runs SET pr_state = ?, updated_at = ? WHERE run_id = ?`,
		encoded, time.Now(), runID); err != nil {
		return fmt.Errorf("doltstore set pr_state %s: update: %w", runID, err)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("doltstore set pr_state %s: commit: %w", runID, err)
	}
	return nil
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
