package broker

import (
	"context"
	"database/sql"
	"fmt"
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
func (s *DoltStore) Upsert(ctx context.Context, r RunRecord) error {
	query := `INSERT INTO pipeline_runs (run_id, ticket_id, state, stage, gate_index, retry_count, created_at, updated_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?)
ON DUPLICATE KEY UPDATE state = VALUES(state), stage = VALUES(stage),
	gate_index = VALUES(gate_index), retry_count = VALUES(retry_count),
	updated_at = VALUES(updated_at)`

	createdAt := r.CreatedAt
	updatedAt := r.UpdatedAt
	if updatedAt.IsZero() {
		updatedAt = time.Now()
	}
	if createdAt.IsZero() {
		createdAt = updatedAt
	}

	_, err := s.db.ExecContext(ctx, query,
		r.RunID, r.TicketID, string(r.State), string(r.Stage),
		r.GateIndex, r.RetryCount, createdAt, updatedAt,
	)
	if err != nil {
		return fmt.Errorf("doltstore upsert: %w", err)
	}
	return nil
}

// Active returns all runs not in a terminal state (completed, failed, or cancelled),
// ordered by most recently updated first.
func (s *DoltStore) Active(ctx context.Context) ([]RunRecord, error) {
	query := `SELECT run_id, ticket_id, state, stage, gate_index, retry_count, created_at, updated_at
FROM pipeline_runs WHERE state NOT IN ('completed', 'failed', 'cancelled')
ORDER BY updated_at DESC`

	rows, err := s.db.QueryContext(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("doltstore active: %w", err)
	}
	defer rows.Close() //nolint:errcheck

	var records []RunRecord
	for rows.Next() {
		var r RunRecord
		var state, stage string
		var createdAt, updatedAt time.Time
		if err := rows.Scan(&r.RunID, &r.TicketID, &state, &stage,
			&r.GateIndex, &r.RetryCount, &createdAt, &updatedAt); err != nil {
			return nil, fmt.Errorf("doltstore scan: %w", err)
		}
		r.State = task.State(state)
		r.Stage = protocol.Stage(stage)
		r.CreatedAt = createdAt
		r.UpdatedAt = updatedAt
		records = append(records, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("doltstore active: %w", err)
	}
	return records, nil
}
