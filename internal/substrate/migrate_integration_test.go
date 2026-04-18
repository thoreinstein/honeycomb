//go:build integration

package substrate_test

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/theappiary/honeycomb/internal/substrate"
	"github.com/theappiary/honeycomb/internal/testutil/dolttest"
)

// TestIntegration_Migrate_Fresh verifies that a clean honeycomb
// database ends up with schema_migrations seeded to the latest
// version and all expected pipeline_runs columns present.
func TestIntegration_Migrate_Fresh(t *testing.T) {
	db := dolttest.DoltDBBare(t)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	require.NoError(t, substrate.ApplyMigrations(ctx, db))

	versions := appliedVersionSet(t, ctx, db)
	assert.Contains(t, versions, 1)
	assert.Contains(t, versions, 2)

	// pipeline_runs should carry every RunRecord column, including gate_index.
	for _, col := range []string{
		"run_id", "ticket_id", "state", "stage",
		"gate_index", "retry_count", "created_at", "updated_at",
	} {
		assert.True(t, columnPresent(t, ctx, db, "pipeline_runs", col),
			"expected column %q on pipeline_runs", col)
	}
}

// TestIntegration_Migrate_Idempotent verifies that a second Migrate
// call against an already-migrated database is a no-op (no errors,
// no duplicated rows).
func TestIntegration_Migrate_Idempotent(t *testing.T) {
	db := dolttest.DoltDBBare(t)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	require.NoError(t, substrate.ApplyMigrations(ctx, db))
	require.NoError(t, substrate.ApplyMigrations(ctx, db))

	var count int
	require.NoError(t, db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM schema_migrations`,
	).Scan(&count))
	assert.Equal(t, 2, count, "schema_migrations should contain exactly the two embedded versions")
}

// TestIntegration_Migrate_DriftRepair simulates a legacy deployment:
// pipeline_runs exists without gate_index and schema_migrations is
// absent. After ApplyMigrations runs, gate_index must be present and
// both versions (1 and 2) must be recorded — proving the bootstrap
// detection seeded version 1 and then applied 0002.
func TestIntegration_Migrate_DriftRepair(t *testing.T) {
	db := dolttest.DoltDBBare(t)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Stand up the pre-0002 schema by hand — this is the shape of an
	// older deployment that predates the gate_index column.
	_, err := db.ExecContext(ctx, `CREATE TABLE pipeline_runs (
		run_id      VARCHAR(36) PRIMARY KEY,
		ticket_id   VARCHAR(255) NOT NULL,
		state       VARCHAR(20) NOT NULL,
		stage       VARCHAR(50) NOT NULL,
		retry_count INT NOT NULL DEFAULT 0,
		created_at  TIMESTAMP NOT NULL,
		updated_at  TIMESTAMP NOT NULL
	)`)
	require.NoError(t, err)

	require.False(t, columnPresent(t, ctx, db, "pipeline_runs", "gate_index"),
		"sanity: gate_index should not exist pre-migration")

	require.NoError(t, substrate.ApplyMigrations(ctx, db))

	assert.True(t, columnPresent(t, ctx, db, "pipeline_runs", "gate_index"),
		"gate_index should exist after drift repair")

	versions := appliedVersionSet(t, ctx, db)
	assert.Contains(t, versions, 1, "bootstrap should have seeded version 1")
	assert.Contains(t, versions, 2, "0002 should have been applied over the legacy schema")
}

// TestIntegration_Migrate_DriftRepair_AlreadyCurrent simulates a
// deployment built by the previous hardcoded CREATE TABLE — it already
// has gate_index. ApplyMigrations should detect this and seed both
// versions without attempting to re-ALTER the table.
func TestIntegration_Migrate_DriftRepair_AlreadyCurrent(t *testing.T) {
	db := dolttest.DoltDBBare(t)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	_, err := db.ExecContext(ctx, `CREATE TABLE pipeline_runs (
		run_id      VARCHAR(36) PRIMARY KEY,
		ticket_id   VARCHAR(255) NOT NULL,
		state       VARCHAR(20) NOT NULL,
		stage       VARCHAR(50) NOT NULL,
		gate_index  INT NOT NULL DEFAULT 0,
		retry_count INT NOT NULL DEFAULT 0,
		created_at  TIMESTAMP NOT NULL,
		updated_at  TIMESTAMP NOT NULL
	)`)
	require.NoError(t, err)

	require.NoError(t, substrate.ApplyMigrations(ctx, db))

	versions := appliedVersionSet(t, ctx, db)
	assert.Contains(t, versions, 1)
	assert.Contains(t, versions, 2)
}

// TestIntegration_Migrate_InterruptedUpgrade simulates a crash between
// migration 0002's ALTER TABLE committing and recordApplied running.
// On disk we end up with:
//
//   - pipeline_runs carrying gate_index (the ALTER succeeded), and
//   - schema_migrations containing only version 1 (the insert for
//     version 2 never fired).
//
// A naive runner would treat version 2 as pending and try to re-ALTER,
// hitting a duplicate-column error and wedging startup permanently.
// ApplyMigrations must instead observe that the schema already reflects
// version 2 (via detectBootstrapVersion) and backfill schema_migrations.
func TestIntegration_Migrate_InterruptedUpgrade(t *testing.T) {
	db := dolttest.DoltDBBare(t)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// The schema a successful 0002 leaves behind.
	_, err := db.ExecContext(ctx, `CREATE TABLE pipeline_runs (
		run_id      VARCHAR(36) PRIMARY KEY,
		ticket_id   VARCHAR(255) NOT NULL,
		state       VARCHAR(20) NOT NULL,
		stage       VARCHAR(50) NOT NULL,
		gate_index  INT NOT NULL DEFAULT 0,
		retry_count INT NOT NULL DEFAULT 0,
		created_at  TIMESTAMP NOT NULL,
		updated_at  TIMESTAMP NOT NULL
	)`)
	require.NoError(t, err)

	// Stand up schema_migrations with only version 1 recorded —
	// exactly the state after an interrupted 0002.
	_, err = db.ExecContext(ctx, `CREATE TABLE schema_migrations (
		version    INT PRIMARY KEY,
		name       VARCHAR(255) NOT NULL,
		applied_at TIMESTAMP NOT NULL
	)`)
	require.NoError(t, err)
	_, err = db.ExecContext(ctx,
		`INSERT INTO schema_migrations (version, name, applied_at) VALUES (?, ?, ?)`,
		1, "0001_initial", time.Now().UTC(),
	)
	require.NoError(t, err)

	// The crux: this must NOT return a duplicate-column error.
	require.NoError(t, substrate.ApplyMigrations(ctx, db))

	versions := appliedVersionSet(t, ctx, db)
	assert.Contains(t, versions, 1, "version 1 should remain recorded")
	assert.Contains(t, versions, 2, "version 2 should be backfilled, not re-applied")
}

// appliedVersionSet reads schema_migrations and returns the set of
// recorded versions as a map for easy membership checks.
func appliedVersionSet(t *testing.T, ctx context.Context, db *sql.DB) map[int]struct{} {
	t.Helper()
	rows, err := db.QueryContext(ctx, `SELECT version FROM schema_migrations`)
	require.NoError(t, err)
	defer rows.Close() //nolint:errcheck

	out := make(map[int]struct{})
	for rows.Next() {
		var v int
		require.NoError(t, rows.Scan(&v))
		out[v] = struct{}{}
	}
	require.NoError(t, rows.Err())
	return out
}

// columnPresent reports whether a column exists on the given table
// using Dolt's SHOW COLUMNS support. Enumerates the full column list
// and compares in Go rather than using SHOW COLUMNS ... LIKE — LIKE
// treats `_` as a wildcard, so names like `run_id` would also match
// `runXid` and produce false positives on nearly every column we have.
func columnPresent(t *testing.T, ctx context.Context, db *sql.DB, table, column string) bool {
	t.Helper()
	rows, err := db.QueryContext(ctx, "SHOW COLUMNS FROM "+table)
	require.NoError(t, err)
	defer rows.Close() //nolint:errcheck

	for rows.Next() {
		var field, typ, nullable, key, defaultValue, extra sql.NullString
		require.NoError(t, rows.Scan(&field, &typ, &nullable, &key, &defaultValue, &extra))
		if field.Valid && field.String == column {
			require.NoError(t, rows.Err())
			return true
		}
	}
	require.NoError(t, rows.Err())
	return false
}
