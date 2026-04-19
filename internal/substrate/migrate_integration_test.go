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
	assert.Contains(t, versions, 3)

	// pipeline_runs should carry every RunRecord column including the 0003
	// additions (current_stage_result_id + current_gate_result_id).
	for _, col := range []string{
		"run_id", "ticket_id", "state", "stage",
		"gate_index", "retry_count",
		"current_stage_result_id", "current_gate_result_id",
		"created_at", "updated_at",
	} {
		assert.True(t, columnPresent(t, ctx, db, "pipeline_runs", col),
			"expected column %q on pipeline_runs", col)
	}

	// 0003 also introduced two history tables; their presence is what
	// distinguishes "migration 3 fully ran" from "migration 3 partially ran".
	rows, err := db.QueryContext(ctx, "SHOW TABLES")
	require.NoError(t, err)
	tables := make(map[string]struct{})
	for rows.Next() {
		var name string
		require.NoError(t, rows.Scan(&name))
		tables[name] = struct{}{}
	}
	require.NoError(t, rows.Err())
	require.NoError(t, rows.Close())
	assert.Contains(t, tables, "pipeline_stages", "expected pipeline_stages table after 0003")
	assert.Contains(t, tables, "gate_verdicts", "expected gate_verdicts table after 0003")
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
	assert.Equal(t, 3, count, "schema_migrations should contain exactly the three embedded versions")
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
	assert.Contains(t, versions, 3, "0003 should have been applied over the legacy schema")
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
	assert.Contains(t, versions, 3)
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
	assert.Contains(t, versions, 3, "version 3 should be applied on top of the recovered schema")
}

// TestIntegration_Migrate_InterruptedUpgrade_0003 simulates a crash
// mid-way through 0003: the first ALTER TABLE committed
// (current_stage_result_id exists), but recordApplied for version 3
// never fired. detectBootstrapVersion keys on the first 0003 column,
// so it must conclude the schema already reflects version 3 and
// backfill schema_migrations rather than replaying the ALTER — a
// replay would hit a duplicate-column error and wedge startup.
//
// This is the same recovery contract 0002 has; the test codifies it
// for 0003 so future migrations know the pattern.
func TestIntegration_Migrate_InterruptedUpgrade_0003(t *testing.T) {
	db := dolttest.DoltDBBare(t)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// The schema a successful 0003 leaves behind: gate_index AND the
	// two new nullable slot columns, plus the two history tables.
	_, err := db.ExecContext(ctx, `CREATE TABLE pipeline_runs (
		run_id                  VARCHAR(36) PRIMARY KEY,
		ticket_id               VARCHAR(255) NOT NULL,
		state                   VARCHAR(20) NOT NULL,
		stage                   VARCHAR(50) NOT NULL,
		gate_index              INT NOT NULL DEFAULT 0,
		retry_count             INT NOT NULL DEFAULT 0,
		current_stage_result_id VARCHAR(255) NULL,
		current_gate_result_id  VARCHAR(255) NULL,
		created_at              TIMESTAMP NOT NULL,
		updated_at              TIMESTAMP NOT NULL
	)`)
	require.NoError(t, err)

	_, err = db.ExecContext(ctx, `CREATE TABLE pipeline_stages (
		run_id            VARCHAR(36)  NOT NULL,
		stage             VARCHAR(50)  NOT NULL,
		gate_index        INT          NOT NULL DEFAULT 0,
		result_message_id VARCHAR(255) NOT NULL DEFAULT '',
		exit_code         INT          NOT NULL DEFAULT -1,
		started_at        TIMESTAMP    NOT NULL,
		ended_at          TIMESTAMP    NULL,
		PRIMARY KEY (run_id, stage, started_at)
	)`)
	require.NoError(t, err)

	_, err = db.ExecContext(ctx, `CREATE TABLE gate_verdicts (
		run_id            VARCHAR(36)  NOT NULL,
		stage             VARCHAR(50)  NOT NULL,
		gate_index        INT          NOT NULL DEFAULT 0,
		result_message_id VARCHAR(255) NOT NULL DEFAULT '',
		result            VARCHAR(16)  NOT NULL DEFAULT '',
		rationale         TEXT         NOT NULL,
		recorded_at       TIMESTAMP    NOT NULL,
		PRIMARY KEY (run_id, stage, gate_index, recorded_at)
	)`)
	require.NoError(t, err)

	// Stand up schema_migrations with only versions 1 and 2 recorded —
	// exactly the state after an interrupted 0003.
	_, err = db.ExecContext(ctx, `CREATE TABLE schema_migrations (
		version    INT PRIMARY KEY,
		name       VARCHAR(255) NOT NULL,
		applied_at TIMESTAMP NOT NULL
	)`)
	require.NoError(t, err)
	now := time.Now().UTC()
	for _, row := range []struct {
		v    int
		name string
	}{
		{1, "0001_initial"},
		{2, "0002_add_gate_index"},
	} {
		_, err = db.ExecContext(ctx,
			`INSERT INTO schema_migrations (version, name, applied_at) VALUES (?, ?, ?)`,
			row.v, row.name, now,
		)
		require.NoError(t, err)
	}

	// The crux: must not return a duplicate-column error from replaying
	// the 0003 ALTER.
	require.NoError(t, substrate.ApplyMigrations(ctx, db))

	versions := appliedVersionSet(t, ctx, db)
	assert.Contains(t, versions, 1)
	assert.Contains(t, versions, 2)
	assert.Contains(t, versions, 3, "0003 should be backfilled, not re-applied")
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
