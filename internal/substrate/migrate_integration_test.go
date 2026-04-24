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
	assert.Contains(t, versions, 4)

	// pipeline_runs should carry every RunRecord column including the 0003
	// additions (current_stage_result_id + current_gate_result_id) and the
	// 0004 pr_state column.
	for _, col := range []string{
		"run_id", "ticket_id", "state", "stage",
		"gate_index", "retry_count",
		"current_stage_result_id", "current_gate_result_id",
		"pr_state",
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
	assert.Equal(t, 6, count, "schema_migrations should contain exactly the six embedded versions")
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
	assert.Contains(t, versions, 4, "0004 should have been applied over the legacy schema")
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
	assert.Contains(t, versions, 4)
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

// TestIntegration_Migrate_InterruptedUpgrade_0003_Complete simulates a
// crash after every 0003 DDL statement committed but before
// recordApplied fired. On disk we end up with the post-0003 schema
// (both new columns on pipeline_runs and both sibling tables) and
// schema_migrations stopped at version 2.
//
// ApplyMigrations must observe that every 0003 artifact is already
// present (via detectBootstrapVersion) and backfill schema_migrations
// rather than replaying the ALTER — a replay would hit a
// duplicate-column error and wedge startup permanently.
func TestIntegration_Migrate_InterruptedUpgrade_0003_Complete(t *testing.T) {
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
		started_at        DATETIME(6)  NOT NULL,
		ended_at          DATETIME(6)  NULL,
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
		recorded_at       DATETIME(6)  NOT NULL,
		PRIMARY KEY (run_id, stage, gate_index, recorded_at)
	)`)
	require.NoError(t, err)

	// Stand up schema_migrations with only versions 1 and 2 recorded —
	// exactly the state after an interrupted 0003.
	seedSchemaMigrations(t, ctx, db,
		migrationRow{1, "0001_initial"},
		migrationRow{2, "0002_add_gate_index"},
	)

	// The crux: must not return a duplicate-column error from replaying
	// the 0003 ALTER.
	require.NoError(t, substrate.ApplyMigrations(ctx, db))

	versions := appliedVersionSet(t, ctx, db)
	assert.Contains(t, versions, 1)
	assert.Contains(t, versions, 2)
	assert.Contains(t, versions, 3, "0003 should be backfilled, not re-applied")
}

// TestIntegration_Migrate_InterruptedUpgrade_0003_PartialDDL simulates
// the more pernicious partial-commit case: 0003's ALTER TABLE ADD
// COLUMN statements committed (both slot columns are present on
// pipeline_runs), but neither sibling table was created before the
// crash. On disk we end up with:
//
//   - pipeline_runs carrying both 0003 columns (ALTERs succeeded),
//   - no pipeline_stages table,
//   - no gate_verdicts table,
//   - schema_migrations recording only versions 1 and 2.
//
// Before the detectBootstrapVersion tightening this test guards,
// ApplyMigrations would look only at current_stage_result_id, conclude
// "version 3 is fully applied", backfill schema_migrations, and exit
// successfully — leaving both history tables missing forever and the
// broker crashing the next time it tried to write to them.
//
// With the tightened detector plus idempotent 0003, ApplyMigrations
// must instead:
//
//  1. detect that 0003 is NOT fully applied (tables missing),
//  2. replay 0003 — the duplicate ADD COLUMN errors are tolerated,
//     the CREATE TABLE IF NOT EXISTS statements create the tables,
//     and recordApplied lands version 3.
func TestIntegration_Migrate_InterruptedUpgrade_0003_PartialDDL(t *testing.T) {
	db := dolttest.DoltDBBare(t)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Post-ALTER, pre-CREATE-TABLE state: pipeline_runs has the two new
	// 0003 columns but neither sibling table exists.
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

	// Sanity: the sibling tables are not present before recovery runs.
	require.False(t, tablePresent(t, ctx, db, "pipeline_stages"),
		"sanity: pipeline_stages must not exist before recovery")
	require.False(t, tablePresent(t, ctx, db, "gate_verdicts"),
		"sanity: gate_verdicts must not exist before recovery")

	seedSchemaMigrations(t, ctx, db,
		migrationRow{1, "0001_initial"},
		migrationRow{2, "0002_add_gate_index"},
	)

	// The crux: ApplyMigrations must recover the missing tables and
	// record version 3. The duplicate ADD COLUMN on replay must be
	// tolerated rather than wedging startup.
	require.NoError(t, substrate.ApplyMigrations(ctx, db))

	assert.True(t, tablePresent(t, ctx, db, "pipeline_stages"),
		"pipeline_stages must be created by the replay")
	assert.True(t, tablePresent(t, ctx, db, "gate_verdicts"),
		"gate_verdicts must be created by the replay")

	versions := appliedVersionSet(t, ctx, db)
	assert.Contains(t, versions, 1)
	assert.Contains(t, versions, 2)
	assert.Contains(t, versions, 3, "0003 must be recorded after a successful replay")
}

// TestIntegration_Migrate_InterruptedUpgrade_0003_FirstAlterOnly is the
// narrowest partial-DDL variant: only the first ADD COLUMN committed.
// pipeline_runs has current_stage_result_id but not
// current_gate_result_id, and neither sibling table exists.
//
// Recovery must fill in the missing column, create both tables, and
// record version 3. This case exercises the path where one ADD COLUMN
// statement in 0003 is a no-op (tolerated "already exists") while the
// adjacent one genuinely needs to run.
func TestIntegration_Migrate_InterruptedUpgrade_0003_FirstAlterOnly(t *testing.T) {
	db := dolttest.DoltDBBare(t)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	_, err := db.ExecContext(ctx, `CREATE TABLE pipeline_runs (
		run_id                  VARCHAR(36) PRIMARY KEY,
		ticket_id               VARCHAR(255) NOT NULL,
		state                   VARCHAR(20) NOT NULL,
		stage                   VARCHAR(50) NOT NULL,
		gate_index              INT NOT NULL DEFAULT 0,
		retry_count             INT NOT NULL DEFAULT 0,
		current_stage_result_id VARCHAR(255) NULL,
		created_at              TIMESTAMP NOT NULL,
		updated_at              TIMESTAMP NOT NULL
	)`)
	require.NoError(t, err)

	require.True(t, columnPresent(t, ctx, db, "pipeline_runs", "current_stage_result_id"),
		"sanity: first 0003 column must be pre-seeded")
	require.False(t, columnPresent(t, ctx, db, "pipeline_runs", "current_gate_result_id"),
		"sanity: second 0003 column must still be missing")

	seedSchemaMigrations(t, ctx, db,
		migrationRow{1, "0001_initial"},
		migrationRow{2, "0002_add_gate_index"},
	)

	require.NoError(t, substrate.ApplyMigrations(ctx, db))

	assert.True(t, columnPresent(t, ctx, db, "pipeline_runs", "current_gate_result_id"),
		"second 0003 column must be backfilled by the replay")
	assert.True(t, tablePresent(t, ctx, db, "pipeline_stages"))
	assert.True(t, tablePresent(t, ctx, db, "gate_verdicts"))

	versions := appliedVersionSet(t, ctx, db)
	assert.Contains(t, versions, 3, "0003 must be recorded after a successful replay")
}

// TestIntegration_Migrate_InterruptedUpgrade_0004_Complete simulates a
// crash after the 0004 ALTER TABLE committed but before recordApplied
// fired. pipeline_runs carries the pr_state column and schema_migrations
// stops at version 3. ApplyMigrations must recognize 0004 as already
// applied (via detectBootstrapVersion) and backfill schema_migrations
// rather than replaying the ALTER — a replay would hit a duplicate-column
// error. Without the detector extension added in this migration, the
// backfill path would silently treat this deployment as "still at 3"
// and re-run 0004, which would fail on the existing column.
func TestIntegration_Migrate_InterruptedUpgrade_0004_Complete(t *testing.T) {
	db := dolttest.DoltDBBare(t)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// The schema a successful 0004 leaves behind: everything from 0003
	// plus the new nullable pr_state column.
	_, err := db.ExecContext(ctx, `CREATE TABLE pipeline_runs (
		run_id                  VARCHAR(36) PRIMARY KEY,
		ticket_id               VARCHAR(255) NOT NULL,
		state                   VARCHAR(20) NOT NULL,
		stage                   VARCHAR(50) NOT NULL,
		gate_index              INT NOT NULL DEFAULT 0,
		retry_count             INT NOT NULL DEFAULT 0,
		current_stage_result_id VARCHAR(255) NULL,
		current_gate_result_id  VARCHAR(255) NULL,
		pr_state                JSON NULL,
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
		started_at        DATETIME(6)  NOT NULL,
		ended_at          DATETIME(6)  NULL,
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
		recorded_at       DATETIME(6)  NOT NULL,
		PRIMARY KEY (run_id, stage, gate_index, recorded_at)
	)`)
	require.NoError(t, err)

	// schema_migrations stops at 3 — exactly the state after an
	// interrupted 0004.
	seedSchemaMigrations(t, ctx, db,
		migrationRow{1, "0001_initial"},
		migrationRow{2, "0002_add_gate_index"},
		migrationRow{3, "0003_runstore_extensions"},
	)

	// The crux: must not return a duplicate-column error on 0004 replay.
	require.NoError(t, substrate.ApplyMigrations(ctx, db))

	versions := appliedVersionSet(t, ctx, db)
	assert.Contains(t, versions, 4, "0004 should be backfilled, not re-applied")
}

// TestIntegration_Migrate_InterruptedUpgrade_0004_Partial simulates a
// crash where 0003 is fully applied but 0004 was never run. This is
// the forward-upgrade path: a v0.3 deployment being upgraded to v0.4
// for the first time. ApplyMigrations must detect that pr_state is
// missing and run 0004 to add it, without disturbing the already-applied
// 0003 artifacts.
func TestIntegration_Migrate_InterruptedUpgrade_0004_Partial(t *testing.T) {
	db := dolttest.DoltDBBare(t)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Pre-0004 schema: post-0003 with pr_state missing.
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
		started_at        DATETIME(6)  NOT NULL,
		ended_at          DATETIME(6)  NULL,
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
		recorded_at       DATETIME(6)  NOT NULL,
		PRIMARY KEY (run_id, stage, gate_index, recorded_at)
	)`)
	require.NoError(t, err)

	require.False(t, columnPresent(t, ctx, db, "pipeline_runs", "pr_state"),
		"sanity: pr_state must not exist before 0004 runs")

	seedSchemaMigrations(t, ctx, db,
		migrationRow{1, "0001_initial"},
		migrationRow{2, "0002_add_gate_index"},
		migrationRow{3, "0003_runstore_extensions"},
	)

	require.NoError(t, substrate.ApplyMigrations(ctx, db))

	assert.True(t, columnPresent(t, ctx, db, "pipeline_runs", "pr_state"),
		"pr_state must be added by 0004")
	versions := appliedVersionSet(t, ctx, db)
	assert.Contains(t, versions, 4, "0004 must be recorded")
}

// TestIntegration_Migrate_0006_Backfill verifies that the data-only
// 0006 migration marks pre-existing terminal runs as
// CleanupStateComplete while leaving active runs and runs with
// in-flight cleanup progress untouched.
//
// The scenario mirrors an upgrade from a deployment that applied
// 0005 (the column is present) but never ran 0006 (every row that
// predates the MergeCleanupAgent still reads as NULL). Without the
// backfill, RunsNeedingCleanup — whose filter is
// `IS NULL OR <> 'complete'` — would surface every pre-0005
// terminal run on every poll, making the cleanup retry loop's
// working set grow unboundedly with the run history.
//
// A second ApplyMigrations call at the end verifies idempotency:
// the UPDATE's `WHERE merge_cleanup_state IS NULL` clause matches
// zero rows on replay because the previous run bumped every
// qualifying row to 'complete'.
func TestIntegration_Migrate_0006_Backfill(t *testing.T) {
	db := dolttest.DoltDBBare(t)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Post-0005 schema: pipeline_runs including merge_cleanup_state,
	// plus the 0003 sibling tables so detectBootstrapVersion
	// recognizes the schema as fully at version 5 and only 0006 is
	// pending.
	_, err := db.ExecContext(ctx, `CREATE TABLE pipeline_runs (
		run_id                  VARCHAR(36) PRIMARY KEY,
		ticket_id               VARCHAR(255) NOT NULL,
		state                   VARCHAR(20) NOT NULL,
		stage                   VARCHAR(50) NOT NULL,
		gate_index              INT NOT NULL DEFAULT 0,
		retry_count             INT NOT NULL DEFAULT 0,
		current_stage_result_id VARCHAR(255) NULL,
		current_gate_result_id  VARCHAR(255) NULL,
		pr_state                JSON NULL,
		merge_cleanup_state     VARCHAR(32) NULL,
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
		started_at        DATETIME(6)  NOT NULL,
		ended_at          DATETIME(6)  NULL,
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
		recorded_at       DATETIME(6)  NOT NULL,
		PRIMARY KEY (run_id, stage, gate_index, recorded_at)
	)`)
	require.NoError(t, err)

	// Record 1..5 so the apply loop only has 0006 to do.
	seedSchemaMigrations(t, ctx, db,
		migrationRow{1, "0001_initial"},
		migrationRow{2, "0002_add_gate_index"},
		migrationRow{3, "0003_runstore_extensions"},
		migrationRow{4, "0004_add_pr_state"},
		migrationRow{5, "0005_add_cleanup_state"},
	)

	// Seed rows covering every intersection of (lifecycle state,
	// cleanup state, pr_state.last_state) that matters:
	//
	//   - Terminal + NULL cleanup + no pr_state: pre-0005 terminal
	//     rows, the three rows 0006 targets.
	//   - Terminal + NULL cleanup + pr_state 'merged': a merged PR
	//     whose MergeCleanupAgent cycle hasn't finished. MUST stay
	//     NULL — marking it 'complete' would hide the run from
	//     RunsNeedingCleanup and silently drop ticket/knowledge/
	//     worktree cleanup. This is the specific regression Copilot
	//     flagged on the first cut of 0006.
	//   - Terminal + NULL cleanup + pr_state 'open'/'closed': the
	//     PR never merged, so the cleanup agent never fires. These
	//     get bumped to 'complete' the same as pr_state-absent rows.
	//   - Terminal + in-flight cleanup (ticket_closed,
	//     knowledge_persisted): must NOT be overwritten — the agent
	//     may already have advanced these mid-run.
	//   - Terminal + already 'complete': must remain 'complete'.
	//   - Active (queued/running/gated/pending_merge) + NULL: active
	//     runs keep NULL so the agent can drive any eventual PR
	//     through the normal cleanup pipeline.
	//   - Active + in-flight cleanup: same untouched semantics, just
	//     verifying the WHERE clause doesn't collapse "active" with
	//     "cleanup not yet persisted".
	cases := []struct {
		runID   string
		state   string
		prState sql.NullString // pr_state JSON blob, or invalid for SQL NULL
		cleanup sql.NullString
		want    sql.NullString
	}{
		{"run-terminal-null-completed", "completed", sql.NullString{}, sql.NullString{}, sql.NullString{String: "complete", Valid: true}},
		{"run-terminal-null-failed", "failed", sql.NullString{}, sql.NullString{}, sql.NullString{String: "complete", Valid: true}},
		{"run-terminal-null-cancelled", "cancelled", sql.NullString{}, sql.NullString{}, sql.NullString{String: "complete", Valid: true}},

		{"run-terminal-merged-pending", "completed", sql.NullString{String: `{"last_state":"merged"}`, Valid: true}, sql.NullString{}, sql.NullString{}},
		{"run-terminal-open-null", "completed", sql.NullString{String: `{"last_state":"open"}`, Valid: true}, sql.NullString{}, sql.NullString{String: "complete", Valid: true}},
		{"run-terminal-closed-null", "failed", sql.NullString{String: `{"last_state":"closed"}`, Valid: true}, sql.NullString{}, sql.NullString{String: "complete", Valid: true}},

		{"run-terminal-tc-failed", "failed", sql.NullString{}, sql.NullString{String: "ticket_closed", Valid: true}, sql.NullString{String: "ticket_closed", Valid: true}},
		{"run-terminal-kp-completed", "completed", sql.NullString{}, sql.NullString{String: "knowledge_persisted", Valid: true}, sql.NullString{String: "knowledge_persisted", Valid: true}},
		{"run-terminal-done-completed", "completed", sql.NullString{}, sql.NullString{String: "complete", Valid: true}, sql.NullString{String: "complete", Valid: true}},

		{"run-active-null-queued", "queued", sql.NullString{}, sql.NullString{}, sql.NullString{}},
		{"run-active-null-running", "running", sql.NullString{}, sql.NullString{}, sql.NullString{}},
		{"run-active-null-gated", "gated", sql.NullString{}, sql.NullString{}, sql.NullString{}},
		{"run-active-null-routing", "routing", sql.NullString{}, sql.NullString{}, sql.NullString{}},
		{"run-active-null-pending-merge", "pending_merge", sql.NullString{}, sql.NullString{}, sql.NullString{}},

		{"run-active-kp-running", "running", sql.NullString{}, sql.NullString{String: "knowledge_persisted", Valid: true}, sql.NullString{String: "knowledge_persisted", Valid: true}},
	}

	now := time.Now().UTC()
	for _, c := range cases {
		_, err := db.ExecContext(ctx,
			`INSERT INTO pipeline_runs (run_id, ticket_id, state, stage, gate_index,
				retry_count, current_stage_result_id, current_gate_result_id,
				pr_state, merge_cleanup_state, created_at, updated_at)
			VALUES (?, ?, ?, ?, 0, 0, NULL, NULL, ?, ?, ?, ?)`,
			c.runID, "ticket-0006", c.state, "implement", c.prState, c.cleanup, now, now,
		)
		require.NoError(t, err, "seed %s", c.runID)
	}

	// Apply 0006.
	require.NoError(t, substrate.ApplyMigrations(ctx, db))

	// Every case must match its expected cleanup_state.
	for _, c := range cases {
		got := readCleanupState(t, ctx, db, c.runID)
		assert.Equal(t, c.want, got, "post-migration cleanup_state for %s", c.runID)
	}

	// 0006 must be recorded in schema_migrations.
	versions := appliedVersionSet(t, ctx, db)
	assert.Contains(t, versions, 6, "0006 must be recorded after it runs")

	// Idempotency: re-running ApplyMigrations must not touch any row.
	// schema_migrations already contains version 6, so the apply loop
	// skips the UPDATE entirely. Even if it did re-run, the WHERE
	// clause would match zero rows because every terminal run is now
	// 'complete'.
	require.NoError(t, substrate.ApplyMigrations(ctx, db))
	for _, c := range cases {
		got := readCleanupState(t, ctx, db, c.runID)
		assert.Equal(t, c.want, got, "idempotent replay cleanup_state for %s", c.runID)
	}
}

// readCleanupState returns the merge_cleanup_state for a given run.
// Used by the 0006 backfill test to assert post-migration values.
// Returns an invalid NullString when the column is SQL NULL.
func readCleanupState(t *testing.T, ctx context.Context, db *sql.DB, runID string) sql.NullString {
	t.Helper()
	var got sql.NullString
	err := db.QueryRowContext(ctx,
		`SELECT merge_cleanup_state FROM pipeline_runs WHERE run_id = ?`,
		runID,
	).Scan(&got)
	require.NoError(t, err, "read cleanup_state for %s", runID)
	return got
}

// migrationRow is a tiny helper struct used by seedSchemaMigrations to
// avoid repeating the {version, name} tuple shape at every call site.
type migrationRow struct {
	v    int
	name string
}

// seedSchemaMigrations creates schema_migrations and inserts the given
// rows. Used by the interrupted-upgrade tests to simulate the state
// after a crash mid-migration — schema_migrations exists but is
// missing some versions.
func seedSchemaMigrations(t *testing.T, ctx context.Context, db *sql.DB, rows ...migrationRow) {
	t.Helper()
	_, err := db.ExecContext(ctx, `CREATE TABLE schema_migrations (
		version    INT PRIMARY KEY,
		name       VARCHAR(255) NOT NULL,
		applied_at TIMESTAMP NOT NULL
	)`)
	require.NoError(t, err)
	now := time.Now().UTC()
	for _, r := range rows {
		_, err = db.ExecContext(ctx,
			`INSERT INTO schema_migrations (version, name, applied_at) VALUES (?, ?, ?)`,
			r.v, r.name, now,
		)
		require.NoError(t, err)
	}
}

// tablePresent reports whether a table exists in the current database.
// SHOW TABLES LIKE treats `_` as a wildcard, which would match far more
// than intended; we enumerate and compare in Go to avoid that.
func tablePresent(t *testing.T, ctx context.Context, db *sql.DB, table string) bool {
	t.Helper()
	rows, err := db.QueryContext(ctx, "SHOW TABLES")
	require.NoError(t, err)
	defer rows.Close() //nolint:errcheck

	for rows.Next() {
		var name string
		require.NoError(t, rows.Scan(&name))
		if name == table {
			require.NoError(t, rows.Err())
			return true
		}
	}
	require.NoError(t, rows.Err())
	return false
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
