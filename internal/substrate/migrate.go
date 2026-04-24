package substrate

import (
	"context"
	"database/sql"
	"embed"
	"fmt"
	"io/fs"
	"sort"
	"strconv"
	"strings"
	"time"
)

//go:embed migrations/*.sql
var migrationsFS embed.FS

// migration is a single numbered SQL script embedded into the binary.
type migration struct {
	version int
	name    string // e.g. "0001_initial"
	sql     string
}

// loadMigrations returns the embedded migrations sorted by version.
// File names must match the pattern "NNNN_name.sql" where NNNN is a
// zero-padded integer version.
func loadMigrations(efs fs.FS) ([]migration, error) {
	entries, err := fs.ReadDir(efs, "migrations")
	if err != nil {
		return nil, fmt.Errorf("read migrations dir: %w", err)
	}

	migs := make([]migration, 0, len(entries))
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		if !strings.HasSuffix(name, ".sql") {
			continue
		}
		base := strings.TrimSuffix(name, ".sql")
		parts := strings.SplitN(base, "_", 2)
		if len(parts) < 2 {
			return nil, fmt.Errorf("migration %q: expected NNNN_name.sql", name)
		}
		version, err := strconv.Atoi(parts[0])
		if err != nil {
			return nil, fmt.Errorf("migration %q: parse version: %w", name, err)
		}
		body, err := fs.ReadFile(efs, "migrations/"+name)
		if err != nil {
			return nil, fmt.Errorf("read migration %q: %w", name, err)
		}
		migs = append(migs, migration{
			version: version,
			name:    base,
			sql:     string(body),
		})
	}

	sort.Slice(migs, func(i, j int) bool {
		return migs[i].version < migs[j].version
	})

	// Ensure versions are unique and strictly increasing starting at 1.
	for i, m := range migs {
		if m.version != i+1 {
			return nil, fmt.Errorf("migration versions must be contiguous starting at 1; got %d at index %d", m.version, i)
		}
	}

	return migs, nil
}

// ApplyMigrations applies any pending embedded migrations against db.
// It is idempotent: already-applied versions are skipped. On every
// call it reconciles the live schema against schema_migrations via
// detectBootstrapVersion, so both legacy deployments (hardcoded
// CREATE TABLE) and interrupted upgrades (DDL committed but the
// schema_migrations row never inserted) converge onto the versioned
// path without replaying DDL that would conflict.
//
// Callers must pass a connection already targeted at the honeycomb
// database (e.g., from Manager.DoltDSN).
func ApplyMigrations(ctx context.Context, db *sql.DB) error {
	migs, err := loadMigrations(migrationsFS)
	if err != nil {
		return fmt.Errorf("load migrations: %w", err)
	}

	if err := ensureSchemaMigrationsTable(ctx, db); err != nil {
		return fmt.Errorf("ensure schema_migrations: %w", err)
	}

	applied, err := appliedVersions(ctx, db)
	if err != nil {
		return fmt.Errorf("read applied versions: %w", err)
	}

	// Reconcile recorded versions against the live schema. This covers
	// two scenarios with one mechanism:
	//
	//   1. Fresh bootstrap — schema_migrations is empty but an older
	//      hardcoded CREATE TABLE may already have the schema at
	//      version 1 or 2. Record those so we don't try to re-run them.
	//
	//   2. Interrupted upgrade — a previous run executed migration N's
	//      DDL but crashed before recordApplied. Re-running the DDL
	//      would hit "duplicate column" and wedge startup forever.
	//      Bootstrap detection sees the column is already there and
	//      backfills schema_migrations so we skip the replay.
	//
	// detectBootstrapVersion reports the highest version whose schema
	// effect is already visible. Anything in [1..bootstrapVersion] not
	// yet recorded gets backfilled here. New migrations must extend
	// detectBootstrapVersion so this recovery path continues to cover
	// interrupted upgrades — see the comment there.
	bootstrapVersion, err := detectBootstrapVersion(ctx, db)
	if err != nil {
		return fmt.Errorf("detect bootstrap version: %w", err)
	}
	for v := 1; v <= bootstrapVersion; v++ {
		if _, ok := applied[v]; ok {
			continue
		}
		if err := recordApplied(ctx, db, v, migrationName(migs, v)); err != nil {
			return fmt.Errorf("record bootstrap version %d: %w", v, err)
		}
		applied[v] = struct{}{}
	}

	for _, m := range migs {
		if _, ok := applied[m.version]; ok {
			continue
		}
		if err := applyMigration(ctx, db, m); err != nil {
			return fmt.Errorf("apply migration %s: %w", m.name, err)
		}
	}

	return nil
}

// ensureSchemaMigrationsTable creates the tracking table if it does not
// yet exist. The schema is intentionally minimal — version is the key,
// and applied_at lets operators audit the upgrade history.
func ensureSchemaMigrationsTable(ctx context.Context, db *sql.DB) error {
	_, err := db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (
		version    INT PRIMARY KEY,
		name       VARCHAR(255) NOT NULL,
		applied_at TIMESTAMP NOT NULL
	)`)
	return err
}

// appliedVersions returns the set of versions already present in
// schema_migrations.
func appliedVersions(ctx context.Context, db *sql.DB) (map[int]struct{}, error) {
	rows, err := db.QueryContext(ctx, `SELECT version FROM schema_migrations`)
	if err != nil {
		return nil, err
	}
	defer rows.Close() //nolint:errcheck

	versions := make(map[int]struct{})
	for rows.Next() {
		var v int
		if err := rows.Scan(&v); err != nil {
			return nil, err
		}
		versions[v] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return versions, nil
}

// applyMigration executes a migration script and records its version.
// Dolt/MySQL DDL typically triggers implicit commits, so we do not wrap
// the script in a transaction. If a migration crashes after some DDL
// has committed but before recordApplied ran, ApplyMigrations recovers
// via two complementary mechanisms:
//
//   - detectBootstrapVersion recognizes a migration's *complete* effect
//     and backfills schema_migrations when the live schema already
//     reflects it (avoiding any replay).
//   - For partial effects, applyMigration replays the script but
//     tolerates the narrow set of "already exists" errors that Dolt
//     raises for DDL we know is safe to repeat (see
//     isAlreadyAppliedDDL). Naturally idempotent statements —
//     `CREATE TABLE IF NOT EXISTS` and `CREATE INDEX IF NOT EXISTS` —
//     are no-ops on replay by design. The one non-idempotent shape we
//     cover is `ALTER TABLE ... ADD COLUMN`, because Dolt 1.84 does not
//     support `ADD COLUMN IF NOT EXISTS`.
//
// Each new migration must either (a) use native IF NOT EXISTS for every
// statement, or (b) ensure any non-idempotent statements fall into the
// narrowly-defined tolerated-error set below. Otherwise a mid-migration
// crash can permanently wedge startup.
//
// Scripts are split into individual statements and executed one at a
// time. Dolt's multi-statement parser trips over some combinations of
// ALTER + CREATE in a single Exec (observed in 0003), so authored
// migration files declare each statement on its own and we let the
// splitter feed them through separately. Splitting is a simple
// semicolon scan with line-comment stripping — migration SQL is a
// controlled input, so we don't need to handle quoted strings or
// multi-line comments.
func applyMigration(ctx context.Context, db *sql.DB, m migration) error {
	for i, stmt := range splitSQLStatements(m.sql) {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			if isAlreadyAppliedDDL(stmt, err) {
				// Partial-apply replay: this statement's effect is
				// already present. Continue so the remaining statements
				// (still pending) can finish the job.
				continue
			}
			return fmt.Errorf("exec statement %d: %w", i+1, err)
		}
	}
	if err := recordApplied(ctx, db, m.version, m.name); err != nil {
		return fmt.Errorf("record: %w", err)
	}
	return nil
}

// isAlreadyAppliedDDL reports whether err indicates that stmt's effect
// is already present in the database. It is intentionally conservative:
// only statements whose shape makes a duplicate outcome meaningful as
// "already done" are tolerated, and only when the error message is one
// of the known Dolt shapes for that kind of conflict.
//
// Tolerated shapes:
//
//   - `ALTER TABLE ... ADD COLUMN ...` with a `Column "..." already
//     exists` error. Dolt 1.84 does not support
//     `ADD COLUMN IF NOT EXISTS`, so this is the only viable path to
//     idempotent column additions.
//
// `CREATE TABLE IF NOT EXISTS` and `CREATE INDEX IF NOT EXISTS`
// already no-op at the SQL layer; they do not need error tolerance
// and are deliberately excluded here so that an unexpected collision
// in a non-idempotent CREATE still surfaces as a hard failure.
func isAlreadyAppliedDDL(stmt string, err error) bool {
	if err == nil {
		return false
	}
	upper := strings.ToUpper(strings.TrimSpace(stmt))
	if !strings.HasPrefix(upper, "ALTER TABLE") || !strings.Contains(upper, "ADD COLUMN") {
		return false
	}
	// Dolt 1.84 returns: `Column "<name>" already exists`. Match on the
	// lowercase substring so minor phrasing drift (capitalization,
	// quoting) still gets caught. The statement-shape guard above
	// prevents this from masking unrelated errors.
	return strings.Contains(strings.ToLower(err.Error()), "already exists")
}

// splitSQLStatements splits a migration script into individual SQL
// statements delimited by ';'. Lines whose first non-whitespace
// characters are '--' are treated as comments and dropped before the
// split so the splitter doesn't see any semicolons that might appear
// inside them.
//
// Migration files are authored source (not user input), so this
// lightweight splitter is sufficient — we do not need to preserve
// semicolons inside string literals or block comments because the
// embedded migrations don't contain them.
func splitSQLStatements(script string) []string {
	// Strip line comments.
	var filtered strings.Builder
	for _, line := range strings.Split(script, "\n") {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "--") {
			continue
		}
		filtered.WriteString(line)
		filtered.WriteByte('\n')
	}

	// Split on ';' and trim each fragment. Empty fragments (trailing
	// newlines, double semicolons) are dropped.
	var out []string
	for _, part := range strings.Split(filtered.String(), ";") {
		stmt := strings.TrimSpace(part)
		if stmt == "" {
			continue
		}
		out = append(out, stmt)
	}
	return out
}

// recordApplied inserts a row into schema_migrations. Uses INSERT
// IGNORE so bootstrap + apply races remain idempotent.
func recordApplied(ctx context.Context, db *sql.DB, version int, name string) error {
	_, err := db.ExecContext(ctx,
		`INSERT IGNORE INTO schema_migrations (version, name, applied_at) VALUES (?, ?, ?)`,
		version, name, time.Now().UTC(),
	)
	return err
}

// detectBootstrapVersion inspects the database and reports how many
// migrations its current schema *completely* satisfies:
//
//	0 — fresh database; no pipeline_runs table yet.
//	1 — pipeline_runs exists without gate_index (pre-0002 deployment).
//	2 — pipeline_runs has gate_index, but 0003's effect is not fully
//	    present (at minimum, one of its columns or tables is missing).
//	3 — every 0003 artifact is present: both new columns on
//	    pipeline_runs AND both sibling tables (pipeline_stages,
//	    gate_verdicts), but the 0004 pr_state column is missing.
//	4 — 0004's pr_state column is also present.
//	5 — 0005's merge_cleanup_state column is also present.
//
// The check is conservative: if any part of a migration's effect is
// missing, we report the previous version. That way ApplyMigrations
// re-runs the migration — which must be safe to replay against a
// partial state, either via native `IF NOT EXISTS` or via
// applyMigration's narrow tolerance for duplicate-artifact errors.
//
// Every new migration that introduces schema artifacts must extend
// this function to recognize the *complete* set of its artifacts.
// Missing any one of them (e.g. checking only a marker column and
// not the sibling tables it introduced) will cause partially-applied
// crashes to be misrecorded as fully-applied, leaving orphaned
// schema forever.
//
// Data-only migrations (no new DDL artifact) deliberately do NOT
// extend the ladder. 0006 is an example: it only backfills the
// merge_cleanup_state column introduced by 0005 and leaves no
// observable schema marker. The detector correctly caps at 5 for
// both pre-0006 and post-0006 deployments — schema_migrations is
// the sole record of whether the UPDATE ran. The migration is
// idempotent (the WHERE clause requires NULL, so a replay against
// already-backfilled rows matches zero rows), which keeps the
// normal apply loop safe for interrupted-upgrade replay.
func detectBootstrapVersion(ctx context.Context, db *sql.DB) (int, error) {
	hasTable, err := tableExists(ctx, db, "pipeline_runs")
	if err != nil {
		return 0, fmt.Errorf("check pipeline_runs: %w", err)
	}
	if !hasTable {
		return 0, nil
	}
	hasGateIndex, err := columnExists(ctx, db, "pipeline_runs", "gate_index")
	if err != nil {
		return 0, fmt.Errorf("check gate_index column: %w", err)
	}
	if !hasGateIndex {
		return 1, nil
	}
	// 0003 adds two columns on pipeline_runs AND two sibling tables.
	// All four must be present to call it fully applied — otherwise a
	// crash between the ALTER TABLE(s) and the CREATE TABLE(s) would
	// look like "version 3 is done" when the tables are still missing.
	hasStageResultID, err := columnExists(ctx, db, "pipeline_runs", "current_stage_result_id")
	if err != nil {
		return 0, fmt.Errorf("check current_stage_result_id column: %w", err)
	}
	hasGateResultID, err := columnExists(ctx, db, "pipeline_runs", "current_gate_result_id")
	if err != nil {
		return 0, fmt.Errorf("check current_gate_result_id column: %w", err)
	}
	hasStagesTable, err := tableExists(ctx, db, "pipeline_stages")
	if err != nil {
		return 0, fmt.Errorf("check pipeline_stages: %w", err)
	}
	hasVerdictsTable, err := tableExists(ctx, db, "gate_verdicts")
	if err != nil {
		return 0, fmt.Errorf("check gate_verdicts: %w", err)
	}
	if !hasStageResultID || !hasGateResultID || !hasStagesTable || !hasVerdictsTable {
		return 2, nil
	}
	// 0004 adds a single nullable pr_state column on pipeline_runs.
	// Its presence is the sole artifact check.
	hasPRState, err := columnExists(ctx, db, "pipeline_runs", "pr_state")
	if err != nil {
		return 0, fmt.Errorf("check pr_state column: %w", err)
	}
	if !hasPRState {
		return 3, nil
	}
	// 0005 adds a single nullable merge_cleanup_state column on
	// pipeline_runs. Its presence is the sole artifact check.
	hasCleanupState, err := columnExists(ctx, db, "pipeline_runs", "merge_cleanup_state")
	if err != nil {
		return 0, fmt.Errorf("check merge_cleanup_state column: %w", err)
	}
	if hasCleanupState {
		return 5, nil
	}
	return 4, nil
}

// tableExists reports whether a table is present in the current database.
// Uses SHOW TABLES LIKE rather than INFORMATION_SCHEMA so the check
// works against Dolt's constrained catalog surface.
func tableExists(ctx context.Context, db *sql.DB, table string) (bool, error) {
	row := db.QueryRowContext(ctx, fmt.Sprintf("SHOW TABLES LIKE '%s'", escapeLike(table)))
	var name string
	err := row.Scan(&name)
	if err == sql.ErrNoRows {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

// columnExists reports whether a column is present on the given table.
// Uses SHOW COLUMNS FROM ... LIKE for the same compatibility reason as
// tableExists.
func columnExists(ctx context.Context, db *sql.DB, table, column string) (bool, error) {
	rows, err := db.QueryContext(ctx, fmt.Sprintf("SHOW COLUMNS FROM %s LIKE '%s'", table, escapeLike(column)))
	if err != nil {
		return false, err
	}
	defer rows.Close() //nolint:errcheck
	if rows.Next() {
		return true, nil
	}
	return false, rows.Err()
}

// escapeLike escapes the % and _ wildcards so identifiers with those
// characters are matched literally. Table and column names are
// controlled inputs (embedded constants), but escape anyway so future
// callers don't introduce surprises.
func escapeLike(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	s = strings.ReplaceAll(s, `%`, `\%`)
	s = strings.ReplaceAll(s, `_`, `\_`)
	s = strings.ReplaceAll(s, `'`, `\'`)
	return s
}

// migrationName returns the file basename for a given version, or a
// synthesized name if the version isn't known locally (shouldn't happen
// in practice — bootstrap versions are always ≤ the embedded set).
func migrationName(migs []migration, version int) string {
	for _, m := range migs {
		if m.version == version {
			return m.name
		}
	}
	return fmt.Sprintf("%04d_bootstrapped", version)
}
