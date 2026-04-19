-- 0003_runstore_extensions.sql
-- Extends the RunStore persistence with:
--   * pre-generated NNTP slot IDs on pipeline_runs (so observers can
--     locate the in-flight stage and gate result articles without
--     consulting the broker's in-memory map),
--   * pipeline_stages: append-only history of stage executions,
--   * gate_verdicts: structured PASS/FAIL verdicts with rationale.
--
-- The new pipeline_runs columns are nullable. Existing rows keep NULL
-- until the broker upserts them again, which is consistent with the
-- "current" semantics of these slots.
--
-- Idempotency contract: every statement in this file must be safe to
-- re-run against a database where some (but not all) of 0003's effects
-- are already applied. Dolt 1.84 does not support
-- `ALTER TABLE ADD COLUMN IF NOT EXISTS`, so the two ADD COLUMN
-- statements here may fail with `Column "..." already exists` on a
-- partial-crash replay. ApplyMigrations tolerates that specific error
-- shape narrowly for ADD COLUMN statements (see applyMigration). Every
-- other statement uses native `IF NOT EXISTS` and is naturally
-- idempotent.
--
-- The ADD COLUMN statements are split one-per-ALTER so that a partial
-- crash between them still lets the survivor replay cleanly — Dolt's
-- multi-statement parser commits ALTER operations atomically per
-- statement, so splitting is both safer and gives us finer-grained
-- recovery.

ALTER TABLE pipeline_runs ADD COLUMN current_stage_result_id VARCHAR(255) NULL;

ALTER TABLE pipeline_runs ADD COLUMN current_gate_result_id VARCHAR(255) NULL;

-- Timestamp columns use DATETIME(6) (microsecond precision) rather than
-- TIMESTAMP (second precision) because they participate in the primary
-- key of both tables. A fast retry or a cascading auto-approve can issue
-- two writes for the same (run_id, stage[, gate_index]) inside a single
-- wall-clock second; second-precision keys would collide and silently
-- drop one of the rows, breaking the append-only history contract.
CREATE TABLE IF NOT EXISTS pipeline_stages (
    run_id            VARCHAR(36)  NOT NULL,
    stage             VARCHAR(50)  NOT NULL,
    gate_index        INT          NOT NULL DEFAULT 0,
    result_message_id VARCHAR(255) NOT NULL DEFAULT '',
    exit_code         INT          NOT NULL DEFAULT -1,
    started_at        DATETIME(6)  NOT NULL,
    ended_at          DATETIME(6)  NULL,
    PRIMARY KEY (run_id, stage, started_at)
);

CREATE INDEX IF NOT EXISTS idx_pipeline_stages_run ON pipeline_stages (run_id, started_at);

CREATE TABLE IF NOT EXISTS gate_verdicts (
    run_id            VARCHAR(36)  NOT NULL,
    stage             VARCHAR(50)  NOT NULL,
    gate_index        INT          NOT NULL DEFAULT 0,
    result_message_id VARCHAR(255) NOT NULL DEFAULT '',
    result            VARCHAR(16)  NOT NULL DEFAULT '',
    rationale         TEXT         NOT NULL,
    recorded_at       DATETIME(6)  NOT NULL,
    PRIMARY KEY (run_id, stage, gate_index, recorded_at)
);

CREATE INDEX IF NOT EXISTS idx_gate_verdicts_run ON gate_verdicts (run_id, recorded_at);
