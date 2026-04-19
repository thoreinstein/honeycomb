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
-- Dolt's multi-statement runner has two known quirks that shape this
-- script:
--   1. Two ALTER TABLE statements against the same table cannot appear
--      in the same multi-statement script, so both new columns are
--      added in one ALTER.
--   2. CREATE TABLE bodies containing an INDEX clause alongside other
--      statements fail to parse here, so indexes are declared with
--      separate CREATE INDEX statements below.

ALTER TABLE pipeline_runs
    ADD COLUMN current_stage_result_id VARCHAR(255) NULL,
    ADD COLUMN current_gate_result_id VARCHAR(255) NULL;

CREATE TABLE IF NOT EXISTS pipeline_stages (
    run_id            VARCHAR(36)  NOT NULL,
    stage             VARCHAR(50)  NOT NULL,
    gate_index        INT          NOT NULL DEFAULT 0,
    result_message_id VARCHAR(255) NOT NULL DEFAULT '',
    exit_code         INT          NOT NULL DEFAULT -1,
    started_at        TIMESTAMP    NOT NULL,
    ended_at          TIMESTAMP    NULL,
    PRIMARY KEY (run_id, stage, started_at)
);

CREATE INDEX idx_pipeline_stages_run ON pipeline_stages (run_id, started_at);

CREATE TABLE IF NOT EXISTS gate_verdicts (
    run_id            VARCHAR(36)  NOT NULL,
    stage             VARCHAR(50)  NOT NULL,
    gate_index        INT          NOT NULL DEFAULT 0,
    result_message_id VARCHAR(255) NOT NULL DEFAULT '',
    result            VARCHAR(16)  NOT NULL DEFAULT '',
    rationale         TEXT         NOT NULL,
    recorded_at       TIMESTAMP    NOT NULL,
    PRIMARY KEY (run_id, stage, gate_index, recorded_at)
);

CREATE INDEX idx_gate_verdicts_run ON gate_verdicts (run_id, recorded_at);
