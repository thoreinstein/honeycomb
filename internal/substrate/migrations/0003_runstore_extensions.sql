-- 0003_runstore_extensions.sql
-- Extends the RunStore persistence with:
--   * pre-generated NNTP slot IDs on pipeline_runs (so observers can
--     locate the in-flight stage and gate result articles without
--     consulting the broker's in-memory map),
--   * pipeline_stages — append-only history of stage executions,
--   * gate_verdicts — structured PASS/FAIL verdicts with rationale.
--
-- The new pipeline_runs columns are nullable. Existing rows keep NULL
-- until the broker upserts them again, which is consistent with the
-- "current" semantics of these slots.

ALTER TABLE pipeline_runs
    ADD COLUMN current_stage_result_id VARCHAR(255) NULL;

ALTER TABLE pipeline_runs
    ADD COLUMN current_gate_result_id VARCHAR(255) NULL;

CREATE TABLE IF NOT EXISTS pipeline_stages (
    run_id            VARCHAR(36)  NOT NULL,
    stage             VARCHAR(50)  NOT NULL,
    gate_index        INT          NOT NULL DEFAULT 0,
    result_message_id VARCHAR(255) NOT NULL DEFAULT '',
    exit_code         INT          NOT NULL DEFAULT -1,
    started_at        TIMESTAMP    NOT NULL,
    ended_at          TIMESTAMP    NULL,
    PRIMARY KEY (run_id, stage, started_at),
    INDEX idx_pipeline_stages_run (run_id, started_at)
);

CREATE TABLE IF NOT EXISTS gate_verdicts (
    run_id            VARCHAR(36)  NOT NULL,
    stage             VARCHAR(50)  NOT NULL,
    gate_index        INT          NOT NULL DEFAULT 0,
    result_message_id VARCHAR(255) NOT NULL DEFAULT '',
    result            VARCHAR(16)  NOT NULL DEFAULT '',
    rationale         TEXT         NOT NULL,
    recorded_at       TIMESTAMP    NOT NULL,
    PRIMARY KEY (run_id, stage, gate_index, recorded_at),
    INDEX idx_gate_verdicts_run (run_id, recorded_at)
);
