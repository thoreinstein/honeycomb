CREATE TABLE IF NOT EXISTS pipeline_runs (
    run_id      VARCHAR(36) PRIMARY KEY,
    ticket_id   VARCHAR(255) NOT NULL,
    state       VARCHAR(20) NOT NULL,
    stage       VARCHAR(50) NOT NULL,
    retry_count INT NOT NULL DEFAULT 0,
    created_at  TIMESTAMP NOT NULL,
    updated_at  TIMESTAMP NOT NULL
);
