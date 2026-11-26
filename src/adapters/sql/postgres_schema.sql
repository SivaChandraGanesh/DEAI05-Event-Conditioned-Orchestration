-- DEAI-05 PostgreSQL Schema (Non-destructive, Idempotent Initialization)
-- Compatible with PostgreSQL 12+ without nullable-key uniqueness loopholes.

CREATE TABLE IF NOT EXISTS deai_pipeline_scopes (
    pipeline_name TEXT PRIMARY KEY,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS deai_dataset_states (
    pipeline_name TEXT NOT NULL,
    dataset_name TEXT NOT NULL,
    is_partitioned BOOLEAN NOT NULL DEFAULT FALSE,
    partition_key TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL,
    version TEXT NULL,
    last_updated TEXT NULL,
    accepted_sequence BIGINT NULL,
    last_event_id TEXT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT pk_deai_dataset_states
        PRIMARY KEY (pipeline_name, dataset_name, is_partitioned, partition_key),
    CONSTRAINT chk_deai_dataset_state_partition_consistency CHECK (
        (is_partitioned = FALSE AND partition_key = '')
        OR (is_partitioned = TRUE AND partition_key <> '')
    ),
    CONSTRAINT chk_deai_dataset_state_status CHECK (
        status IN ('MISSING', 'READY', 'CORRUPTED', 'FAILED')
    )
);

CREATE TABLE IF NOT EXISTS deai_logical_runs (
    pipeline_name TEXT NOT NULL,
    trigger_key TEXT NOT NULL,
    run_id TEXT NOT NULL,
    is_partitioned BOOLEAN NOT NULL DEFAULT FALSE,
    partition_key TEXT NOT NULL DEFAULT '',
    triggered_at TEXT NOT NULL,
    trigger_versions_json JSONB NOT NULL,
    status TEXT NOT NULL,
    created_seq BIGSERIAL NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT pk_deai_logical_runs
        PRIMARY KEY (pipeline_name, trigger_key),
    CONSTRAINT uq_deai_logical_runs_pipeline_run_id
        UNIQUE (pipeline_name, run_id),
    CONSTRAINT chk_deai_logical_run_partition_consistency CHECK (
        (is_partitioned = FALSE AND partition_key = '')
        OR (is_partitioned = TRUE AND partition_key <> '')
    ),
    CONSTRAINT chk_deai_logical_run_status CHECK (
        status IN ('PENDING', 'TRIGGERED')
    )
);

CREATE INDEX IF NOT EXISTS idx_deai_logical_runs_pipeline_status
    ON deai_logical_runs (pipeline_name, status, created_seq);

