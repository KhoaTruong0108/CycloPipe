CREATE TABLE IF NOT EXISTS pipeline_runs (
    run_id TEXT PRIMARY KEY,
    status TEXT NOT NULL,
    reason TEXT NOT NULL DEFAULT '',
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS pipeline_stage_records (
    run_id TEXT NOT NULL,
    stage_name TEXT NOT NULL,
    attempt INTEGER NOT NULL,
    input_payload JSONB NOT NULL,
    result JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (run_id, stage_name, attempt)
);

CREATE TABLE IF NOT EXISTS pipeline_gate_records (
    run_id TEXT NOT NULL,
    stage_name TEXT NOT NULL,
    attempt INTEGER NOT NULL,
    gate_result JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (run_id, stage_name, attempt)
);

CREATE INDEX IF NOT EXISTS idx_pipeline_stage_records_run_id
    ON pipeline_stage_records (run_id);

CREATE INDEX IF NOT EXISTS idx_pipeline_stage_records_stage_name
    ON pipeline_stage_records (stage_name);

CREATE INDEX IF NOT EXISTS idx_pipeline_gate_records_run_id
    ON pipeline_gate_records (run_id);