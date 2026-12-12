-- =====================================================================
-- ctl: metadata that drives the pipeline + logs it writes.
-- Adding a source = one row in ingest_config + one contract YAML.
-- =====================================================================
CREATE SCHEMA IF NOT EXISTS ctl;

CREATE TABLE IF NOT EXISTS ctl.ingest_config (
    source_id         SERIAL PRIMARY KEY,
    source_name       TEXT NOT NULL UNIQUE,          -- e.g. oltp_orders
    source_type       TEXT NOT NULL CHECK (source_type IN ('postgres', 's3_files', 'http_api')),
    source_object     TEXT NOT NULL,                 -- table, key prefix or API name
    load_type         TEXT NOT NULL CHECK (load_type IN ('incremental', 'snapshot', 'full')),
    watermark_column  TEXT,                          -- updated_at / object key / date
    primary_key       TEXT,                          -- comma-separated business key
    file_format       TEXT,                          -- jsonl / csv / json (files and APIs)
    target_path       TEXT NOT NULL,                 -- bronze bucket prefix
    contract_file     TEXT,                          -- contracts/<table>.yml (Silver gate)
    priority          INT NOT NULL DEFAULT 100,      -- lower runs first (dims before facts)
    is_active         BOOLEAN NOT NULL DEFAULT TRUE,
    extra             JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS ctl.watermarks (
    source_name      TEXT PRIMARY KEY REFERENCES ctl.ingest_config (source_name),
    watermark_value  TEXT,                           -- stored as text, typed by watermark_type
    watermark_type   TEXT NOT NULL CHECK (watermark_type IN ('timestamp', 'object_key', 'date')),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS ctl.run_log (
    run_id            BIGSERIAL PRIMARY KEY,
    batch_id          TEXT NOT NULL,                 -- one id per pipeline run, shared by all layers
    dag_id            TEXT,
    task_id           TEXT,
    source_name       TEXT,
    layer             TEXT CHECK (layer IN ('landing', 'bronze', 'silver', 'gold')),
    status            TEXT NOT NULL CHECK (status IN ('running', 'success', 'failed', 'skipped')),
    started_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    ended_at          TIMESTAMPTZ,
    rows_read         BIGINT,
    rows_written      BIGINT,
    rows_quarantined  BIGINT,
    watermark_from    TEXT,
    watermark_to      TEXT,
    error_message     TEXT,
    details           JSONB
);
CREATE INDEX IF NOT EXISTS ix_run_log_batch ON ctl.run_log (batch_id);

CREATE TABLE IF NOT EXISTS ctl.recon_log (
    recon_id     BIGSERIAL PRIMARY KEY,
    batch_id     TEXT NOT NULL,
    check_name   TEXT NOT NULL,                      -- e.g. row_count_bronze_vs_silver
    source_name  TEXT,
    layer_from   TEXT,
    layer_to     TEXT,
    expected     NUMERIC,
    actual       NUMERIC,
    diff_pct     NUMERIC,
    threshold_pct NUMERIC,
    status       TEXT NOT NULL CHECK (status IN ('pass', 'warn', 'fail')),
    checked_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS ctl.alert_log (
    alert_id   BIGSERIAL PRIMARY KEY,
    severity   TEXT NOT NULL CHECK (severity IN ('info', 'warning', 'critical')),
    dag_id     TEXT,
    task_id    TEXT,
    batch_id   TEXT,
    message    TEXT NOT NULL,
    channel    TEXT,                                  -- slack / log_only
    sent_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
