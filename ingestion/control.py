"""Access to the ctl schema: source config, watermarks and run logs.

Rule: a watermark moves only together with a successful run_log row, in one
transaction, and only after the data has been written. A crash in between
leaves the old watermark, so the next run re-extracts the same window
(Bronze files are named by batch, so a retry overwrites instead of duplicating).
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import UTC, datetime

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

# Created at runtime so an existing database (initialised by an older version of sql/init) also gets it.
LAYER_WATERMARKS_DDL = """
CREATE TABLE IF NOT EXISTS ctl.layer_watermarks (
    layer            TEXT NOT NULL,              -- silver / gold
    table_name       TEXT NOT NULL,
    watermark_value  TEXT,                       -- max Bronze _ingested_at already processed
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (layer, table_name)
)
"""


@dataclass
class Source:
    source_name: str
    source_type: str
    source_object: str
    load_type: str
    watermark_column: str | None
    primary_key: str | None
    file_format: str | None
    target_path: str
    contract_file: str | None
    priority: int
    extra: dict = field(default_factory=dict)

    @property
    def target_bucket(self) -> str:
        return self.target_path.split("/", 1)[0]

    @property
    def target_prefix(self) -> str:
        return self.target_path.split("/", 1)[1]


@dataclass
class RunStats:
    rows_read: int = 0
    rows_written: int = 0
    rows_quarantined: int = 0
    watermark_from: str | None = None
    watermark_to: str | None = None
    details: dict = field(default_factory=dict)


def connect(dsn: str) -> psycopg.Connection:
    return psycopg.connect(dsn, autocommit=True)


def active_sources(conn: psycopg.Connection, names: list[str] | None = None) -> list[Source]:
    sql = """SELECT source_name, source_type, source_object, load_type, watermark_column, primary_key,
                    file_format, target_path, contract_file, priority, extra
             FROM ctl.ingest_config WHERE is_active ORDER BY priority, source_name"""
    with conn.cursor(row_factory=dict_row) as cur:
        rows = cur.execute(sql).fetchall()
    sources = [Source(**r) for r in rows]
    return [s for s in sources if names is None or s.source_name in names]


def get_watermark(conn: psycopg.Connection, source_name: str) -> str | None:
    row = conn.execute("SELECT watermark_value FROM ctl.watermarks WHERE source_name = %s", (source_name,)).fetchone()
    return row[0] if row else None


def start_run(conn: psycopg.Connection, *, batch_id: str, source_name: str, layer: str,
              dag_id: str | None = None, task_id: str | None = None) -> int:
    row = conn.execute(
        """INSERT INTO ctl.run_log (batch_id, dag_id, task_id, source_name, layer, status)
           VALUES (%s, %s, %s, %s, %s, 'running') RETURNING run_id""",
        (batch_id, dag_id, task_id, source_name, layer)).fetchone()
    return row[0]


def finish_run(conn: psycopg.Connection, run_id: int, stats: RunStats, *, source_name: str,
               watermark_type: str | None = None, advance_watermark: bool = True) -> None:
    """Mark the run successful and move the watermark, atomically."""
    with conn.transaction():
        conn.execute(
            """UPDATE ctl.run_log SET status = 'success', ended_at = now(), rows_read = %s, rows_written = %s,
                      rows_quarantined = %s, watermark_from = %s, watermark_to = %s, details = %s
               WHERE run_id = %s""",
            (stats.rows_read, stats.rows_written, stats.rows_quarantined, stats.watermark_from,
             stats.watermark_to, Jsonb(stats.details), run_id))
        if advance_watermark and watermark_type and stats.watermark_to and stats.watermark_to != stats.watermark_from:
            conn.execute(
                """INSERT INTO ctl.watermarks (source_name, watermark_value, watermark_type, updated_at)
                   VALUES (%s, %s, %s, now())
                   ON CONFLICT (source_name) DO UPDATE
                   SET watermark_value = EXCLUDED.watermark_value, updated_at = now()""",
                (source_name, stats.watermark_to, watermark_type))


def fail_run(conn: psycopg.Connection, run_id: int, error: BaseException) -> None:
    conn.execute(
        "UPDATE ctl.run_log SET status = 'failed', ended_at = now(), error_message = %s WHERE run_id = %s",
        (f"{type(error).__name__}: {error}"[:2000], run_id))


# ---- layer watermarks (Silver tracks how far it has read Bronze) --------------------------
def get_layer_watermark(conn: psycopg.Connection, layer: str, table: str) -> str | None:
    conn.execute(LAYER_WATERMARKS_DDL)
    row = conn.execute("SELECT watermark_value FROM ctl.layer_watermarks WHERE layer = %s AND table_name = %s",
                       (layer, table)).fetchone()
    return row[0] if row else None


def finish_layer_run(conn: psycopg.Connection, run_id: int, stats: RunStats, *, layer: str, table: str) -> None:
    with conn.transaction():
        conn.execute(LAYER_WATERMARKS_DDL)
        conn.execute(
            """UPDATE ctl.run_log SET status = 'success', ended_at = now(), rows_read = %s, rows_written = %s,
                      rows_quarantined = %s, watermark_from = %s, watermark_to = %s, details = %s
               WHERE run_id = %s""",
            (stats.rows_read, stats.rows_written, stats.rows_quarantined, stats.watermark_from,
             stats.watermark_to, Jsonb(stats.details), run_id))
        if stats.watermark_to:
            conn.execute(
                """INSERT INTO ctl.layer_watermarks (layer, table_name, watermark_value, updated_at)
                   VALUES (%s, %s, %s, now())
                   ON CONFLICT (layer, table_name) DO UPDATE
                   SET watermark_value = EXCLUDED.watermark_value, updated_at = now()""",
                (layer, table, stats.watermark_to))


def log_alert(conn: psycopg.Connection, *, severity: str, message: str, dag_id: str | None = None,
              task_id: str | None = None, batch_id: str | None = None, channel: str = "log_only") -> None:
    conn.execute(
        "INSERT INTO ctl.alert_log (severity, dag_id, task_id, batch_id, message, channel) VALUES (%s,%s,%s,%s,%s,%s)",
        (severity, dag_id, task_id, batch_id, message[:4000], channel))


def new_batch_id(prefix: str = "manual") -> str:
    return f"{prefix}__{datetime.now(UTC):%Y%m%dT%H%M%S}"


def safe_batch_id(run_id: str) -> str:
    """Airflow run ids contain ':' and '+'; keep them path- and SQL-friendly."""
    return "".join(c if c.isalnum() or c in "-_" else "_" for c in run_id)


def to_json(obj) -> str:
    return json.dumps(obj, default=str)
