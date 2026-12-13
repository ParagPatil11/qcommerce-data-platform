"""Ingest one configured source into Bronze. Same code path for every source.

    config row (ctl.ingest_config) -> extractor by source_type -> Parquet in Bronze
    -> run_log + watermark (one transaction)

CLI (handy outside Airflow):
    python -m ingestion.runner                     # all active sources
    python -m ingestion.runner oltp_orders weather_hourly
"""

from __future__ import annotations

import logging
import sys
from datetime import UTC, datetime

from common.settings import Settings, get_settings
from common.storage import ObjectStore, get_store
from ingestion import bronze, control
from ingestion.control import RunStats, Source

log = logging.getLogger(__name__)

WATERMARK_TYPES = {"postgres": "timestamp", "s3_files": "object_key", "http_api": "date"}


def _ingest_postgres(src: Source, wm: str | None, store: ObjectStore, batch_id: str,
                     ingested_at: datetime, settings: Settings) -> RunStats:
    from ingestion.extractors import postgres

    stats = RunStats(watermark_from=wm, watermark_to=wm)
    max_wm: datetime | None = None
    overlap = int(src.extra.get("overlap_minutes", 2))
    with control.connect(settings.pg_dsn) as src_conn:
        for part, (table, chunk_max) in enumerate(postgres.extract(src_conn, src.source_object, src.watermark_column,
                                                                    wm, overlap_minutes=overlap)):
            table = bronze.add_audit_columns(table, batch_id=batch_id, ingested_at=ingested_at,
                                             source_system=f"postgres:{src.source_object}")
            key = bronze.bronze_key(src.target_prefix, batch_id, part, ingested_at)
            stats.rows_written += bronze.write_part(store, src.target_bucket, key, table)
            max_wm = chunk_max if max_wm is None else max(max_wm, chunk_max)
    stats.rows_read = stats.rows_written
    if max_wm is not None:
        stats.watermark_to = max_wm.astimezone(UTC).isoformat()
    return stats


def _ingest_files(src: Source, wm: str | None, store: ObjectStore, batch_id: str,
                  ingested_at: datetime, settings: Settings) -> RunStats:
    from ingestion.extractors import files

    stats = RunStats(watermark_from=wm, watermark_to=wm)
    n_files = 0
    for part, (table, last_key) in enumerate(files.extract(store, src.source_object, src.file_format or "jsonl", wm,
                                                            pattern=src.extra.get("glob", "*"))):
        source_files = table.column("_file").to_pylist()
        n_files += len(set(source_files))
        table = table.drop_columns(["_file"])
        table = bronze.add_audit_columns(table, batch_id=batch_id, ingested_at=ingested_at,
                                         source_system=f"files:{src.source_object}", source_files=source_files)
        key = bronze.bronze_key(src.target_prefix, batch_id, part, ingested_at)
        stats.rows_written += bronze.write_part(store, src.target_bucket, key, table)
        stats.watermark_to = last_key
    stats.rows_read = stats.rows_written
    stats.details = {"files": n_files}
    return stats


def _ingest_api(src: Source, wm: str | None, store: ObjectStore, batch_id: str,
                ingested_at: datetime, settings: Settings) -> RunStats:
    from ingestion.extractors import weather

    stats = RunStats(watermark_from=wm, watermark_to=wm)
    result = weather.extract(src.extra["cities"], wm, lookback_days=int(src.extra.get("lookback_days", 2)),
                             initial_days=int(src.extra.get("initial_days", 32)))
    if result is None:
        return stats
    table, new_wm = result
    table = bronze.add_audit_columns(table, batch_id=batch_id, ingested_at=ingested_at,
                                     source_system=f"api:{src.source_object}")
    key = bronze.bronze_key(src.target_prefix, batch_id, 0, ingested_at)
    stats.rows_written = stats.rows_read = bronze.write_part(store, src.target_bucket, key, table)
    stats.watermark_to = new_wm
    return stats


INGESTORS = {"postgres": _ingest_postgres, "s3_files": _ingest_files, "http_api": _ingest_api}


def ingest_source(src: Source, batch_id: str, *, settings: Settings | None = None, store: ObjectStore | None = None,
                  dag_id: str | None = None, task_id: str | None = None) -> dict:
    settings = settings or get_settings()
    store = store or get_store(settings)
    with control.connect(settings.pg_dsn) as conn:
        wm = control.get_watermark(conn, src.source_name)
        run_id = control.start_run(conn, batch_id=batch_id, source_name=src.source_name, layer="bronze",
                                   dag_id=dag_id, task_id=task_id)
        try:
            stats = INGESTORS[src.source_type](src, wm, store, batch_id, bronze.now_utc(), settings)
        except Exception as exc:
            control.fail_run(conn, run_id, exc)
            raise
        control.finish_run(conn, run_id, stats, source_name=src.source_name,
                           watermark_type=WATERMARK_TYPES[src.source_type])
    result = {"source": src.source_name, "rows": stats.rows_written,
              "watermark_from": stats.watermark_from, "watermark_to": stats.watermark_to}
    log.info("Bronze ingest %s", result)
    return result


def main(argv: list[str]) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    settings = get_settings()
    with control.connect(settings.pg_dsn) as conn:
        sources = control.active_sources(conn, argv or None)
    batch_id = control.new_batch_id()
    failed = []
    for src in sources:
        try:
            ingest_source(src, batch_id, settings=settings)
        except Exception:
            log.exception("Source %s failed", src.source_name)
            failed.append(src.source_name)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
