"""Write extracted rows to the Bronze bucket as Parquet.

Bronze keeps data exactly as extracted, plus four audit columns:
_batch_id, _ingested_at, _source_system, _source_file.

File names are deterministic per batch and part number, so an Airflow retry of
the same batch overwrites its own files instead of adding duplicates.
"""

from __future__ import annotations

import io
from datetime import UTC, datetime

import pyarrow as pa
import pyarrow.parquet as pq

from common.storage import ObjectStore

AUDIT_FIELDS = [
    pa.field("_batch_id", pa.string()),
    pa.field("_ingested_at", pa.timestamp("us", tz="UTC")),
    pa.field("_source_system", pa.string()),
    pa.field("_source_file", pa.string()),
]


def bronze_key(prefix: str, batch_id: str, part: int, ingested_at: datetime) -> str:
    return f"{prefix}/ingest_date={ingested_at:%Y-%m-%d}/{batch_id}_part{part:04d}.parquet"


def add_audit_columns(table: pa.Table, *, batch_id: str, ingested_at: datetime, source_system: str,
                      source_files: list[str] | None = None) -> pa.Table:
    n = table.num_rows
    cols = {
        "_batch_id": pa.array([batch_id] * n, pa.string()),
        "_ingested_at": pa.array([ingested_at] * n, pa.timestamp("us", tz="UTC")),
        "_source_system": pa.array([source_system] * n, pa.string()),
        "_source_file": pa.array(source_files if source_files is not None else [None] * n, pa.string()),
    }
    for name, arr in cols.items():
        if name in table.column_names:
            table = table.drop_columns([name])
        table = table.append_column(name, arr)
    return table


def write_part(store: ObjectStore, bucket: str, key: str, table: pa.Table) -> int:
    buf = io.BytesIO()
    pq.write_table(table, buf, compression="snappy")
    store.put_bytes(bucket, key, buf.getvalue())
    return table.num_rows


def now_utc() -> datetime:
    return datetime.now(UTC)
