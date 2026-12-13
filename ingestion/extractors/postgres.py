"""Incremental extract from Postgres using an `updated_at` watermark (query-based CDC).

    SELECT * FROM oltp.orders WHERE updated_at > :watermark - overlap ORDER BY updated_at

* `SELECT *` on purpose: a column added in the source (schema drift) flows into
  Bronze automatically; Silver decides what to do with it.
* A small overlap re-reads the last few minutes to catch rows committed late
  with an older updated_at. The duplicates this creates are removed in Silver.
* A server-side cursor streams rows in chunks, so memory stays flat.
* The Arrow schema comes from the Postgres column types, not from the data,
  so an all-NULL chunk still gets the right type.
"""

from __future__ import annotations

from collections.abc import Iterator
from datetime import datetime, timedelta

import psycopg
import pyarrow as pa

# Postgres type OID -> Arrow type
_PG_TO_ARROW = {
    16: pa.bool_(),                          # bool
    20: pa.int64(), 21: pa.int32(), 23: pa.int32(),
    700: pa.float32(), 701: pa.float64(),
    1082: pa.date32(),                       # date
    1114: pa.timestamp("us"),                # timestamp
    1184: pa.timestamp("us", tz="UTC"),      # timestamptz
}


def _arrow_type(col: psycopg.Column) -> pa.DataType:
    if col.type_code == 1700:   # numeric
        if col.precision and col.scale is not None:
            return pa.decimal128(col.precision, col.scale)
        return pa.float64()
    return _PG_TO_ARROW.get(col.type_code, pa.string())


def build_query(table: str, wm_col: str, has_watermark: bool) -> str:
    # table / column names come from ctl.ingest_config (trusted), values are bound parameters
    where = f"WHERE {wm_col} > %(since)s " if has_watermark else ""
    return f"SELECT * FROM {table} {where}ORDER BY {wm_col}"


def extract(conn: psycopg.Connection, table: str, wm_col: str, watermark: str | None,
            overlap_minutes: int = 2, chunk_rows: int = 50_000) -> Iterator[tuple[pa.Table, datetime | None]]:
    """Yield (arrow_table, max_watermark_in_chunk) per chunk."""
    params = {}
    if watermark:
        params["since"] = datetime.fromisoformat(watermark) - timedelta(minutes=overlap_minutes)
    sql = build_query(table, wm_col, watermark is not None)
    with conn.transaction(), conn.cursor(name=f"bronze_{table.replace('.', '_')}") as cur:
        cur.itersize = chunk_rows
        cur.execute(sql, params)
        schema = None
        while True:
            rows = cur.fetchmany(chunk_rows)
            if schema is None and cur.description:
                schema = pa.schema([pa.field(c.name, _arrow_type(c)) for c in cur.description])
            if not rows:
                break
            names = schema.names
            columns = list(zip(*rows, strict=True))
            arrays = [pa.array(list(columns[i]), type=schema.field(i).type) for i in range(len(names))]
            table_chunk = pa.Table.from_arrays(arrays, schema=schema)
            wm_idx = names.index(wm_col)
            yield table_chunk, max(r[wm_idx] for r in rows)
