"""Incremental pickup of landing files (JSONL events, CSV inventory).

Watermark = the last object key processed. Landing keys embed the date/time
(`events/dt=2026-11-20/hour=14/events_20261120T1415_ab12cd.jsonl`), so sorting
keys alphabetically = sorting by arrival time, and "new files" are simply the
keys greater than the watermark.

Bronze stores file content schema-on-read:
* JSONL -> one row per line, the line kept as a raw string (`raw`). Parsing,
  renamed fields and bad values are Silver's job, so nothing is lost here.
* CSV   -> one row per line, every column as a string.
"""

from __future__ import annotations

import csv
import fnmatch
import io
from collections.abc import Iterator

import pyarrow as pa

from common.storage import ObjectStore


def split_location(source_object: str) -> tuple[str, str]:
    """'landing/events/' -> ('landing', 'events/')"""
    bucket, _, prefix = source_object.partition("/")
    return bucket, prefix


def new_keys(all_keys: list[str], watermark: str | None, pattern: str = "*") -> list[str]:
    keys = [k for k in all_keys if fnmatch.fnmatch(k.rsplit("/", 1)[-1], pattern)]
    return sorted(k for k in keys if watermark is None or k > watermark)


def parse_jsonl(text: str, key: str) -> list[dict]:
    return [{"raw": line, "_line_no": i, "_file": key} for i, line in enumerate(text.splitlines(), 1) if line.strip()]


def parse_csv(text: str, key: str) -> list[dict]:
    rows = []
    for i, row in enumerate(csv.DictReader(io.StringIO(text)), 1):
        rows.append({**{k: (v if v != "" else None) for k, v in row.items()}, "_line_no": i, "_file": key})
    return rows


def to_arrow(rows: list[dict]) -> pa.Table:
    """All columns as strings except the line number; column set = union of all rows."""
    names: list[str] = []
    for r in rows:
        names += [k for k in r if k not in names]
    fields = [pa.field(n, pa.int32() if n == "_line_no" else pa.string()) for n in names]
    data = {n: [r.get(n) if n == "_line_no" or r.get(n) is None else str(r.get(n)) for r in rows] for n in names}
    return pa.Table.from_pydict(data, schema=pa.schema(fields))


def extract(store: ObjectStore, source_object: str, file_format: str, watermark: str | None,
            pattern: str = "*", files_per_chunk: int = 200) -> Iterator[tuple[pa.Table, str]]:
    """Yield (arrow_table, last_key_in_chunk) for each chunk of new files."""
    bucket, prefix = split_location(source_object)
    keys = new_keys(store.list_keys(bucket, prefix), watermark, pattern)
    parser = parse_jsonl if file_format == "jsonl" else parse_csv
    for i in range(0, len(keys), files_per_chunk):
        chunk = keys[i:i + files_per_chunk]
        rows: list[dict] = []
        for key in chunk:
            rows += parser(store.get_text(bucket, key), key)
        if rows:
            yield to_arrow(rows), chunk[-1]
